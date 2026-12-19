"""Validate channel subscriptions and access settings from the plugin manifest."""

from __future__ import annotations

import re
from collections.abc import Callable, Collection
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

import yaml

_KEYS = ("guild_message_mode", "guild_at_events", "guild_message_events", "guild_policy", "guild_allow_from")
_EVENT_NAME = re.compile(r"(?:[A-Z][A-Z0-9_]*_)?MESSAGE_CREATE")
_OTHER_MESSAGE_PREFIXES = ("C2C_", "GROUP_", "DIRECT_")
_INTENTS = {"disabled": 0, "mentions": 1 << 30, "all": 1 << 9}


@cache
def _schema() -> dict:
    with Path(__file__).with_name("plugin.yaml").open(encoding="utf-8") as manifest:
        return yaml.safe_load(manifest)["config_schema"]


def _string_list(value: Any, key: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) or not item.strip() for item in value):
        raise ValueError(f"qqbot {key} must be a list of nonempty strings")
    return tuple(item.strip() for item in value)


def plugin_settings(config: dict, platform: str) -> dict:
    entry = config.get("plugins", {}).get("entries", {}).get(platform, {})
    configured = {**entry.get("config", {}), **entry.get("settings", {})}
    return {key: configured[key] for key in _KEYS if configured.get(key) is not None}


@dataclass(frozen=True)
class GuildConfig:
    mode: str
    policy: str
    allow_from: tuple[str, ...]
    events: tuple[str, ...]

    @property
    def intent(self) -> int:
        return _INTENTS[self.mode]

    def allows(self, target: str, group_policy: str, group_allow_from: Collection[str],
               allow_all: Callable[[], bool]) -> bool:
        if self.mode == "disabled":
            return False
        policy, entries = (group_policy, group_allow_from) if self.policy == "inherit" else (
            self.policy, self.allow_from)
        if policy == "open":
            return allow_all()
        return policy == "allowlist" and target in entries

    @classmethod
    def from_extra(cls, extra: dict) -> GuildConfig:
        schema = _schema()
        values = {key: extra.get(key, schema[key]["default"]) for key in _KEYS}
        mode = values["guild_message_mode"]
        policy = values["guild_policy"]
        for key, value in (("guild_message_mode", mode), ("guild_policy", policy)):
            choices = schema[key]["choices"]
            if value not in choices:
                raise ValueError(f"qqbot {key} must be one of {', '.join(choices)}")

        at_events = _string_list(values["guild_at_events"], "guild_at_events")
        all_events = _string_list(values["guild_message_events"], "guild_message_events")
        if any(not _EVENT_NAME.fullmatch(name) or name.startswith(_OTHER_MESSAGE_PREFIXES)
               for name in (*at_events, *all_events)):
            raise ValueError("qqbot guild event names must be channel message dispatch names")
        # The published aliases must stay in their own subscription category.
        public_names = set(schema["guild_at_events"]["default"])
        private_names = set(schema["guild_message_events"]["default"])
        if (set(at_events) & (set(all_events) | private_names)) or (set(all_events) & public_names):
            raise ValueError("qqbot guild_at_events and guild_message_events must use separate event names")

        allow_from = _string_list(values["guild_allow_from"], "guild_allow_from")
        if "*" in allow_from:
            raise ValueError("qqbot guild_allow_from accepts explicit IDs only")
        events = {"disabled": (), "mentions": at_events, "all": all_events}[mode]
        if mode != "disabled" and not events:
            raise ValueError(f"qqbot guild_message_mode {mode!r} requires at least one event name")
        return cls(mode, policy, allow_from, events)
