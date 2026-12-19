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
_SUBSCRIPTION_KEYS = ("c2c_events", "group_message_mode", "group_at_events", "group_message_events")
_FORUM_INTENTS = {"open_forum": 1 << 18, "private_forum": 1 << 28}
_SCOPES = ("guild_dm", *_FORUM_INTENTS)
_EVENT_NAME = re.compile(r"(?:[A-Z][A-Z0-9_]*_)?MESSAGE_CREATE")
_FORUM_EVENT_NAME = re.compile(r"[A-Z][A-Z0-9_]*_(THREAD|POST|REPLY)_CREATE")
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
    keys = (*_KEYS, *_SUBSCRIPTION_KEYS, *(f"{scope}_{suffix}" for scope in _SCOPES
                                          for suffix in ("policy", "events", "allow_from")))
    return {key: configured[key] for key in keys if configured.get(key) is not None}


def _value(extra: dict, key: str):
    return extra.get(key, _schema()[key]["default"])


def _choice(extra: dict, key: str) -> str:
    value = _value(extra, key)
    choices = _schema()[key]["choices"]
    if value not in choices:
        raise ValueError(f"qqbot {key} must be one of {', '.join(choices)}")
    return value


def _message_events(extra: dict, key: str) -> tuple[str, ...]:
    events = _string_list(_value(extra, key), key)
    if any(not _EVENT_NAME.fullmatch(name) for name in events):
        raise ValueError(f"qqbot {key} accepts only message creation events")
    return events


@dataclass(frozen=True)
class ScopeAccess:
    policy: str
    rules: tuple[dict[str, str], ...]

    def allows(self, *, guild_id: str, channel_id: str, user_id: str, allow_all: Callable[[], bool]) -> bool:
        if self.policy == "open":
            return allow_all()
        values = {"guild_id": guild_id, "channel_id": channel_id, "user_id": user_id}
        return self.policy == "allowlist" and any(
            all(values[key] == value for key, value in rule.items()) for rule in self.rules)

    @classmethod
    def from_extra(cls, extra: dict, scope: str) -> ScopeAccess:
        policy = _choice(extra, f"{scope}_policy")
        key = f"{scope}_allow_from"
        rules = _value(extra, key)
        if not isinstance(rules, list) or any(
            not isinstance(rule, dict) or not rule
            or any(field not in {"guild_id", "channel_id", "user_id"}
                   or not isinstance(value, str) or not value.strip() or "*" in value
                   for field, value in rule.items())
            for rule in rules
        ):
            raise ValueError(f"qqbot {key} must be a list of nonempty rules with explicit IDs")
        return cls(policy, tuple({key: val.strip() for key, val in rule.items()} for rule in rules))


@dataclass(frozen=True)
class ForumSubscription:
    scope: str
    kind: str
    access: ScopeAccess


@dataclass(frozen=True)
class MessageSubscriptions:
    handlers: dict[str, str]
    intent: int
    optional: tuple[str, ...]
    guild_dm: ScopeAccess
    forums: dict[str, ForumSubscription]

    @classmethod
    def from_extra(cls, extra: dict, guild: GuildConfig) -> MessageSubscriptions:
        c2c = _message_events(extra, "c2c_events")
        group_at = _message_events(extra, "group_at_events")
        group_all = _message_events(extra, "group_message_events")
        group_mode = _choice(extra, "group_message_mode")
        groups = {"disabled": (), "mentions": group_at, "all": group_all}[group_mode]
        if group_mode != "disabled" and not groups:
            raise ValueError("qqbot group_message_mode requires at least one event name")
        guild_dm = ScopeAccess.from_extra(extra, "guild_dm")
        dm_events = _message_events(extra, "guild_dm_events")
        routes = {
            "c2c_events": (c2c, "_handle_c2c_message"),
            "group_at_events": (group_at, "_handle_group_message"),
            "group_message_events": (group_all, "_handle_group_full_message"),
            "guild_at_events": (_message_events(extra, "guild_at_events"), "_handle_guild_message"),
            "guild_message_events": (_message_events(extra, "guild_message_events"), "_handle_guild_message"),
            "guild_dm_events": (dm_events, "_handle_dm_message"),
        }
        reserved = {event: key for key in routes for event in _schema()[key]["default"]}
        known: set[str] = set()
        for key, (events, _) in routes.items():
            if known.intersection(events) or any(reserved.get(event, key) != key for event in events):
                raise ValueError(f"qqbot {key} contains an event assigned to another message scenario")
            known.update(events)
        active = {*c2c, *groups, *guild.events}
        intent = guild.intent | (1 << 26)
        if c2c or groups:
            intent |= 1 << 25
        optional = []
        if guild.mode != "disabled":
            optional.append(f"guild_message_mode={guild.mode}")
        if group_mode == "all":
            optional.append("group_message_mode=all")
        if guild_dm.policy != "disabled":
            if not dm_events:
                raise ValueError("qqbot guild_dm requires at least one event name")
            active.update(dm_events)
            intent |= 1 << 12
            optional.append(f"guild_dm_policy={guild_dm.policy}")
        forums = {}
        forum_reserved = {name: scope for scope in _FORUM_INTENTS
                          for name in _schema()[f"{scope}_events"]["default"]}
        for scope, bit in _FORUM_INTENTS.items():
            access = ScopeAccess.from_extra(extra, scope)
            events = _value(extra, f"{scope}_events")
            if not isinstance(events, dict) or any(
                not isinstance(name, str) or not (match := _FORUM_EVENT_NAME.fullmatch(name))
                or match[1].lower() != kind or name in known or forum_reserved.get(name, scope) != scope
                for name, kind in events.items()
            ):
                raise ValueError(f"qqbot {scope}_events must map distinct creation events to thread, post, or reply")
            known.update(events)
            if access.policy != "disabled":
                if not events:
                    raise ValueError(f"qqbot {scope} requires at least one event name")
                intent |= bit
                optional.append(f"{scope}_policy={access.policy}")
                forums.update({name: ForumSubscription(scope, kind, access) for name, kind in events.items()})
        handlers = {event: handler for events, handler in routes.values() for event in events if event in active}
        return cls(handlers, intent, tuple(optional), guild_dm, forums)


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
