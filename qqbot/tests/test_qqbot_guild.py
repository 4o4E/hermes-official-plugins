"""Offline coverage of QQ channel dispatch, authorization, and configuration."""

import asyncio
import re
import time
from pathlib import Path

import aiohttp
import pytest
import yaml
from aiohttp import web
from aiohttp.test_utils import TestServer
from gateway.config import GatewayConfig, PlatformConfig
from qqbot_plugin.adapter import QQAdapter
from qqbot_plugin.register import _setup_guild_messages


def _adapter(**extra):
    return QQAdapter(PlatformConfig(enabled=True, extra=extra))


def _payload(event_type, *, guild="guild", author=None):
    return {
        "op": 0, "t": event_type, "s": 11,
        "d": {
            "id": "inbound-message",
            "guild_id": guild,
            "channel_id": "channel",
            "content": "  频道消息  ",
            "author": {"id": "sender", "username": "Account"} if author is None else author,
            "member": {"nick": "Nickname"},
            "timestamp": "2026-12-19T12:00:00+08:00",
        },
    }


@pytest.mark.parametrize(("mode", "event_type"), [
    ("mentions", "AT_MESSAGE_CREATE"),
    ("mentions", "GUILD_AT_MESSAGE_CREATE"),
    ("all", "MESSAGE_CREATE"),
    ("all", "GUILD_MESSAGE_CREATE"),
    ("mentions", "CUSTOM_AT_MESSAGE_CREATE"),
])
async def test_channel_dispatch_reaches_gateway_with_channel_reply_route(monkeypatch, mode, event_type):
    from gateway.run import GatewayRunner

    extra = {
        "group_policy": "disabled",
        "guild_message_mode": mode,
        "guild_policy": "allowlist",
        "guild_allow_from": ["guild"],
    }
    if event_type == "CUSTOM_AT_MESSAGE_CREATE":
        extra["guild_at_events"] = [event_type]
    adapter = _adapter(**extra)
    # A DM allowlist must not override the verified channel allowlist at gateway intake.
    monkeypatch.setenv("QQ_ALLOWED_USERS", "different-dm-sender")
    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(platforms={adapter.platform: adapter.config})
    runner.adapters = {adapter.platform: adapter}

    received = asyncio.get_running_loop().create_future()

    async def handle(event):
        received.set_result(event)

    adapter.set_message_handler(handle)
    try:
        adapter._dispatch_payload(_payload(event_type))
        event = await asyncio.wait_for(received, 2)
        assert event.text == "频道消息"
        assert event.message_id == "inbound-message"
        assert event.source.guild_id == "guild"
        assert event.source.chat_id == "channel"
        assert event.source.chat_type == "group"
        assert event.source.user_id == "sender"
        assert event.source.user_name == "Nickname"
        assert runner._is_user_authorized(event.source)
        assert adapter._text_sender(adapter._guess_chat_type(event.source.chat_id)) == adapter._send_guild_text
    finally:
        await adapter.cancel_background_tasks()


@pytest.mark.plugin_registry
@pytest.mark.parametrize(("guild", "config_in_plugin"), [("guild", False), (None, True)])
async def test_channel_queue_rechecks_current_allowlist(monkeypatch, _isolated_hermes_home, guild, config_in_plugin):
    from gateway.config import load_gateway_config
    from gateway.run import GatewayRunner
    from gateway.session_authority import initialize_session_authority
    from gateway.session_envelope import check_native_route
    from gateway.session_ingress_context import native_callback, register_transport_home
    from gateway.session_runtime_workers import mutation_tasks
    from persistence.core.errors import AuthorityRefusal
    from persistence_assembly import close_stores_under

    monkeypatch.setenv("GATEWAY_ALLOWED_USERS", "")
    monkeypatch.setenv("GATEWAY_ALLOW_ALL_USERS", "false")
    config_path = _isolated_hermes_home / "config.yaml"
    settings = {
        "guild_message_mode": "mentions",
        "guild_policy": "allowlist",
        "guild_allow_from": [guild or "channel"],
    }
    platform = "qqbot"
    platform_config = {"enabled": True, "extra": {"group_policy": "disabled"}}
    config = {"platforms": {platform: platform_config}}
    if config_in_plugin:
        config["plugins"] = {"entries": {platform: {"settings": settings}}}
    else:
        platform_config["extra"].update(settings)
        settings = platform_config["extra"]
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")

    adapter = QQAdapter(PlatformConfig(**platform_config), settings=settings if config_in_plugin else None)
    runner = GatewayRunner(load_gateway_config(strict=True))
    adapter.gateway_runner = runner
    runner.adapters = {adapter.platform: adapter}
    authority = await initialize_session_authority(runner, profile_id="default", instance_id="qqbot-guild-test")
    register_transport_home(runner, None, _isolated_hermes_home)

    events = []

    async def capture(event):
        events.append(event)

    adapter.set_message_handler(capture)
    try:
        await adapter._on_message("AT_MESSAGE_CREATE", _payload("AT_MESSAGE_CREATE", guild=guild)["d"])
        await asyncio.gather(*adapter._background_tasks)
        event, = events
        with native_callback(runner, event, _isolated_hermes_home):
            receipt = await authority.admit_native(event)
        # Hold the committed row at the scheduling boundary before any model turn starts.
        drain = authority.sessions[receipt.ref.session_id].task
        drain.cancel()
        await asyncio.gather(drain, return_exceptions=True)
        rows = authority.persistence.admissions.list(session_id=receipt.ref.session_id)
        row, = rows
        assert (row.admission_id, row.request_id, row.status) == (receipt.admission_id, event.message_id, "queued")
        await check_native_route(runner, row.payload, receipt.ref.session_id, event.source, adapter)

        settings["guild_allow_from"] = ["channel"] if guild else []
        config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
        with pytest.raises(AuthorityRefusal, match="permission_denied"):
            await authority._claim_next(receipt.ref, authority.sessions[receipt.ref.session_id])
        assert authority.persistence.admissions.list(session_id=receipt.ref.session_id) == rows
    finally:
        await adapter.cancel_background_tasks()
        await asyncio.gather(*mutation_tasks(authority))
        close_stores_under(authority.persistence.scope.profile_dir)


@pytest.mark.parametrize(("extra", "event_type", "guild", "author", "allow_all", "accepted"), [
    ({}, "AT_MESSAGE_CREATE", "guild", None, False, False),
    ({"guild_message_mode": "disabled", "guild_policy": "open"}, "AT_MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_policy": "disabled", "guild_allow_from": ["guild"]}, "AT_MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_policy": "allowlist", "guild_allow_from": []}, "AT_MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_policy": "allowlist", "guild_allow_from": ["channel"]}, "AT_MESSAGE_CREATE", "guild", None, False, False),
    ({"guild_policy": "allowlist", "guild_allow_from": ["channel"]}, "AT_MESSAGE_CREATE", None, None, False, True),
    ({"guild_policy": "open"}, "AT_MESSAGE_CREATE", "guild", None, False, False),
    ({"guild_policy": "open"}, "AT_MESSAGE_CREATE", "guild", None, True, True),
    ({"guild_policy": "inherit", "group_policy": "allowlist", "groupAllowFrom": "guild"},
     "AT_MESSAGE_CREATE", "guild", None, False, True),
    ({"guild_policy": "inherit", "group_policy": "disabled", "group_allow_from": ["guild"]},
     "AT_MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_at_events": ["CUSTOM_AT_MESSAGE_CREATE"], "guild_policy": "open"},
     "AT_MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_policy": "open"}, "MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_message_mode": "all", "guild_policy": "open"}, "AT_MESSAGE_CREATE", "guild", None, True, False),
    ({"guild_message_mode": "all", "guild_policy": "open"}, "MESSAGE_CREATE", "guild", {"id": "bot", "bot": True},
     True, False),
    ({"guild_policy": "open"}, "AT_MESSAGE_CREATE", "guild", {"id": None}, True, False),
])
async def test_channel_intake_policy(monkeypatch, extra, event_type, guild, author, allow_all, accepted):
    monkeypatch.setenv("GATEWAY_ALLOW_ALL_USERS", "false")
    monkeypatch.setenv("QQ_ALLOW_ALL_USERS", "true" if allow_all else "false")
    adapter = _adapter(**{"guild_message_mode": "mentions", **extra})
    received = []

    async def handle(event):
        received.append(event)

    adapter.set_message_handler(handle)
    await adapter._on_message(event_type, _payload(event_type, guild=guild, author=author)["d"])
    await asyncio.gather(*adapter._background_tasks)
    assert len(received) == int(accepted)
    assert ("channel" in adapter._chat_type_map) == accepted


@pytest.mark.parametrize(("mode", "guild_intent"), [("disabled", 0), ("mentions", 1 << 30), ("all", 1 << 9)])
async def test_channel_intents_in_identify(mode, guild_intent):
    received = asyncio.get_running_loop().create_future()

    async def websocket(request):
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        received.set_result(await socket.receive_json())
        return socket

    app = web.Application()
    app.router.add_get("/ws", websocket)
    adapter = _adapter(guild_message_mode=mode)
    adapter._access_token = "local-test-token"
    adapter._token_expires_at = time.time() + 600
    async with (
        TestServer(app) as server,
        aiohttp.ClientSession(trust_env=False) as client,
        client.ws_connect(server.make_url("/ws")) as socket,
    ):
        adapter._ws = socket
        await adapter._send_identify()
        payload = await asyncio.wait_for(received, 2)
    assert payload["op"] == 2
    assert payload["d"]["intents"] == (1 << 25) | (1 << 12) | (1 << 26) | guild_intent


@pytest.mark.parametrize("extra", [
    {"guild_message_mode": True},
    {"guild_policy": "pairing"},
    {"guild_allow_from": "guild"},
    {"guild_allow_from": [123]},
    {"guild_allow_from": ["*"]},
    {"guild_at_events": ["DIRECT_MESSAGE_CREATE"]},
    {"guild_at_events": ["MESSAGE_CREATE"]},
    {"guild_message_events": ["AT_MESSAGE_CREATE"]},
    {"guild_at_events": ["CUSTOM_MESSAGE_CREATE"], "guild_message_events": ["CUSTOM_MESSAGE_CREATE"]},
    {"guild_message_mode": "mentions", "guild_at_events": []},
])
def test_invalid_channel_configuration_is_rejected(extra):
    with pytest.raises(ValueError, match="qqbot guild"):
        _adapter(**extra)


def test_manifest_defaults_and_production_readme_example():
    root = Path(__file__).resolve().parents[1]
    schema = yaml.safe_load((root / "plugin.yaml").read_text(encoding="utf-8"))["config_schema"]
    assert {key: item["default"] for key, item in schema.items() if key.startswith("guild_")} == {
        "guild_message_mode": "disabled",
        "guild_policy": "disabled",
        "guild_allow_from": [],
        "guild_at_events": ["AT_MESSAGE_CREATE", "GUILD_AT_MESSAGE_CREATE"],
        "guild_message_events": ["MESSAGE_CREATE", "GUILD_MESSAGE_CREATE"],
    }
    adapter = _adapter(group_policy="open")
    assert adapter._guild.mode == adapter._guild.policy == "disabled"
    assert not adapter._guild.allow_from and not adapter._guild.events and adapter._guild.intent == 0
    readme = (root / "README.md").read_text(encoding="utf-8")
    example = readme.split("#### Production example for QQ channels", 1)[1]
    platform = yaml.safe_load(re.search(r"```yaml\n(.*?)```", example, re.DOTALL)[1])["platforms"]["qqbot"]
    adapter = QQAdapter(PlatformConfig(**platform))
    guild_id = platform["extra"]["guild_allow_from"][0]
    assert adapter._guild.events == ("AT_MESSAGE_CREATE", "GUILD_AT_MESSAGE_CREATE")
    assert adapter._is_guild_allowed(guild_id) and not adapter._is_guild_allowed("unlisted")
    assert not adapter._is_group_allowed(guild_id)


def test_setup_saved_default_preserves_existing_group_config(monkeypatch, _isolated_hermes_home):
    monkeypatch.setenv("HERMES_NONINTERACTIVE", "1")
    config_path = _isolated_hermes_home / "config.yaml"
    config_path.write_text("platforms:\n  qqbot:\n    extra:\n      group_policy: disabled\n", encoding="utf-8")
    _setup_guild_messages()
    extra = yaml.safe_load(config_path.read_text(encoding="utf-8"))["platforms"]["qqbot"]["extra"]
    assert extra["group_policy"] == extra["guild_message_mode"] == "disabled"
