"""Offline coverage of QQ channel dispatch, authorization, and configuration."""

import asyncio
import json
import re
import time
from pathlib import Path

import aiohttp
import httpx
import pytest
import yaml
from aiohttp import web
from aiohttp.test_utils import TestServer
from gateway.config import GatewayConfig, PlatformConfig
from qqbot_plugin import adapter as adapter_module
from qqbot_plugin.adapter import QQAdapter
from qqbot_plugin.forum import ForumActivity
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
@pytest.mark.parametrize(("guild", "config_in_plugin", "event_type"), [
    ("guild", False, "AT_MESSAGE_CREATE"),
    (None, True, "AT_MESSAGE_CREATE"),
    ("dm-guild", True, "DIRECT_MESSAGE_CREATE"),
])
async def test_channel_queue_rechecks_current_allowlist(
    monkeypatch, _isolated_hermes_home, guild, config_in_plugin, event_type
):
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
    direct = event_type == "DIRECT_MESSAGE_CREATE"
    allow_key = "guild_dm_allow_from" if direct else "guild_allow_from"
    settings = (
        {"guild_dm_policy": "allowlist", allow_key: [{"guild_id": guild, "channel_id": "channel", "user_id": "sender"}]}
        if direct else {"guild_message_mode": "mentions", "guild_policy": "allowlist", allow_key: [guild or "channel"]}
    )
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
        await adapter._on_message(event_type, _payload(event_type, guild=guild)["d"])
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

        settings[allow_key] = [{"guild_id": guild, "user_id": "another-sender"}] if direct else ["channel"] if guild else []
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


@pytest.mark.parametrize(("mode", "guild_intent", "dm_policy", "dm_intent"), [
    ("disabled", 0, "disabled", 0),
    ("mentions", 1 << 30, "allowlist", 1 << 12),
    ("all", 1 << 9, "disabled", 0),
])
async def test_channel_intents_in_identify(mode, guild_intent, dm_policy, dm_intent):
    received = asyncio.get_running_loop().create_future()

    async def websocket(request):
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        received.set_result(await socket.receive_json())
        return socket

    app = web.Application()
    app.router.add_get("/ws", websocket)
    adapter = _adapter(guild_message_mode=mode, guild_dm_policy=dm_policy)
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
    assert payload["d"]["intents"] == (1 << 25) | (1 << 26) | guild_intent | dm_intent


async def test_unauthorized_optional_intents_are_diagnosed_without_reconnect(caplog):
    connections = 0

    async def reject_identify(request):
        nonlocal connections
        connections += 1
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        await socket.close(code=4014, message=b"disallowed intents")
        return socket

    app = web.Application()
    app.router.add_get("/ws", reject_identify)
    adapter = _adapter(private_forum_policy="allowlist", guild_dm_policy="allowlist")
    async with (
        TestServer(app) as server,
        aiohttp.ClientSession(trust_env=False) as client,
        client.ws_connect(server.make_url("/ws")) as socket,
    ):
        adapter._ws, adapter._running = socket, True
        await asyncio.wait_for(adapter._listen_loop(), 2)
    assert connections == 1 and adapter.has_fatal_error and not adapter.fatal_error_retryable
    assert "4014" in caplog.text and "private_forum_policy=allowlist" in caplog.text
    assert "guild_dm_policy=allowlist" in caplog.text


async def test_configured_group_full_messages_and_channel_dm_replies(monkeypatch):
    requests = []

    async def post(request):
        requests.append((request.path, await request.json()))
        return web.json_response({"id": "reply"})

    async def socket_handler(request):
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        async for _ in socket:
            pass
        return socket

    app = web.Application()
    app.router.add_get("/ws", socket_handler)
    app.router.add_post("/{path:.*}", post)
    guild = "test-guild-dm"
    adapter = _adapter(
        dm_policy="allowlist", allow_from=["sender"], group_message_mode="all",
        group_policy="allowlist", group_allow_from=["group"], guild_dm_policy="allowlist",
        guild_dm_allow_from=[{"guild_id": guild, "channel_id": "channel", "user_id": "sender"}],
    )
    adapter._access_token = "local-test-token"
    adapter._token_expires_at = time.time() + 600
    adapter._dispatch_payload({"op": 0, "t": "READY", "d": {"user": {"id": "bot-id"}}})
    delivered = []

    async def handle(event):
        delivered.append(event)

    adapter.set_message_handler(handle)
    c2c = {"id": "c2c", "content": "c2c", "author": {"user_openid": "sender"}}
    group = {"id": "group", "content": "<@another-user> group", "group_openid": "group",
             "author": {"member_openid": "sender"}, "mentions": [{"id": "another-user"}]}
    dm = _payload("DIRECT_MESSAGE_CREATE", guild=guild)["d"]
    dm["id"] = group["id"]  # Same wire ID in a different conversation.
    dm["content"] = "<@!bot-id> **channel private message**"
    async with (
        TestServer(app) as server,
        aiohttp.ClientSession(trust_env=False) as session,
        session.ws_connect(server.make_url("/ws")) as socket,
        httpx.AsyncClient(trust_env=False) as client,
    ):
        monkeypatch.setattr(adapter_module, "API_BASE", str(server.make_url("")).rstrip("/"))
        adapter._http_client, adapter._ws, adapter._running = client, socket, True
        for name, data in (("C2C_MESSAGE_CREATE", c2c), ("GROUP_MESSAGE_CREATE", group),
                           ("DIRECT_MESSAGE_CREATE", dm)):
            await adapter._on_message(name, data)
            await asyncio.gather(*adapter._background_tasks)
        await adapter._on_message("GROUP_AT_MESSAGE_CREATE", {**group, "id": "inactive"})
        await adapter._on_message("GROUP_MESSAGE_CREATE", {**group, "id": "self", "author": {"bot": True}})
        await adapter._on_message("DIRECT_MESSAGE_CREATE", {**dm, "id": "wrong-channel", "channel_id": "other"})
        await adapter._on_message("DIRECT_MESSAGE_CREATE", {**dm, "id": None})
        await adapter._on_message("DIRECT_MESSAGE_CREATE", dm)
        await asyncio.gather(*adapter._background_tasks)
        assert [event.text for event in delivered] == ["c2c", "<@another-user> group", "**channel private message**"]
        assert len({event.source.chat_id for event in delivered}) == 3
        assert delivered[-1].source.chat_id == f"guild-dm:{guild}"
        for event in delivered:
            assert (await adapter.send(event.source.chat_id, "answer", reply_to=event.message_id)).success
        proactive = await adapter.send(f"guild-dm:{guild}", "notice", metadata={"force_proactive_send": True})
        assert not proactive.success
        # The live adapter has seen a message, but an unanchored send must not borrow its ID.
        unanchored = await adapter.send(f"guild-dm:{guild}", "notice")
        assert not unanchored.success and not unanchored.retryable
    assert [path for path, _ in requests] == [
        "/v2/users/sender/messages", "/v2/groups/group/messages", f"/dms/{guild}/messages",
    ]
    assert requests[-1][1] == {"content": "answer", "msg_id": group["id"]}


@pytest.mark.parametrize("content", ['{"status":"ready"}', "[1,2,3]", '{"paragraphs":"literal"}'])
def test_forum_preserves_literal_json_text(content):
    activity = ForumActivity.from_payload({"thread_info": {"content": content}}, "thread")
    assert activity.text == content
    assert not activity.attachments


@pytest.mark.parametrize(("prefix", "bit"), [("open", 1 << 18), ("private", 1 << 28)])
async def test_optional_forum_notifications_are_read_only(caplog, prefix, bit):
    payload = {
        "guild_id": "guild", "channel_id": "channel", "author_id": "reader",
        "reply_info": {
            "thread_id": "topic", "post_id": "comment", "reply_id": "reply",
            "content": json.dumps({"paragraphs": [{"elems": [
                {"text": {"text": "Hello "}}, {"at_info": {"user_info": {"nick": "Nick"}}},
                {"image": {"third_url": "https://example.invalid/image.png"}},
            ]}]}),
            "attachments": [{"url": "https://example.invalid/document.pdf"}],
        },
    }
    scope = f"{prefix}_forum"
    adapter = _adapter(**{
        f"{scope}_policy": "allowlist",
        f"{scope}_allow_from": [{"guild_id": "guild", "channel_id": "channel", "user_id": "reader"}],
    })
    event_name = "OPEN_FORUM_REPLY_CREATE" if prefix == "open" else "FORUM_REPLY_CREATE"
    assert adapter._subscriptions.intent == (1 << 25) | (1 << 26) | bit
    assert len(adapter._subscriptions.forums) == 3
    assert not _adapter()._subscriptions.forums
    activity = ForumActivity.from_payload(payload, "reply")
    assert (activity.thread_id, activity.post_id, activity.item_id) == ("topic", "comment", "reply")
    assert activity.text == "Hello @Nick"
    assert activity.attachments == ("https://example.invalid/document.pdf", "https://example.invalid/image.png")
    subscription = adapter._subscriptions.forums[event_name]
    with caplog.at_level("INFO"):
        await adapter._on_forum_event(event_name, {**payload, "channel_id": "unlisted"}, subscription)
        await adapter._on_forum_event(event_name, {**payload, "author": {"bot": True}}, subscription)
        adapter._dispatch_payload({"op": 0, "t": event_name.replace("_CREATE", "_DELETE"), "d": payload})
        await adapter._on_forum_event(event_name, payload, subscription)
        await adapter._on_forum_event(event_name, payload, subscription)
    assert caplog.text.count("QQ forum notification") == 1
    assert "thread=topic post=comment item=reply" in caplog.text
    assert "no documented reply endpoint" in caplog.text
    assert not adapter._chat_type_map and not adapter._background_tasks
    refused = await adapter.send("forum:channel:topic", "answer")
    assert not refused.success and not refused.retryable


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
    {"guild_dm_events": ["DIRECT_MESSAGE_DELETE"]},
    {"guild_dm_allow_from": [{"user_id": "*"}]},
    {"guild_dm_allow_from": [{}]},
    {"open_forum_events": {"OPEN_FORUM_REPLY_DELETE": "reply"}},
    {"private_forum_events": {"FORUM_REPLY_CREATE": "thread"}},
])
def test_invalid_channel_configuration_is_rejected(extra):
    with pytest.raises(ValueError, match="qqbot"):
        _adapter(**extra)


def test_manifest_defaults_and_production_readme_example():
    root = Path(__file__).resolve().parents[1]
    schema = yaml.safe_load((root / "plugin.yaml").read_text(encoding="utf-8"))["config_schema"]
    assert {key: item["default"] for key, item in schema.items() if key.startswith("guild_")} == {
        "guild_dm_policy": "disabled",
        "guild_dm_events": ["DIRECT_MESSAGE_CREATE"],
        "guild_dm_allow_from": [],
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


def test_readme_optional_scenes_example():
    readme = Path(__file__).resolve().parents[1].joinpath("README.md").read_text(encoding="utf-8")
    example = readme.split("#### Group full intake, channel private messages, and forum notifications", 1)[1]
    platform = yaml.safe_load(re.search(r"```yaml\n(.*?)```", example, re.DOTALL)[1])["platforms"]["qqbot"]
    adapter = QQAdapter(PlatformConfig(**platform))
    assert adapter._subscriptions.intent == (1 << 25) | (1 << 26) | (1 << 12) | (1 << 18)
    assert "DIRECT_MESSAGE_CREATE" in adapter._subscriptions.handlers
    assert {forum.scope for forum in adapter._subscriptions.forums.values()} == {"open_forum"}


def test_setup_saved_default_preserves_existing_group_config(monkeypatch, _isolated_hermes_home):
    monkeypatch.setenv("HERMES_NONINTERACTIVE", "1")
    config_path = _isolated_hermes_home / "config.yaml"
    config_path.write_text("platforms:\n  qqbot:\n    extra:\n      group_policy: disabled\n", encoding="utf-8")
    _setup_guild_messages()
    extra = yaml.safe_load(config_path.read_text(encoding="utf-8"))["platforms"]["qqbot"]["extra"]
    assert extra["group_policy"] == extra["guild_message_mode"] == "disabled"
