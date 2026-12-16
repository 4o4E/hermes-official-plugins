"""Typing refresh behavior for the QQ adapter and gateway contract."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from gateway.config import PlatformConfig
from gateway.platforms.event import MessageEvent


def _adapter(**extra):
    from qqbot_plugin.adapter import QQAdapter

    adapter = QQAdapter(PlatformConfig(enabled=True, extra=extra))
    adapter._running = True
    adapter._ws = SimpleNamespace(closed=False)
    adapter._chat_type_map["chat-1"] = "c2c"
    adapter._last_msg_id["chat-1"] = "m1"
    adapter._api_request = AsyncMock(return_value={})
    return adapter


async def test_typing_sends_first_input_immediately_with_latest_message_and_duration():
    adapter = _adapter(input_second=7, refresh_interval=2)

    await adapter.send_typing("chat-1", metadata={"reply_to_message_id": "m1"})

    adapter._api_request.assert_awaited_once()
    method, path, body = adapter._api_request.await_args.args
    assert (method, path) == ("POST", "/v2/users/chat-1/messages")
    assert body["msg_type"] == 6
    assert body["msg_id"] == "m1"
    assert body["input_notify"] == {"input_type": 1, "input_second": 7}


async def test_new_inbound_message_can_refresh_immediately():
    adapter = _adapter(input_second=7, refresh_interval=2)
    await adapter.send_typing("chat-1")
    adapter._api_request.reset_mock()
    adapter._last_msg_id["chat-1"] = "m2"

    await adapter.send_typing("chat-1", metadata={"reply_to_message_id": "m2"})

    assert adapter._api_request.await_args.args[2]["msg_id"] == "m2"


async def test_keep_typing_refreshes_periodically_and_stops_on_event():
    adapter = _adapter(input_second=3, refresh_interval=1)
    stop_event = asyncio.Event()

    def received(*args, **kwargs):
        if adapter._api_request.await_count == 2:
            stop_event.set()
        return {}

    adapter._api_request.side_effect = received
    async with asyncio.timeout(3):
        await adapter._keep_typing("chat-1", stop_event=stop_event)
    assert adapter._api_request.await_count == 2
    assert not adapter._typing_due


async def test_keep_typing_stops_when_cancelled():
    adapter = _adapter(input_second=3, refresh_interval=1)
    task = asyncio.create_task(adapter._keep_typing("chat-1", interval=0.01))
    await asyncio.sleep(0)
    task.cancel()
    await task

    assert adapter._api_request.await_count == 1
    assert not adapter._typing_due


async def test_typing_refreshes_are_isolated_between_chats():
    adapter = _adapter()
    adapter._chat_type_map["chat-2"] = "c2c"
    adapter._last_msg_id["chat-2"] = "other-message"

    await adapter.send_typing("chat-1")
    await adapter.send_typing("chat-2")

    calls = adapter._api_request.await_args_list
    assert [call.args[1] for call in calls] == [
        "/v2/users/chat-1/messages", "/v2/users/chat-2/messages"]
    assert [call.args[2]["msg_id"] for call in calls] == ["m1", "other-message"]


async def test_typing_recovers_after_send_error_and_transport_reconnect():
    adapter = _adapter(input_second=3, refresh_interval=1)
    adapter._api_request.side_effect = [RuntimeError("temporary"), {}]
    await adapter.send_typing("chat-1")
    await adapter.send_typing("chat-1")
    await asyncio.sleep(1)
    adapter._ws.closed = True
    await adapter.send_typing("chat-1")
    assert adapter._api_request.await_count == 1
    adapter._ws.closed = False
    await adapter.send_typing("chat-1")
    assert adapter._api_request.await_count == 2


async def test_typing_indicator_can_be_disabled():
    adapter = _adapter(typing_enabled=False)

    await adapter.send_typing("chat-1")

    adapter._api_request.assert_not_awaited()


async def test_repeated_errors_back_off_only_the_affected_turn(monkeypatch):
    import qqbot_plugin.adapter as module

    adapter = _adapter()
    now = 100
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: now))
    adapter._api_request.side_effect = [RuntimeError("busy"), RuntimeError("busy"), {}, {}]
    await adapter.send_typing("chat-1")
    now += 15
    await adapter.send_typing("chat-1")
    now += 15
    await adapter.send_typing("chat-1")
    assert adapter._api_request.await_count == 2
    await adapter.send_typing("chat-1", metadata={"reply_to_message_id": "new"})
    now += 15
    await adapter.send_typing("chat-1")
    assert [call.args[2]["msg_id"] for call in adapter._api_request.await_args_list] == ["m1", "m1", "new", "m1"]


async def test_typing_falls_back_to_active_after_passive_expired():
    from qqbot_plugin.delivery import QQAPIError

    adapter = _adapter()
    adapter._api_request = AsyncMock(side_effect=[QQAPIError(400, 40034128, "expired"), {}])

    await adapter.send_typing("chat-1", metadata={"reply_to_message_id": "m1"})

    assert adapter._api_request.await_count == 2
    first = adapter._api_request.await_args_list[0].args[2]
    second = adapter._api_request.await_args_list[1].args[2]
    assert first["msg_id"] == "m1" and first["msg_type"] == 6
    assert "msg_id" not in second and "msg_seq" not in second and second["msg_type"] == 6
    assert adapter._limits.expired("chat-1", "m1")


@pytest.mark.parametrize(
    "extra",
    [
        {"input_second": 0},
        {"input_second": 61},
        {"input_second": "2"},
        {"refresh_interval": 0},
        {"input_second": 2, "refresh_interval": 2},
        {"input_second": 2, "refresh_interval": "1"},
    ],
)
def test_invalid_typing_configuration_fails_at_startup(extra):
    from qqbot_plugin.adapter import QQAdapter

    with pytest.raises(ValueError):
        QQAdapter(PlatformConfig(enabled=True, extra=extra))


@pytest.mark.parametrize("key", ["typing_enabled", "native_streaming"])
def test_boolean_switches_require_yaml_booleans(key):
    with pytest.raises(TypeError, match=key):
        _adapter(**{key: "false"})


async def test_typing_configuration_defaults_to_sixty_second_input():
    adapter = _adapter()

    await adapter.send_typing("chat-1")

    assert adapter._api_request.await_args.args[2]["input_notify"]["input_second"] == 60


async def test_typing_duration_lower_bound():
    with pytest.raises(ValueError, match="input_second must be an integer from 2 to 60"):
        _adapter(input_second=1, refresh_interval=1)
    adapter = _adapter(input_second=2, refresh_interval=1)
    await adapter.send_typing("chat-1")
    assert adapter._api_request.await_args.args[2]["input_notify"]["input_second"] == 2


async def test_platform_typing_indicator_disables_qq_typing():
    from qqbot_plugin.adapter import QQAdapter

    adapter = QQAdapter(PlatformConfig(enabled=True, typing_indicator=False, extra={}))
    adapter._running = True
    adapter._ws = SimpleNamespace(closed=False)
    adapter._last_msg_id["chat-1"] = "m1"
    adapter._chat_type_map["chat-1"] = "c2c"
    adapter._api_request = AsyncMock(return_value={})

    await adapter.send_typing("chat-1")
    adapter._api_request.assert_not_awaited()


@pytest.mark.parametrize("outcome", ["success", "failure", "timeout", "cancel"])
async def test_gateway_turn_releases_typing_and_orphaned_stream(outcome):
    adapter = _adapter()
    event = MessageEvent(text="question", message_id="turn-msg",
                         source=adapter.build_source(chat_id="chat-1", chat_type="dm", user_id="chat-1"))
    running = asyncio.Event()

    async def handler(inbound):
        assert adapter._api_request.await_args.args[2]["msg_id"] == inbound.message_id
        await adapter.send_stream_frame("", chat_id="chat-1", turn_id="turn", reply_to=inbound.message_id)
        running.set()
        if outcome == "cancel":
            await asyncio.Event().wait()
        if outcome == "failure":
            raise RuntimeError("handler failed")
        if outcome == "timeout":
            async with asyncio.timeout(0):
                await asyncio.sleep(0)

    adapter.set_message_handler(handler)
    await adapter.handle_message(event)
    task, = adapter._session_tasks.values()
    async with asyncio.timeout(3):
        await running.wait()
        if outcome == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            await task
    assert not adapter._typing_tasks and not adapter._typing_due and not adapter._streams
    notices = [call for call in adapter._api_request.await_args_list if call.args[2]["msg_type"] == 6]
    assert len(notices) == 1
