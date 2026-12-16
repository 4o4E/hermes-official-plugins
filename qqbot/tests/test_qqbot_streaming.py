"""QQ wire protocol tests, including the actual gateway consumer and turn cleanup."""

import asyncio
import json
import time
from types import SimpleNamespace

import httpx
import pytest
from gateway.config import PlatformConfig
from gateway.platforms.event import MessageEvent, ProcessingOutcome
from gateway.stream_consumer import GatewayStreamConsumer, StreamConsumerConfig
from qqbot_plugin.adapter import QQAdapter
from qqbot_plugin.delivery import MessageLimits, QQAPIError


@pytest.fixture
async def bot():
    requests = []
    responses = []

    def handle(request):
        body = json.loads(request.content) if request.content else {}
        requests.append((request.method, request.url.path, body))
        if responses:
            return responses.pop(0)
        return httpx.Response(200, json={"id": "stream" if request.url.path.endswith("stream_messages") else "sent"})

    adapter = QQAdapter(PlatformConfig(enabled=True))
    adapter._access_token = "test"
    adapter._token_expires_at = time.time() + 600
    adapter._running = True
    adapter._ws = SimpleNamespace(closed=False)
    adapter._last_msg_id["u"] = "inbound"
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        adapter._http_client = client
        yield adapter, requests, responses


async def frame(adapter, content="", *, end=False, **route):
    return await adapter.send_stream_frame(
        content, finalize=end, **{"chat_id": "u", "turn_id": "turn", "reply_to": "inbound", **route})


@pytest.mark.parametrize("mode", ["append", "replace"])
async def test_stream_protocol_and_typing_handoff(bot, mode):
    adapter, requests, responses = bot
    adapter._stream_mode = mode
    assert adapter.supports_native_streaming(chat_type="dm", metadata=None)
    assert not adapter.supports_native_streaming(chat_type="group")
    assert await frame(adapter)
    assert not requests
    await adapter.send_typing("u")
    await adapter.stop_typing("u")
    responses.extend([httpx.Response(200, json={"id": "first"}), httpx.Response(200, json={"id": "next"})])
    assert await frame(adapter, "你好")
    await adapter.send_typing("u")
    assert await frame(adapter, "你好，")
    assert await frame(adapter, "你好，世界", end=True)
    assert not adapter._streams and not adapter._typing_due
    assert requests[0][2]["msg_type"] == 6
    assert requests[0][2]["msg_seq"] == 1
    assert all(r[:2] == ("POST", "/v2/users/u/stream_messages") for r in requests[1:])
    frames = [r[2] for r in requests[1:]]
    assert [f["input_state"] for f in frames] == [1, 1, 10]
    assert [f["index"] for f in frames] == [0, 1, 2]
    assert [f.get("stream_msg_id") for f in frames] == [None, "first", "next"]
    assert all(f["msg_seq"] == 2 and f["msg_id"] == "inbound" for f in frames)
    assert all(f["input_mode"] == mode and f["content_type"] == "markdown" for f in frames)
    expected = ["你好", "，", "世界"] if mode == "append" else ["你好", "你好，", "你好，世界"]
    assert [f["content_raw"] for f in frames] == expected


async def test_replace_never_rewrites_accepted_prefix(bot):
    adapter, requests, _ = bot
    adapter._stream_mode = "replace"
    await frame(adapter)
    await frame(adapter, "original")
    await frame(adapter, "temporary")
    assert await frame(adapter, "corrected", end=True)
    assert [r[2]["content_raw"] for r in requests[:2]] == ["original", "original"]
    assert requests[2][:2] == ("DELETE", "/v2/users/u/messages/stream")
    assert requests[3][2]["markdown"]["content"] == "corrected"


async def test_unavailable_stream_waits_for_final_before_fallback(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(404, text="unsupported"))
    await frame(adapter)
    await frame(adapter, "partial")
    await frame(adapter, "partial answer")
    assert len(requests) == 1
    assert await frame(adapter, "partial answer!", end=True)
    assert len(requests) == 2
    assert requests[-1][1] == "/v2/users/u/messages"
    assert requests[-1][2]["markdown"]["content"] == "partial answer!"


@pytest.mark.parametrize("code", [40007, 40034128, 50002])
async def test_partial_failure_sends_only_unacknowledged_tail(bot, code):
    adapter, requests, responses = bot
    await frame(adapter)
    await frame(adapter, "prefix")
    responses.append(httpx.Response(200, json={"err_code": code}, headers={"Retry-After": "8"}))
    assert await frame(adapter, "prefix-tail", end=True)
    ordinary = [body for _, path, body in requests if path.endswith("/messages")]
    assert len(ordinary) == 1 and ordinary[0]["markdown"]["content"] == "-tail"
    assert ("msg_id" in ordinary[0]) == (code != 40034128)
    assert not adapter._streams


async def test_retry_preserves_index_and_reply_sequence(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(429, json={"code": 50002}, headers={"Retry-After": "0.01"}))
    await frame(adapter)
    await frame(adapter, "hello")
    assert await frame(adapter, "hello!", end=True)
    assert requests[0] == requests[1]
    assert requests[2][2]["index"] == 1


async def test_server_length_and_local_length_leave_no_gap(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(200, json={"id": "stream", "remain_msg_len": 2}))
    await frame(adapter)
    await frame(adapter, "abc")
    assert await frame(adapter, "abcdefgh", end=True)
    assert requests[1][2]["content_raw"] == "de" and requests[1][2]["input_state"] == 10
    assert requests[2][2]["markdown"]["content"] == "fgh"
    requests.clear()
    await frame(adapter)
    assert await frame(adapter, "a" * 4000 + "尾部", end=True)
    assert requests[0][2]["content_raw"] == "a" * 4000
    assert requests[-1][2]["markdown"]["content"] == "尾部"


async def test_concurrent_turns_and_cancelled_consumer(bot):
    adapter, requests, _ = bot
    second = {"chat_id": "v", "reply_to": "next", "turn_id": "another"}
    await asyncio.gather(frame(adapter), frame(adapter, **second))
    await asyncio.gather(frame(adapter, "one"), frame(adapter, "two", **second))
    event = MessageEvent(text="question", source=adapter.build_source(chat_id="u"), message_id="inbound")
    await adapter.on_processing_complete(event, ProcessingOutcome.CANCELLED)
    assert requests[-1][2]["input_state"] == 10 and requests[-1][2]["content_raw"] == ""
    assert await frame(adapter, "two!", end=True, **second)
    assert requests[-1][1] == "/v2/users/v/stream_messages"
    assert requests[-1][2]["content_raw"] == "!"
    assert not adapter._streams


async def test_consumer_tool_overlay_and_authoritative_final(bot):
    adapter, requests, _ = bot
    consumer = GatewayStreamConsumer(adapter, "u", StreamConsumerConfig(chat_type="dm", cursor=""),
                                     initial_reply_to_id="inbound")
    task = asyncio.create_task(consumer.run())
    await asyncio.sleep(0)
    assert consumer.accepts_tool_progress
    consumer.on_tool_progress("🔍 Searching")
    await asyncio.sleep(0.1)
    assert not requests
    consumer.on_delta("The answer is ")
    consumer.on_segment_break()
    await asyncio.sleep(0.1)
    consumer.on_tool_progress("🔍 Searching")
    await asyncio.sleep(0.1)
    consumer.on_delta("42")
    consumer.finish("The answer is 42.")
    await task
    assert consumer.final_content_delivered and consumer.delivered_final_matches("The answer is 42.")
    assert "".join(r[2]["content_raw"] for r in requests) == "The answer is 42."
    assert requests[-1][2]["input_state"] == 10
    assert not adapter._streams


async def test_group_consumer_has_no_permanent_previews(bot):
    adapter, requests, _ = bot
    adapter._chat_type_map["g"] = "group"
    consumer = GatewayStreamConsumer(adapter, "g", StreamConsumerConfig(chat_type="group", cursor=""),
                                     initial_reply_to_id="group-in")
    task = asyncio.create_task(consumer.run())
    consumer.on_delta("partial text ")
    await asyncio.sleep(0.1)
    assert not requests
    consumer.finish("partial text completed")
    await task
    assert len(requests) == 1 and requests[0][1] == "/v2/groups/g/messages"
    assert requests[0][2]["markdown"]["content"] == "partial text completed"


async def test_consumer_retries_only_missing_suffix_after_two_failures(bot):
    adapter, requests, responses = bot
    consumer = GatewayStreamConsumer(adapter, "u", StreamConsumerConfig(chat_type="dm", cursor=""),
                                     initial_reply_to_id="inbound")
    task = asyncio.create_task(consumer.run())
    consumer.on_delta("confirmed")
    consumer.on_segment_break()
    await asyncio.sleep(0.1)
    responses.extend([httpx.Response(400, json={"err_code": 40007}),
                      httpx.Response(200, json={"id": "stream"}),
                      httpx.Response(403, json={"code": 40034105})])
    consumer.finish("confirmed missing")
    await task
    assert consumer.final_content_delivered
    ordinary = [body for _, path, body in requests if path.endswith("/messages")]
    assert [b["markdown"]["content"] for b in ordinary] == [" missing", " missing"]
    assert not adapter._pending_tails


async def test_plain_text_and_temporary_fences(bot):
    adapter, requests, _ = bot
    adapter._markdown_support = False
    await frame(adapter)
    await frame(adapter, "**bold**")
    await frame(adapter, "**bold** text", end=True)
    assert all(r[2]["content_type"] == "text" for r in requests)
    assert "".join(r[2]["content_raw"] for r in requests) == "bold text"
    requests.clear()
    adapter._markdown_support = True
    await frame(adapter)
    await frame(adapter, "```python\nx\n```")
    assert await frame(adapter, "```python\nx = 42\n```", end=True)
    assert "".join(r[2]["content_raw"] for r in requests) == "```python\nx = 42\n```"


async def test_no_empty_message_for_tool_only_consumer(bot):
    adapter, requests, _ = bot
    consumer = GatewayStreamConsumer(adapter, "u", StreamConsumerConfig(chat_type="dm", cursor=""),
                                     initial_reply_to_id="inbound")
    consumer.finish()
    await consumer.run()
    assert not requests and not adapter._streams


async def test_markdown_denied_and_unsupported_stream(bot):
    adapter, requests, responses = bot
    responses.extend([httpx.Response(403, json={"err_code": 40034105}),
                      httpx.Response(400, json={"err_code": 40034127})])
    await frame(adapter)
    assert await frame(adapter, "final", end=True)
    assert requests[-1][2]["msg_type"] == 0 and requests[-1][2]["content"] == "final"
    assert requests[-1][2]["msg_seq"] == requests[-2][2]["msg_seq"]


@pytest.mark.parametrize("extra", [{"input_mode": "delta"}, {"admin_groups": "g"}])
def test_stream_settings_are_validated(extra):
    with pytest.raises(ValueError):
        QQAdapter(PlatformConfig(enabled=True, extra=extra))


def test_plugin_settings_and_platform_override(monkeypatch):
    import importlib

    register = importlib.import_module("qqbot_plugin.register")
    monkeypatch.setattr(register, "core_ships_qqbot", lambda: False)
    kwargs = {}
    settings = {"native_streaming": False}
    ctx = SimpleNamespace(manifest=SimpleNamespace(config_schema=settings), get_config=settings.get,
                          register_platform=kwargs.update)
    register.register(ctx)
    factory = kwargs["adapter_factory"]
    assert not factory(PlatformConfig()).supports_native_streaming(chat_type="dm")
    enabled = factory(PlatformConfig(extra={"native_streaming": True}))
    assert enabled.supports_native_streaming(chat_type="dm")


async def test_passive_window_and_proactive_approval(bot):
    adapter, requests, responses = bot
    adapter._limits.received("u", "old", time.time() - 3601)
    await adapter.send("u", "late", reply_to="old")
    await adapter.send("u", "approval", reply_to="inbound", metadata={"force_proactive_send": True})
    assert all("msg_id" not in r[2] and "msg_seq" not in r[2] for r in requests)
    responses.append(httpx.Response(400, json={"err_code": 40034005}))
    assert (await adapter.send("u", "answer", reply_to="inbound")).success
    assert requests[-2][2]["msg_id"] == "inbound"
    assert "msg_id" not in requests[-1][2]


async def test_expired_midstream_uses_proactive_tail(bot):
    adapter, requests, _ = bot
    await frame(adapter)
    await frame(adapter, "started")
    adapter._limits.expire("u", "inbound")
    assert await frame(adapter, "started and finished", end=True)
    assert requests[-2][2]["input_state"] == 10
    assert requests[-1][1] == "/v2/users/u/messages"
    assert "msg_id" not in requests[-1][2]
    assert requests[-1][2]["markdown"]["content"] == " and finished"


async def test_typing_reserves_passive_slot_for_final_and_shared_media_sequence(bot):
    adapter, requests, responses = bot
    for _ in range(4):
        await adapter.send_typing("u")
        await adapter.stop_typing("u")
    assert [req[2].get("msg_seq") for req in requests] == [1, 2, 3, None]
    responses.append(httpx.Response(200, json={"file_info": "image"}))
    result = await adapter.send_image("u", "https://example.org/image.png", reply_to="inbound")
    assert result.success and requests[-1][2]["msg_seq"] == 4
    assert (await adapter.send("u", "tail", reply_to="inbound")).success
    assert "msg_id" not in requests[-1][2]


async def test_typing_failure_does_not_hold_up_content(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(400, json={"err_code": 50059}))
    await adapter.send_typing("u")
    await adapter.send_typing("u")
    assert (await adapter.send("u", "answer", reply_to="inbound")).success
    assert [r[2]["msg_type"] for r in requests] == [6, 2]


async def test_concurrent_replies_and_http_backoff(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(429, json={"code": 50002}, headers={"Retry-After": "0.01"}))
    result = await asyncio.gather(*(adapter.send("u", str(i), reply_to="inbound") for i in range(4)))
    assert all(r.success for r in result)
    assert len(requests) == 5
    assert requests.count(requests[0]) == 2
    assert {r[2]["msg_seq"] for r in requests} == {1, 2, 3, 4}


@pytest.mark.parametrize("kind,chat,limit", [("c2c", "u", 4), ("group", "g", 5), ("group", "admin", 50)])
def test_passive_reservations(kind, chat, limit):
    limits = MessageLimits(["admin"])
    assert [limits.reserve(kind, chat, "id")["msg_seq"] for _ in range(limit)] == list(range(1, limit + 1))
    assert not limits.reserve(kind, chat, "id")
    assert limits.reserve(kind, chat, "new")["msg_seq"] == 1


async def test_proactive_limits_per_recipient_and_endpoint(monkeypatch):
    import qqbot_plugin.delivery as module

    now = 0
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: now, time=lambda: now))
    limits = MessageLimits([])
    for _ in range(20):
        await limits.acquire("messages", "group", "g", proactive=True, typing=False)
    with pytest.raises(QQAPIError) as exc:
        await limits.acquire("messages", "group", "g", proactive=True, typing=False)
    assert exc.value.retry_after == 60
    await limits.acquire("messages", "group", "other", proactive=True, typing=False)
    for _ in range(49):
        now += 61
        for _ in range(20):
            await limits.acquire("messages", "group", "g", proactive=True, typing=False)
    now += 61
    with pytest.raises(QQAPIError) as exc:
        await limits.acquire("messages", "group", "g", proactive=True, typing=False)
    assert exc.value.retry_after > 3600
    for endpoint, cap in [("stream_messages", 50), ("messages", 100)]:
        for _ in range(cap):
            await limits.acquire(endpoint, "c2c", "u", proactive=False, typing=False)
        with pytest.raises(QQAPIError):
            await limits.acquire(endpoint, "c2c", "u", proactive=False, typing=True)
