"""QQ wire protocol tests, including the actual gateway consumer and turn cleanup."""

import asyncio
import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import yaml
from aiohttp import web
from aiohttp.test_utils import TestServer
from gateway.config import PlatformConfig
from gateway.platforms.event import MessageEvent, ProcessingOutcome
from gateway.stream_consumer import GatewayStreamConsumer, StreamConsumerConfig
from qqbot_plugin import adapter as adapter_module
from qqbot_plugin.adapter import QQAdapter
from qqbot_plugin.delivery import MessageLimits, QQAPIError


@pytest.fixture
async def bot():
    requests = []
    responses = []

    async def handle(request):
        body = json.loads(request.content) if request.content else {}
        requests.append((request.method, request.url.path, body))
        if responses:
            response = responses.pop(0)
            if isinstance(response, asyncio.Future):
                return await response
            if isinstance(response, httpx.HTTPError):
                raise response
            return response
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


@pytest.fixture
def qq_http(monkeypatch):
    @asynccontextmanager
    async def connect(handler, *, mode="append"):
        app = web.Application()
        app.router.add_route("*", "/v2/users/u/{endpoint:.*}", handler)
        adapter = QQAdapter(PlatformConfig(enabled=True, extra={"input_mode": mode}))
        adapter._access_token = "test"
        adapter._token_expires_at = time.time() + 600
        adapter._running = True
        adapter._ws = SimpleNamespace(closed=False)
        async with TestServer(app) as server, httpx.AsyncClient(trust_env=False) as client:
            monkeypatch.setattr(adapter_module, "API_BASE", str(server.make_url("")).rstrip("/"))
            adapter._http_client = client
            yield adapter

    return connect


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
    responses.extend([httpx.Response(200, json={"id": "first"}),
                      httpx.Response(200, json={"id": "typing"}),
                      httpx.Response(200, json={"id": "next"})])
    assert await frame(adapter, "你好")
    await adapter.send_typing("u")
    assert await frame(adapter, "你好，")
    assert await frame(adapter, "你好，世界", end=True)
    assert not adapter._streams and not adapter._typing_due
    typing = [r[2] for r in requests if r[2].get("msg_type") == 6]
    assert len(typing) == 2
    assert all("msg_id" not in b and "msg_seq" not in b for b in typing)
    frames = [body for _, path, body in requests if path.endswith("/stream_messages")]
    assert [f["input_state"] for f in frames] == [1, 1, 10]
    assert [f["index"] for f in frames] == [0, 1, 2]
    assert [f.get("stream_msg_id") for f in frames] == [None, "first", "next"]
    assert all(f["msg_seq"] == 1 and f["msg_id"] == "inbound" for f in frames)
    assert all(f["input_mode"] == mode and f["content_type"] == "markdown" for f in frames)
    expected = ["你好", "，", "世界"] if mode == "append" else ["你好", "你好，", "你好，世界"]
    assert [f["content_raw"] for f in frames] == expected


async def test_stream_strips_hermes_cursor_from_interim_frames(bot):
    adapter, requests, responses = bot
    responses.extend([httpx.Response(200, json={"id": "s1"}) for _ in range(4)])
    await frame(adapter)
    assert await frame(adapter, "你好 ▉")
    assert await frame(adapter, "你好，世界 ▉")
    assert await frame(adapter, "你好，世界", end=True)
    frames = [body for _, path, body in requests if path.endswith("/stream_messages")]
    assert [f["content_raw"] for f in frames] == ["你好", "，世界", ""]
    assert [f["input_state"] for f in frames] == [1, 1, 10]
    assert all("▉" not in f["content_raw"] for f in frames)
    assert not any(method == "DELETE" for method, _, _ in requests)


async def test_stream_strips_leading_newlines_like_final_response(bot):
    adapter, requests, responses = bot
    responses.extend([httpx.Response(200, json={"id": "s1"}) for _ in range(4)])
    await frame(adapter)
    assert await frame(adapter, "\n\n好，流式输出 ▉")
    assert await frame(adapter, "好，流式输出和输入中状态都正常了。", end=True)
    frames = [body for _, path, body in requests if path.endswith("/stream_messages")]
    assert [f["content_raw"] for f in frames] == ["好，流式输出", "和输入中状态都正常了。"]
    assert [f["input_state"] for f in frames] == [1, 10]
    assert not any(method == "DELETE" for method, _, _ in requests)
    assert not any(path.endswith("/messages") for _, path, _ in requests)


async def test_zero_remaining_length_does_not_end_stream(bot):
    adapter, requests, responses = bot
    responses.extend([httpx.Response(200, json={"id": "s1", "remain_msg_len": 0}) for _ in range(4)])
    await frame(adapter)
    await frame(adapter, "你好 ▉")
    assert await frame(adapter, "你好，世界 ▉")
    assert await frame(adapter, "你好，世界！", end=True)
    frames = [body for _, path, body in requests if path.endswith("/stream_messages")]
    assert [f["content_raw"] for f in frames] == ["你好", "，世界", "！"]
    assert [f["input_state"] for f in frames] == [1, 1, 10]
    assert not [r for r in requests if r[1].endswith("/messages") and not r[1].endswith("stream_messages")]


async def test_final_with_trimmed_trailing_space_finalizes_without_duplicate(bot):
    adapter, requests, responses = bot
    responses.extend([httpx.Response(200, json={"id": "s1"}) for _ in range(4)])
    await frame(adapter)
    assert await frame(adapter, "answer  ▉")
    assert await frame(adapter, "answer", end=True)
    stream_body = [body for _, path, body in requests if path.endswith("/stream_messages")]
    assert len(stream_body) == 2
    assert stream_body[-1]["input_state"] == 10
    assert not any(path.endswith("/messages") for _, path, _ in requests)
    assert not any(method == "DELETE" for method, _, _ in requests)


@pytest.mark.parametrize(
    "mode, final, send_error",
    [
        ("append", "原先的预览，继续补齐", False),
        ("replace", "修正后的最终答复", False),
        ("append", "修正后的最终答复", True),
    ],
)
async def test_consumer_reconciles_current_message_over_http(qq_http, mode, final, send_error):
    preview = "原先的预览"
    stream_path = "/v2/users/u/stream_messages"
    message_path = "/v2/users/u/messages"
    requests = []
    ordinary_delivered = []
    ordinary_delivery_flags = []
    started = asyncio.Event()

    async def handle(request):
        body = await request.json() if request.can_read_body else None
        requests.append((request.method, request.path, body))
        if request.path == stream_path:
            started.set()
            return web.json_response({"id": "stream"})
        if request.method == "DELETE":
            return web.Response(status=405)
        ordinary_delivery_flags.append(consumer.final_content_delivered)
        if send_error and len(ordinary_delivery_flags) == 1:
            return web.json_response({"code": 40034105}, status=403)
        ordinary_delivered.append(body["markdown"]["content"])
        return web.json_response({"id": "final"})

    async with qq_http(handle, mode=mode) as adapter:
        config = StreamConsumerConfig(chat_type="dm", cursor="")
        consumer = GatewayStreamConsumer(adapter, "u", config, initial_reply_to_id="inbound")
        task = asyncio.create_task(consumer.run())
        try:
            consumer.on_delta(preview)
            await asyncio.wait_for(started.wait(), 2)
            consumer.finish(final)
            await asyncio.wait_for(task, 3)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        if send_error:
            assert not consumer.final_response_sent
            assert not consumer.final_content_delivered
            assert not consumer.has_durably_delivered_text(final)
            assert not ordinary_delivered
            assert (await adapter.send("u", final, reply_to="inbound")).success
        else:
            assert consumer.final_content_delivered
            assert consumer.delivered_final_matches(final)

    assert all(method == "POST" for method, _, _ in requests)
    frames = [body for _, path, body in requests if path == stream_path]
    assert [body["input_state"] for body in frames] == [1, 10]
    assert [body["index"] for body in frames] == [0, 1]
    assert [body.get("stream_msg_id") for body in frames] == [None, "stream"]
    assert all(body["msg_id"] == "inbound" and body["msg_seq"] == 1 for body in frames)
    assert not adapter._pending_tails and not adapter._streams
    if final.startswith(preview):
        assert [body["content_raw"] for body in frames] == [preview, final[len(preview):]]
        assert len(requests) == 2
    else:
        assert [body["content_raw"] for body in frames] == [preview, preview if mode == "replace" else ""]
        ordinary = [body for method, path, body in requests if method == "POST" and path == message_path]
        assert [body["msg_seq"] for body in ordinary] == ([2, 3] if send_error else [2])
        assert [body["markdown"]["content"] for body in ordinary] == [final] * len(ordinary)
        assert ordinary_delivery_flags == [False] * len(ordinary)
        assert ordinary_delivered == [final]


@pytest.mark.parametrize(
    "stream_failure, reject_final_fallback, commentary",
    [(None, False, False), (None, False, True), ("summary", False, False),
     ("final", False, False), ("final", True, False)],
)
@pytest.mark.skipif(
    not getattr(GatewayStreamConsumer, "SUPPORTS_NATIVE_STREAM_PER_SEGMENT", False),
    reason="requires the Hermes native message boundary support",
)
async def test_assistant_messages_are_independent_over_http(qq_http, stream_failure, reject_final_fallback, commentary):
    from gateway.run_turn import GatewayTurnMixin

    summary = "正在核对版本和配置。"
    final = summary if reject_final_fallback else "现有配置支持连接。"
    delivered = []
    streams = {}
    requests = []
    summary_sent = asyncio.Event()
    denied = False
    final_requests = 0

    async def handle(request):
        nonlocal denied, final_requests
        body = await request.json() if request.can_read_body else {}
        endpoint = request.match_info["endpoint"]
        requests.append((request.method, endpoint, body))
        if request.method != "POST":
            return web.Response(status=405)
        if endpoint == "stream_messages":
            stream_id = body.get("stream_msg_id") or f"stream-{body['msg_seq']}"
            text = body["content_raw"]
            if body["index"] == 0 and not denied:
                fail_summary = stream_failure == "summary" and not summary_sent.is_set()
                fail_final = stream_failure == "final" and summary_sent.is_set()
                if fail_summary or fail_final:
                    denied = True
                    return web.json_response({"code": 40007}, status=400)
            streams[stream_id] = streams.get(stream_id, "") + text
            if body["input_state"] == 10:
                delivered.append((streams[stream_id], stream_id))
                if not summary_sent.is_set():
                    summary_sent.set()
            return web.json_response({"id": stream_id})
        assert endpoint == "messages"
        if summary_sent.is_set():
            final_requests += 1
            if reject_final_fallback and final_requests <= 2:
                return web.json_response({"code": 40034105}, status=403)
        ordinary_id = f"ordinary-{body.get('msg_seq', 'proactive')}"
        delivered.append((body["markdown"]["content"], ordinary_id))
        summary_sent.set()
        return web.json_response({"id": ordinary_id})

    async with qq_http(handle) as adapter:
        consumer = GatewayStreamConsumer(adapter, "u", StreamConsumerConfig(chat_type="dm", cursor=""),
                                         initial_reply_to_id="inbound")
        task = asyncio.create_task(consumer.run())
        try:
            if commentary:
                consumer.on_commentary(summary)
            else:
                consumer.on_delta(summary)
                consumer.on_segment_break()  # The completed interim callback may precede the tool boundary.
                consumer.on_delta(None)
            await asyncio.wait_for(summary_sent.wait(), 2)
            assert [text for text, _ in delivered] == [summary]
            assert not consumer.final_content_delivered
            consumer.on_tool_progress("🔍 核对配置")
            if not commentary:
                consumer.on_delta(final[:4])
            consumer.finish(final)
            await asyncio.wait_for(task, 3)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        confirmed = GatewayTurnMixin._run_agent_stream_confirmed_final_delivery(consumer, final)
        if reject_final_fallback:
            assert not confirmed and not consumer.final_content_delivered
            assert [text for text, _ in delivered] == [summary]
            assert (await adapter.send("u", final, reply_to="inbound")).success
        else:
            assert confirmed and consumer.final_content_delivered

    assert [text for text, _ in delivered] == [summary, final]
    assert delivered[0][1] != delivered[1][1]
    assert delivered[0][1].startswith("ordinary-" if stream_failure == "summary" else "stream-")
    assert delivered[1][1].startswith("ordinary-" if stream_failure == "final" else "stream-")
    assert all(method == "POST" for method, _, _ in requests)
    starts = [body for _, endpoint, body in requests if endpoint == "stream_messages" and body["index"] == 0]
    assert [body["msg_seq"] for body in starts] == ([1, 3] if stream_failure == "summary" else [1, 2])
    assert not adapter._streams and not adapter._pending_tails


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


async def test_rejected_final_with_only_trailing_whitespace_sends_no_ordinary_message(bot):
    adapter, requests, responses = bot
    await frame(adapter)
    await frame(adapter, "Hello world\n")
    responses.append(httpx.Response(400, json={"code": 40007}))

    assert await frame(adapter, "Hello world\n", end=True)
    assert [body["content_raw"] for _, path, body in requests if path.endswith("/stream_messages")] == [
        "Hello world", "\n", "",
    ]
    assert all(path.endswith("/stream_messages") for _, path, _ in requests)
    assert not adapter._pending_tails


@pytest.mark.parametrize("retry_content", ["confirmed missing", "  confirmed missing\n"])
async def test_final_retry_uses_only_pending_tail_with_or_without_outer_whitespace(bot, retry_content):
    adapter, requests, responses = bot
    original = "  confirmed missing\n"
    await frame(adapter)
    await frame(adapter, "  confirmed")
    responses.extend([httpx.Response(400, json={"code": 40007}),
                      httpx.Response(200, json={"id": "stream"}),
                      httpx.Response(403, json={"code": 40034105})])
    assert not await frame(adapter, original, end=True)
    assert adapter._pending_tails["u", "inbound"] == ("confirmed missing", [" missing\n"])

    result = await adapter.send("u", retry_content, reply_to="inbound")
    assert result.success
    ordinary = [body["markdown"]["content"] for _, path, body in requests if path.endswith("/messages")]
    assert ordinary == [" missing\n", " missing\n"]
    assert not adapter._pending_tails


async def test_retry_preserves_index_and_reply_sequence(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(429, json={"code": 50002}, headers={"Retry-After": "0.01"}))
    await frame(adapter)
    await frame(adapter, "hello")
    assert await frame(adapter, "hello!", end=True)
    assert requests[0] == requests[1]
    assert requests[2][2]["index"] == 1


async def test_connect_error_is_retryable_after_qq_request_exhausts_retries(bot):
    adapter, requests, responses = bot
    responses.extend(httpx.ConnectError("connection refused") for _ in range(3))

    result = await adapter.send("u", "answer", reply_to="inbound")

    assert not result.success and result.retryable
    assert requests == [requests[0]] * 3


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


@pytest.mark.parametrize("invalid", [None, -1, 1.5, "0", False])
async def test_invalid_stream_remaining_length_preserves_last_valid_budget(bot, invalid):
    adapter, requests, responses = bot
    responses.extend([httpx.Response(200, json={"id": "stream", "remain_msg_len": 3}),
                      httpx.Response(200, json={"id": "stream", "remain_msg_len": invalid})])
    await frame(adapter)
    await frame(adapter, "abc")
    await frame(adapter, "abcd")
    assert await frame(adapter, "abcdefgh", end=True)
    assert [body["content_raw"] for _, _, body in requests[:-1]] == ["abc", "d", "ef"]
    assert requests[-1][2]["markdown"]["content"] == "gh"


async def test_cleanup_closes_other_streams_and_client_even_if_one_close_is_cancelled(bot):
    adapter, requests, responses = bot
    second = {"chat_id": "v", "turn_id": "other"}
    await frame(adapter)
    await frame(adapter, "one")
    await frame(adapter, **second)
    await frame(adapter, "two", **second)
    cancelled = asyncio.get_running_loop().create_future()
    cancelled.cancel()
    responses.append(cancelled)
    adapter._ws = None
    client = adapter._http_client

    await adapter._cleanup()

    assert client.is_closed and adapter._http_client is None and not adapter._streams
    assert {path for _, path, body in requests if body["input_state"] == 10} == {
        "/v2/users/u/stream_messages", "/v2/users/v/stream_messages",
    }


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


async def test_followup_retires_previous_typing_task_and_stream_suppresses_whole_chat(bot):
    adapter, requests, _ = bot
    source = adapter.build_source(chat_id="u", chat_type="dm", user_id="u")
    previous = MessageEvent(text="first", source=source, message_id="first")
    followup = MessageEvent(text="second", source=source, message_id="second")
    other = MessageEvent(text="other", source=adapter.build_source(chat_id="v", chat_type="dm", user_id="v"),
                         message_id="other")
    try:
        await adapter.on_processing_start(previous)
        await adapter.on_processing_start(other)
        previous_task = adapter._typing_tasks["u", "first"]
        other_task = adapter._typing_tasks["v", "other"]
        await adapter.on_processing_start(followup)
        await asyncio.wait_for(asyncio.shield(previous_task), 1)
        assert ("u", "first") not in adapter._typing_tasks and ("u", "first") not in adapter._typing_due
        assert not other_task.done()
        assert [path for _, path, body in requests if body.get("msg_type") == 6] == [
            "/v2/users/u/messages", "/v2/users/v/messages", "/v2/users/u/messages",
        ]

        await frame(adapter, reply_to="second")
        await frame(adapter, "answer", reply_to="second")
        await adapter.stop_typing("u", {"reply_to_message_id": "second"})
        await adapter.send_typing("u", {"reply_to_message_id": "first"})
        await adapter.send_typing("u", {"reply_to_message_id": "second"})
        await adapter.on_processing_complete(previous, ProcessingOutcome.SUCCESS)
        assert not adapter._typing_tasks["u", "second"].done()
        typing = [body for _, _, body in requests if body.get("msg_type") == 6]
        assert len(typing) >= 4 and all("msg_id" not in body for body in typing)
    finally:
        for event in (previous, followup, other):
            await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)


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


async def test_approval_before_any_text_closes_local_stream_without_using_reply_quota(bot):
    adapter, requests, _ = bot
    await adapter.send_typing("u")
    consumer = GatewayStreamConsumer(adapter, "u", StreamConsumerConfig(chat_type="dm", cursor=""),
                                     initial_reply_to_id="inbound")
    task = asyncio.create_task(consumer.run())
    try:
        await asyncio.sleep(0)
        boundary, _ = consumer.close_for_approval_prompt()
        assert await asyncio.wait_for(boundary, 2)
        assert not adapter._streams and not adapter._typing_due
        await adapter.send_typing("u")
        assert [body["msg_type"] for _, _, body in requests] == [6]
        assert ("u", "inbound") not in adapter._limits.replies

        adapter.resume_typing_for_chat("u")
        await adapter.send_typing("u")
        typing = [body for _, _, body in requests if body.get("msg_type") == 6]
        assert len(typing) == 2 and all("msg_seq" not in body for body in typing)
    finally:
        consumer.finish()
        await task


async def test_approval_seals_existing_stream_with_the_answer_text(bot):
    adapter, requests, _ = bot
    consumer = GatewayStreamConsumer(adapter, "u", StreamConsumerConfig(chat_type="dm", cursor=""),
                                     initial_reply_to_id="inbound")
    task = asyncio.create_task(consumer.run())
    try:
        consumer.on_delta("Before approval")
        await asyncio.sleep(0.1)
        boundary, _ = consumer.close_for_approval_prompt()
        assert await asyncio.wait_for(boundary, 2)
        assert [body["input_state"] for _, _, body in requests] == [1, 10]
        assert "".join(body["content_raw"] for _, _, body in requests) == "Before approval"
    finally:
        consumer.finish()
        await task


async def test_exact_checkmark_closes_empty_stream_without_posting(bot):
    adapter, requests, _ = bot
    await frame(adapter)
    assert await frame(adapter, "✅", end=True)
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


@pytest.mark.parametrize("settings", [None, {"native_streaming": False}])
def test_plugin_settings_and_platform_override(monkeypatch, settings):
    import importlib

    register = importlib.import_module("qqbot_plugin.register")
    monkeypatch.setattr(register, "core_ships_qqbot", lambda: False)
    kwargs = {}
    ctx = SimpleNamespace(manifest=SimpleNamespace(config_schema=settings), get_config=(settings or {}).get,
                          register_platform=kwargs.update)
    register.register(ctx)
    factory = kwargs["adapter_factory"]
    assert factory(PlatformConfig()).supports_native_streaming(chat_type="dm") == (settings is None)
    enabled = factory(PlatformConfig(extra={"native_streaming": True}))
    assert enabled.supports_native_streaming(chat_type="dm")


def test_manifest_offers_both_supported_stream_modes():
    manifest = yaml.safe_load(Path(__file__).resolve().parents[1].joinpath("plugin.yaml").read_text(encoding="utf-8"))
    mode = manifest["config_schema"]["input_mode"]
    assert mode["choices"] == ["append", "replace"]
    assert mode["label"] and mode["default"] in mode["choices"]
    for choice in mode["choices"]:
        assert QQAdapter(PlatformConfig(extra={"input_mode": choice}))._stream_mode == choice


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
    assert all(req[2].get("msg_seq") is None and "msg_id" not in req[2] for req in requests)
    responses.append(httpx.Response(200, json={"file_info": "image"}))
    result = await adapter.send_image("u", "https://example.org/image.png", reply_to="inbound")
    assert result.success and requests[-1][2]["msg_seq"] == 1
    assert (await adapter.send("u", "tail", reply_to="inbound")).success
    assert requests[-1][2]["msg_seq"] == 2


async def test_typing_failure_does_not_hold_up_content(bot):
    adapter, requests, responses = bot
    responses.append(httpx.Response(400, json={"err_code": 50059}))
    await adapter.send_typing("u")
    await adapter.send_typing("u")
    assert (await adapter.send("u", "answer", reply_to="inbound")).success
    assert [r[2]["msg_type"] for r in requests] == [6, 2]


async def test_short_typing_interval_records_timeout_before_gateway_cancels_tick(bot):
    adapter, requests, responses = bot
    adapter._refresh_interval = 1
    first = asyncio.get_running_loop().create_future()
    second = asyncio.get_running_loop().create_future()
    responses.extend([first, second])
    async with asyncio.timeout(4):
        task = asyncio.create_task(adapter._keep_typing("u"))
        try:
            while adapter._typing_due.get(("u", "inbound"), (0, 0))[1] < 2:
                await asyncio.sleep(0.02)
            due, _ = adapter._typing_due["u", "inbound"]
            assert due - time.monotonic() > 1
            assert first.cancelled() and second.cancelled()
            assert [body["msg_type"] for _, _, body in requests] == [6, 6]
        finally:
            task.cancel()
            await task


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


def test_expiring_unknown_anchor_prevents_new_passive_window():
    limits = MessageLimits([])
    limits.expire("u", "unknown")
    limits.received("u", "unknown", time.time())

    assert limits.expired("u", "unknown")
    assert limits.reserve("c2c", "u", "unknown") == {}
    assert limits.reserve("c2c", "v", "unknown")["msg_seq"] == 1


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
