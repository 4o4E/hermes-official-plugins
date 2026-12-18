"""Translate Hermes cumulative frames into a QQ C2C stream."""

from __future__ import annotations

import asyncio
import logging
import unicodedata
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .adapter import QQAdapter

logger = logging.getLogger(__name__)

# Hermes' StreamConsumer appends its visible cursor to native interim frames
# (gateway.config.DEFAULT_STREAMING_CURSOR). QQ renders its own streaming state
# and the cursor is not part of the answer: leaving it in accepted makes every
# following frame fail the prefix check and forces a duplicate final send.
_STREAM_CURSOR = " ▉"


def strip_stream_cursor(text: str) -> str:
    return text[:-len(_STREAM_CURSOR)] if text.endswith(_STREAM_CURSOR) else text


@dataclass
class QQStream:
    chat: str
    reply_to: str | None
    route: dict | None = None
    stream_id: str | None = None
    index: int = 0
    accepted: str = ""
    remaining: int | None = None
    buffered: bool = False

    @property
    def generating(self) -> bool:
        return self.route is not None and not self.buffered

    async def _post(self, adapter: QQAdapter, text: str, *, end: bool) -> None:
        # QQ's id and sequence identify the logical message. Only index changes
        # between fragments. A replace must preserve all acknowledged text.
        mode = adapter._stream_mode
        body = {
            **self.route, "input_mode": mode, "input_state": 10 if end else 1,
            "index": self.index, "content_type": "markdown" if adapter._markdown_support else "text",
            "content_raw": text if mode == "replace" else text[len(self.accepted):],
        }
        if self.stream_id:
            body["stream_msg_id"] = self.stream_id
        # Leave time inside Hermes' five-second join for a close and a
        # normal send. This includes rate-limit waits and HTTP retries.
        async with asyncio.timeout(1.5):
            data = await adapter._message_request("c2c", self.chat, body, stream=True)
        if not data.get("id"):
            raise RuntimeError("Missing QQ stream id")
        self.stream_id = data["id"]
        self.index += 1
        if self.remaining is not None:
            self.remaining -= len(text) - len(self.accepted)
        self.accepted = text
        remaining = data.get("remain_msg_len")
        # QQ currently answers 0 for a live C2C stream even when it just took
        # text; treating that as "no room" truncates the first frame, ends the
        # stream and sends the rest as a separate ordinary message. Only a
        # positive value is a real room budget; malformed values keep the
        # previous budget.
        if type(remaining) is int and remaining >= 0:
            self.remaining = remaining if remaining > 0 else None

    async def close(self, adapter: QQAdapter) -> None:
        """Seal only acknowledged content on cancellation or a rejected update."""
        if self.stream_id and not self.buffered:
            try:
                await self._post(adapter, self.accepted, end=True)
            except (RuntimeError, ValueError, TimeoutError) as exc:
                logger.warning("QQ stream close failed: %s", exc)
        self.buffered = True

    async def push(self, adapter: QQAdapter, original: str, finalize: bool) -> bool:
        # Hermes can temporarily close a code fence or append a tool overlay.
        # QQ cannot remove either after publication. Hold the changing tail.
        text = adapter.format_message(strip_stream_cursor(original)).lstrip()
        if not finalize and text:
            text = text.partition("\n\n---\n")[0].rstrip("`\n")
            # A progress-only frame has no separator. Hermes prefixes these
            # lines with a tool icon. Defer symbol-led answers until final too.
            if text and unicodedata.category(text[0]) == "So":
                return True
        if not text.startswith(self.accepted):
            if not finalize:
                return True
            # Hermes can finalize with trailing whitespace removed while an
            # interim frame already published it (the cursor suffix hides it).
            # Closing the stream on the published text avoids a duplicate send.
            if self.accepted.startswith(text) and not self.accepted[len(text):].strip():
                text = self.accepted
            else:
                first_diff = next((i for i, (a, b) in enumerate(zip(self.accepted, text)) if a != b),
                                  min(len(self.accepted), len(text)))
                logger.warning(
                    "QQ stream final does not extend accepted prefix (accepted=%d text=%d diff_at=%d "
                    "accepted=%r text=%r)",
                    len(self.accepted), len(text), first_diff,
                    self.accepted[max(0, first_diff - 20):first_diff + 20],
                    text[max(0, first_diff - 20):first_diff + 20],
                )
                # QQ cannot rewrite an accepted prefix, even in replace mode.
                # Seal the preview and bound recall so Hermes can clear its
                # optimistic native-final acknowledgement before the join ends.
                await self.close(adapter)
                if self.stream_id:
                    try:
                        async with asyncio.timeout(1.5):
                            if await adapter.delete_message(self.chat, self.stream_id):
                                self.accepted = ""
                    except TimeoutError:
                        logger.warning("QQ stream preview recall timed out")
                # The old text may still be visible. Only ordinary delivery can
                # confirm this final, and it must start with the full answer.
                chunks = adapter.truncate_message(text, adapter.MAX_MESSAGE_LENGTH)
                adapter._remember_pending_tail(self.chat, self.reply_to, original, chunks)
                return False

        # A stream keeps its original route. After the passive hour only the
        # final unconfirmed suffix can go out as a new proactive message.
        if self.generating and self.route and adapter._limits.expired(self.chat, self.route["msg_id"]):
            await self.close(adapter)
        if not self.buffered and (text != self.accepted or finalize and self.stream_id):
            if self.route is None:
                self.route = adapter._limits.reserve("c2c", self.chat, self.reply_to)
            limit = adapter.MAX_MESSAGE_LENGTH
            if self.remaining is not None:
                limit = min(limit, len(self.accepted) + self.remaining)
            head = text[:limit]
            end = finalize or len(text) >= limit
            try:
                if not self.stream_id:
                    await self._post(adapter, head, end=False)
                if end or head != self.accepted:
                    await self._post(adapter, head, end=end)
                self.buffered = end
            except (RuntimeError, ValueError, TimeoutError) as exc:
                logger.warning("QQ stream update failed, buffering until final: %s", exc)
                await self.close(adapter)

        # A False interim result makes Hermes send a permanent partial preview
        # via its edit transport. Keep ownership until the authoritative final.
        tail = text[len(self.accepted):]
        if not finalize or not tail.strip():
            return True
        chunks = adapter.truncate_message(tail, adapter.MAX_MESSAGE_LENGTH)
        result = await adapter._send_tail(self.chat, self.reply_to, original, chunks)
        return result.success
