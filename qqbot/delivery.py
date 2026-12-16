"""QQ v2 reply identifiers and rate limits, shared by one gateway adapter's sends."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass


class QQAPIError(RuntimeError):
    """Keep QQ's business error available even when the HTTP status is 200."""

    def __init__(self, status: int, code: int, message: str, retry_after: float = 0):
        super().__init__(f"QQ Bot API error [{status}] (QQ code {code}): {message}")
        self.code = code
        self.expired = code in {304027, 304103, 40034005, 40034128}
        self.limited = status == 429 or code in {50002, 610013, 620006, 40034100}
        self.retry_after = retry_after or (60 if code == 40034100 else 0)
        self.transient = self.limited or status >= 500 or code in {50001, 50055002}


@dataclass
class Reply:
    expires: float
    used: int = 0


class MessageLimits:
    """Reserve before awaiting HTTP. All callers run on the gateway event loop."""

    def __init__(self, admin_groups: list[str]):
        self.admin_groups = set(admin_groups)
        self.replies: dict[tuple[str, str], Reply] = {}
        self.windows: dict[tuple, deque] = {}
        self.cooldown: dict[str, float] = {}
        self.next_cleanup = 0.0

    def received(self, chat: str, msg_id: str, timestamp: float) -> None:
        self.replies.setdefault((chat, msg_id), Reply(min(timestamp, time.time()) + 3600))

    def expire(self, chat: str, msg_id: str) -> None:
        self.replies.setdefault((chat, msg_id), Reply(0)).expires = time.time()

    def expired(self, chat: str, msg_id: str) -> bool:
        reply = self.replies.get((chat, msg_id))
        return reply is None or reply.expires <= time.time()

    def reserve(self, kind: str, chat: str, msg_id: str | None, *, typing=False) -> dict:
        """One sequence per logical reply, including an entire stream. Reserve the
        last passive slot for content when QQ counts input notices as replies."""
        if not msg_id:
            return {}
        now = time.time()
        reply = self.replies.setdefault((chat, msg_id), Reply(now + 3600))
        limit = 4 if kind == "c2c" else (50 if chat in self.admin_groups else 5)
        if now >= reply.expires or reply.used >= limit - int(typing):
            return {}
        reply.used += 1
        return {"msg_id": msg_id, "msg_seq": reply.used}

    def _cleanup(self, now: float) -> None:
        # Retain expired anchors through QQ's replay window so a late final
        # cannot accidentally start a second passive window.
        if now >= self.next_cleanup:
            cutoff = time.time() - 86400
            self.replies = {k: r for k, r in self.replies.items() if r.expires >= cutoff}
            self.windows = {k: q for k, q in self.windows.items() if q and q[-1] > now - k[-1]}
            self.next_cleanup = now + 3600

    async def acquire(self, endpoint: str, kind: str, chat: str, *, proactive: bool, typing: bool) -> None:
        """Apply per-endpoint and proactive bot/recipient limits together. Use the
        unverified bot allowance. Leave capacity for answers ahead of refreshes."""
        rules = [((endpoint, 1), 50 if endpoint == "stream_messages" else 100)]
        if proactive:
            rules.extend([((kind, 60), 30), ((kind, chat, 60), 20), ((kind, chat, 86400), 1000)])
            if kind == "c2c":
                rules.append(((kind, 1), 5))
        while True:
            now = time.monotonic()
            self._cleanup(now)
            wait = self.cooldown.get(endpoint, 0) - now
            for key, limit in rules:
                queue = self.windows.setdefault(key, deque())
                while queue and queue[0] <= now - key[-1]:
                    queue.popleft()
                if len(queue) >= limit - int(typing):
                    wait = max(wait, queue[0] + key[-1] - now)
            if wait <= 0:
                for key, _ in rules:
                    self.windows[key].append(now)
                return
            # Long waits belong to the gateway's delivery retry, outside the
            # consumer's five-second finalization deadline.
            if typing or wait > 1:
                raise QQAPIError(429, 50002, "rate limited", wait)
            await asyncio.sleep(wait)
