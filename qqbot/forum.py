"""Decode documented forum notifications without fetching their media."""

from __future__ import annotations

import json
from dataclasses import dataclass

_RICH_ELEMENT_KEYS = {
    "text", "text_info", "url", "url_info", "at_info", "emoji_info", "channel_info",
    "image", "video", "image_info", "video_info",
}


def _mapping(value) -> dict:
    return value if isinstance(value, dict) else {}


def _text(value) -> str:
    return value if isinstance(value, str) else ""


def _elements(value) -> list:
    return value if isinstance(value, list) else []


def _render(elements: list, media: list[str]) -> str:
    text = []
    for raw in elements:
        element = _mapping(raw)
        plain = _mapping(element.get("text") or element.get("text_info"))
        link = _mapping(element.get("url") or element.get("url_info"))
        at = _mapping(element.get("at_info"))
        mention = next((_mapping(at[key]) for key in ("user_info", "role_info", "guild_info") if key in at), {})
        emoji = _mapping(element.get("emoji_info"))
        channel = _mapping(element.get("channel_info"))
        if plain:
            text.append(_text(plain.get("text")))
        elif link:
            text.append(_text(link.get("desc") or link.get("display_text") or link.get("url")))
        elif mention:
            name = _text(mention.get("nick") or mention.get("name") or mention.get("guild_name"))
            name = name or _text(mention.get("id") or mention.get("role_id") or mention.get("guild_id"))
            if name:
                text.append(f"@{name}")
        elif emoji:
            text.append(_text(emoji.get("name")))
        elif channel:
            name = _text(channel.get("channel_name"))
            if name:
                text.append(f"#{name}")
        for key in ("image", "video", "image_info", "video_info"):
            item = _mapping(element.get(key))
            if url := _text(item.get("third_url") or item.get("url")):
                media.append(url)
    return "".join(text)


def render_content(content, media: list[str]) -> str:
    original = content if isinstance(content, str) else ""
    if isinstance(content, str):
        if not content.lstrip().startswith(("{", "[")):
            return content
        try:
            content = json.loads(content)
        except json.JSONDecodeError:
            return content
    if isinstance(content, list):
        return _render(content, media) if any(
            isinstance(elem, dict) and elem.keys() & _RICH_ELEMENT_KEYS for elem in content
        ) else original
    data = _mapping(content)
    paragraphs = data.get("paragraphs")
    if not isinstance(paragraphs, list):
        return original
    return "\n".join(_render(_elements(_mapping(p).get("elems")), media) for p in paragraphs)


@dataclass(frozen=True)
class ForumActivity:
    guild_id: str
    channel_id: str
    user_id: str
    thread_id: str
    post_id: str
    item_id: str
    text: str
    attachments: tuple[str, ...]

    @classmethod
    def from_payload(cls, payload: dict, kind: str) -> ForumActivity:
        # Documented open notifications may only identify the guild, channel,
        # and author. Keep unknown thread IDs empty instead of inventing a route.
        info = _mapping(payload.get(f"{kind}_info"))
        media = [url for item in _elements(payload.get("attachments")) + _elements(info.get("attachments"))
                 if (url := _text(_mapping(item).get("url")))]
        title = render_content(info.get("title"), media)
        content = render_content(info.get("content"), media)
        return cls(
            _text(payload.get("guild_id")), _text(payload.get("channel_id")), _text(payload.get("author_id")),
            _text(info.get("thread_id")), _text(info.get("post_id")), _text(info.get(f"{kind}_id")),
            "\n\n".join(part for part in (title, content) if part), tuple(dict.fromkeys(media)),
        )
