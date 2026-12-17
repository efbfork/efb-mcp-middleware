"""Pictures of logged messages, fetched from Telegram through ETM's bots and shrunk for an agent to look at."""

from __future__ import annotations

import io
import logging
import subprocess
import tempfile
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

from efb_telegram_master.db import database
from efb_telegram_master.db_runtime import connection_scope
from ehforwarderbot import coordinator
from mcp.server.mcpserver.utilities.types import Image as ImageResult
from PIL import Image, UnidentifiedImageError

from .read import Reader, parse_message_id

log = logging.getLogger(__name__)

# Telegram kinds shown as a picture; an animation or a video sticker by its first frame. Anything else (files,
# videos, voice, animated .tgs stickers) is described, not fetched.
PICTURES = {"Photo", "Sticker", "Animation", "VideoSticker"}


class Media:
    def __init__(self, reader: Reader, bot_manager=None):
        self.reader = reader
        self._bot_manager = bot_manager

    @property
    def bot_manager(self):
        return self._bot_manager or coordinator.master.bot_manager

    def get(self, message: str, max_side: int = 1024) -> list:
        """The message's picture shrunk to fit ``max_side`` and a description, or only the description."""
        row_id, n = parse_message_id(message)
        with connection_scope(database):
            row = self.reader._row(row_id)
            if row is None:
                raise ValueError(f"No message {message}")
            owner = row.file_bot_id
        # In a merged message only the first part can be a photo; the parts after it are text.
        has_file = bool(row.file_id) and n in (None, 1)
        about = {"id": message, "type": row.media_type if has_file else "Text", "mime": row.mime if has_file else None}
        if not has_file or row.media_type not in PICTURES:
            return [about]
        try:
            data = _fetch(self.bot_manager, row.file_id, owner)
            picture = _still(data, max_side)
        except Exception as error:  # noqa: BLE001 - an expired file id or a failed download; the text may hold the URL
            log.warning("MCP bridge: picture of %s not available (%s)", message, type(error).__name__)
            return [{**about, "error": "the file can no longer be fetched from Telegram"}]
        return [ImageResult(data=picture, format="jpeg"), about]


def _fetch(bot_manager, file_id: str, owner: str | None) -> bytes:
    """The file as Telegram serves it. Its URL holds a bot token: it is never logged or returned."""
    path = bot_manager.get_file(file_id, sender_bot_id=owner).file_path
    if not urlsplit(path).scheme:  # a local Bot API server gives a path
        return Path(path).read_bytes()
    # urllib, not httpx: httpx logs each request's URL at INFO.
    try:
        with urllib.request.urlopen(path, timeout=60) as response:
            return response.read()
    except OSError:  # URLError, HTTPError and timeouts
        raise OSError("download failed") from None  # drop the error, whose text may name the URL


def _still(data: bytes, max_side: int) -> bytes:
    """A JPEG of the first frame, shrunk to fit max_side x max_side, transparency on white. A video (Telegram sends
    GIFs as MP4 and video stickers as WebM) goes through ffmpeg."""
    try:
        image = Image.open(io.BytesIO(data))
    except UnidentifiedImageError:
        image = Image.open(io.BytesIO(_first_frame(data)))
    with image:
        image.seek(0)
        image.thumbnail((max_side, max_side))
        rgba = image.convert("RGBA")
    flat = Image.new("RGB", rgba.size, "white")
    flat.paste(rgba, mask=rgba.getchannel("A"))
    out = io.BytesIO()
    flat.save(out, "JPEG", quality=85)
    return out.getvalue()


def _first_frame(video: bytes) -> bytes:
    with tempfile.NamedTemporaryFile() as file:  # a file, not a pipe: an MP4 may keep its index at the end
        file.write(video)
        file.flush()
        grab = ["ffmpeg", "-v", "error", "-i", file.name, "-frames:v", "1", "-c:v", "png", "-f", "image2pipe", "-"]
        return subprocess.run(grab, capture_output=True, check=True, timeout=60).stdout
