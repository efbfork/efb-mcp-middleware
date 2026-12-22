"""Files of logged messages, fetched from Telegram through ETM's bots: pictures shrunk for an agent to look at, also from
the backup server if they never reached Telegram, and any file as it is, to download."""

from __future__ import annotations

import contextlib
import io
import logging
import os
import pickle
import subprocess
import tempfile
import urllib.request
from collections.abc import Callable
from typing import BinaryIO
from urllib.parse import urlsplit

from efb_telegram_master.db import MsgLog, database
from efb_telegram_master.db_runtime import connection_scope
from efb_telegram_master.outbound import RequiredSenderUnavailableError
from ehforwarderbot import coordinator
from mcp.server.mcpserver.utilities.types import Image as ImageResult
from PIL import Image, ImageOps, UnidentifiedImageError
from telegram.error import BadRequest, InvalidToken

from .read import Reader, parse_message_id

log = logging.getLogger(__name__)

# Telegram kinds shown as a picture; an animation or a video sticker by its first frame. A picture can also be a
# Document. Anything else (other files, videos, voice, animated .tgs stickers) is described, not shown.
PICTURES = {"Photo", "Sticker", "Animation", "VideoSticker"}
# What Pillow may take a file for. A document can hold anything, and for some formats (EPS) Pillow runs other programs.
FORMATS = ("JPEG", "PNG", "GIF", "WEBP", "BMP", "TIFF")


class Unavailable(Exception):
    """A file Telegram does not give, with the reason, which names no URL or path, and the HTTP status for it."""

    def __init__(self, reason: str, status: int):
        super().__init__(reason)
        self.status = status


class Media:
    """``url`` is where agents reach the bridge."""

    def __init__(self, reader: Reader, bot_manager=None, url: str = "http://127.0.0.1:8766"):
        self.reader = reader
        self._bot_manager = bot_manager
        self.url = url

    @property
    def bot_manager(self):
        return self._bot_manager or coordinator.master.bot_manager

    def get(self, message: str, max_side: int = 1024, key: Callable[[str], str] | None = None) -> list:
        """The message's picture shrunk to fit ``max_side`` and a description, or only the description, which has the
        size and download URL of a file; the same again for each picture that never reached Telegram. ``key`` makes the
        key with which the URL's path needs no header."""
        row_id, n = parse_message_id(message)
        with connection_scope(database):
            row = self.reader.row(row_id)
            if row is None:
                raise ValueError(f"No message {message}")
        # In a merged message only the first part can be a photo; the parts after it are text.
        has_file = bool(row.file_id) and n in (None, 1)
        about = {"id": message, "type": row.media_type if has_file else "Text", "mime": row.mime if has_file else None}
        stored = _stored(row, message, n, max_side)
        if stored and not has_file:
            return stored
        if not has_file:
            return [about, *stored]
        try:
            file = self._file(row)
            path = f"/media/{row.master_msg_id}"
            about |= {"size": file.file_size, "url": self.url + path + (f"?key={key(path)}" if key else "")}
            if not _is_picture(row):
                return [about, *stored]
            with _open(file.file_path) as source:
                picture = _still(source.read(), max_side)
        except Unavailable as error:
            return [{**about, "error": str(error)}, *stored]
        except Exception as error:  # noqa: BLE001 - a broken download or a format nothing here reads
            log.warning("MCP bridge: picture of %s not shown (%s)", message, type(error).__name__)
            return [{**about, "error": "the picture cannot be shown; download the file from its url"}, *stored]
        return [ImageResult(data=picture, format="jpeg"), about, *stored]

    def open(self, message: str) -> tuple[BinaryIO, str | None]:
        """The original file of a message, to read and close, and its size in bytes if known. ``message`` is the plain
        id only, without #n. The database connection is given back before Telegram is asked."""
        if parse_message_id(message)[0] != message:
            raise ValueError(f"Not a message id: {message!r}")
        with connection_scope(database):
            row = self.reader.row(message)
        if row is None:
            raise ValueError(f"No message {message}")
        if not row.file_id:
            raise ValueError(f"Message {message} has no file in Telegram")
        source = _open(self._file(row).file_path)
        if isinstance(source, io.BufferedReader):
            return source, str(os.fstat(source.fileno()).st_size)
        return source, source.headers["Content-Length"]

    def _file(self, row: MsgLog):
        """Telegram's answer about the row's file, asked by the bot that holds it. Its ``file_path`` contains a bot
        token: it is never logged or returned."""
        try:
            return self.bot_manager.get_file(row.file_id, sender_bot_id=row.file_bot_id)
        except Exception as error:  # noqa: BLE001 - its text may hold the URL, so only the known reasons are passed on
            log.warning("MCP bridge: file of %s not available (%s)", row.master_msg_id, type(error).__name__)
            if isinstance(error, (RequiredSenderUnavailableError, InvalidToken)):
                raise Unavailable("the Telegram bot that holds the file is gone", 410) from None
            if isinstance(error, BadRequest):
                reason = f"Telegram does not give out the file, it may have expired: {error.message}"
                raise Unavailable(reason, 410) from None
            # A local Bot API server answers when it has the whole file, for a large one after ETM's time-out.
            reason = "Telegram has not given the file yet, which can happen with a large one; try again later"
            raise Unavailable(reason, 503) from None


def _is_picture(row: MsgLog) -> bool:
    # ETM's own kind too: many pictures sent as documents have no MIME type in the log.
    kind = row.msg_type in ("Image", "Animation") or (row.mime or "").startswith("image/")
    return row.media_type in PICTURES or row.media_type == "Document" and kind


def _stored(row, message: str, n: int | None, max_side: int) -> list:
    """The pictures of the message, or of its part #n, that never reached Telegram, each with its description. The
    row's pickle has them as ``images``: {(chat, slave message id): {"md5", "url" if the backup server has a copy}}."""
    misc = pickle.loads(bytes(row.pickle)) if row.pickle else {}
    aggregate = misc.get("aggregate")
    keys = {1: (row.slave_origin_uid, row.slave_message_id)}
    if aggregate:
        children = enumerate(aggregate["children"], 1)
        keys = {i: (c["origin_uid"], c["source_id"]) for i, c in children if c["status"] == "active"}
    result = []
    for i, key in keys.items():
        image = misc.get("images", {}).get(key)
        if image is None or n not in (None, i):
            continue
        part = f"{row.master_msg_id}#{i}" if aggregate else message
        about = {"id": part, "type": "Photo", "mime": None, "md5": image["md5"]}
        if "url" not in image:
            about["error"] = "not stored: the picture never reached Telegram and the backup server has no copy"
        else:
            try:
                with _open(image["url"]) as source:
                    result.append(ImageResult(data=_still(source.read(), max_side), format="jpeg"))
            except Exception as error:  # noqa: BLE001 - a failed download or a broken file; the others still count
                log.warning("MCP bridge: stored picture of %s not available (%s)", part, type(error).__name__)
                about["error"] = "the picture cannot be fetched from the backup server"
        result.append(about)
    return result


def _open(path: str) -> BinaryIO:
    """The file at a URL, or at a path, which is what a local Bot API server gives."""
    try:
        if not urlsplit(path).scheme:
            return open(path, "rb")
        # urllib, not httpx: httpx logs each request's URL at INFO.
        return urllib.request.urlopen(path, timeout=60)
    except Exception as error:  # noqa: BLE001 - its text may name the URL or path, so it goes no further
        log.warning("MCP bridge: a file could not be opened (%s)", type(error).__name__)
        raise Unavailable("the file cannot be downloaded from Telegram now; try again later", 503) from None


def _still(data: bytes, max_side: int) -> bytes:
    """A JPEG of the first frame, upright, shrunk to fit max_side x max_side, transparency on white. A video (Telegram
    sends GIFs as MP4 and video stickers as WebM) goes through ffmpeg."""
    try:
        image = Image.open(io.BytesIO(data), formats=FORMATS)
    except UnidentifiedImageError:
        image = Image.open(io.BytesIO(_first_frame(data)), formats=FORMATS)
    with image:
        image.seek(0)
        image.thumbnail((max_side, max_side))
        with contextlib.suppress(Exception):  # damaged EXIF data: the picture is shown as it is stored
            image = ImageOps.exif_transpose(image)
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
