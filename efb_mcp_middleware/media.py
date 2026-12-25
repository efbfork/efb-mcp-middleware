"""Files of logged messages, fetched from Telegram through ETM's bots, or from the backup server for QQ pictures that it
has: pictures shrunk for an agent to look at, and any file as it is, to download."""

from __future__ import annotations

import contextlib
import hashlib
import io
import logging
import os
import pickle
import re
import sqlite3
import subprocess
import tempfile
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import BinaryIO, NamedTuple
from urllib.parse import urlsplit

import magic
from efb_telegram_master.aggregate import member_message
from efb_telegram_master.db import MsgLog, database
from efb_telegram_master.db_runtime import connection_scope
from efb_telegram_master.outbound import RequiredSenderUnavailableError
from ehforwarderbot import coordinator
from mcp.server.mcpserver.utilities.types import Image as ImageResult
from PIL import Image, ImageOps, UnidentifiedImageError
from telegram.error import BadRequest, InvalidToken

from .read import FAILED_PICTURE, Reader, parse_message_id, part_files

log = logging.getLogger(__name__)

# Telegram kinds shown as a picture; an animation or a video sticker by its first frame. A picture can also be a
# Document. Anything else (other files, videos, voice, animated .tgs stickers) is described, not shown.
PICTURES = {"Photo", "Sticker", "Animation", "VideoSticker"}
# What Pillow may take a file for. A document can hold anything, and for some formats (EPS) Pillow runs other programs.
FORMATS = ("JPEG", "PNG", "GIF", "WEBP", "BMP", "TIFF")
# What follows the backup server's base address in a picture's: the file's name is the MD5 of the original.
BACKUP_FILE = r"/[0-9a-fA-F]{2}/[0-9a-fA-F]{2}/[0-9a-fA-F]{32}"
NOT_STORED = "not stored: the picture never reached Telegram and the backup server has no copy"
NOT_KNOWN = "not found: the download of the picture failed and no copy of it is known"

# The MD5 of a QQ message's picture, in the table where the qqimg.fallback middleware notes each one it sees. That
# middleware writes there while a message waits, and a read holds up its write, so without the index there is no read.
SIGHTED = """SELECT DISTINCT md5 FROM image_sighting INDEXED BY idx_sighting_msg
    WHERE chat_module_id = ? AND chat_uid = ? AND msg_uid = ? LIMIT 2"""
# When that middleware next tries to get the picture of a QQ message whose download failed. It deletes the row once it
# has sent the picture or given up. The three columns are the table's unique key.
WAITING = "SELECT next_try_at FROM pending WHERE chat_module_id = ? AND chat_uid = ? AND msg_uid = ?"
# Seconds to wait for these tables, and for the backup server, before Telegram's copy is given.
TABLE_WAIT, BACKUP_WAIT = 0.5, 10


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):  # no answer may send the request on to another address
        return None


_backup_server = urllib.request.build_opener(_NoRedirect)


class Unavailable(Exception):
    """A file Telegram or the backup server does not give, with the reason, which names no URL or path, and the HTTP
    status for it."""

    def __init__(self, reason: str, status: int):
        super().__init__(reason)
        self.status = status


class Parts(NamedTuple):
    """What a message is made of, by part number: 1 for a plain message."""

    merged: bool
    files: dict[int, MsgLog]  # the rows of its files in Telegram
    pictures: dict[int, dict]  # what the message log has of its other pictures, {} for one it only says has failed
    ids: dict[int, tuple[str, str]]  # chat and slave message id of every part
    gone: set[int]  # recalled, or moved to a message of their own


class Media:
    """``url`` is where agents reach the bridge, ``backup`` the base address of the backup server's pictures; without
    it none is fetched. ``sightings`` is the SQLite file of the qqimg.fallback middleware."""

    def __init__(
        self,
        reader: Reader,
        bot_manager=None,
        url: str = "http://127.0.0.1:8766",
        backup: str | None = None,
        sightings: Path | None = None,
    ):
        self.reader = reader
        self._bot_manager = bot_manager
        self.url = url
        self.backup = backup
        self.sightings = sightings

    @property
    def bot_manager(self):
        return self._bot_manager or coordinator.master.bot_manager

    def get(self, message: str, max_side: int = 1024, key: Callable[[str], str] | None = None) -> list:
        """The message's picture shrunk to fit ``max_side`` and a description, or only the description, which has the
        size and download URL of a file; the same again for each picture that never reached Telegram, or why it cannot be
        given. A merged message without #n gives the first of its files in Telegram. The backup server's copy of a
        picture goes before Telegram's. ``key`` makes the key with which the URL needs no header."""
        row_id, n = parse_message_id(message)
        with connection_scope(database):
            row = self.reader.row(row_id)
            if row is None:
                raise ValueError(f"No message {message}")
        parts = _parts(row)
        if n is not None and n not in parts.ids:
            raise ValueError(f"No part #{n} in message {row_id}")
        stored = self._stored(row, parts, message, n, max_side, key)
        part = min(parts.files, default=1) if n is None else n
        file = parts.files.get(part)
        if file is None:
            note = "this part is no longer in the message" if n in parts.gone else "only text, no picture or file"
            return stored or [{"id": message, "type": "Text", "mime": None, "note": note}]
        about = {"id": message, "type": file.media_type, "mime": file.mime}
        target = f"/media/{row.master_msg_id}"
        if file is not row:  # one of several files that the message can have
            about["id"] = f"{row.master_msg_id}#{part}"
            target += f"?part={part}"
        url = self._link(target, key)
        original = self._original(file, parts.pictures.get(part, {}))
        if original:
            try:
                with self._from_backup(original["url"], BACKUP_WAIT) as source:
                    data = source.read()
            except Exception as error:  # noqa: BLE001 - whatever it is, Telegram has a copy
                log.info("MCP bridge: Telegram's copy of %s is given (%s)", message, type(error).__name__)
            else:
                return [*_kept(data, {**about, "mime": None, "md5": original["md5"]}, url, max_side), *stored]
        try:
            given = self._file(file)
            about |= {"size": given.file_size, "url": url}
            if not _is_picture(file):
                return [about, *stored]
            with _open(given.file_path) as source:
                data = source.read()
            same = original and hashlib.md5(data).hexdigest() == original["md5"].lower()
            about["copy"] = "original" if same else "telegram"
            picture = _still(data, max_side)
        except Unavailable as error:
            return [{**about, "error": str(error)}, *stored]
        except Exception as error:  # noqa: BLE001 - a broken download or a format nothing here reads
            log.warning("MCP bridge: picture of %s not shown (%s)", message, type(error).__name__)
            return [{**about, "error": "the picture cannot be shown; download the file from its url"}, *stored]
        return [ImageResult(data=picture, format="jpeg"), about, *stored]

    def _link(self, target: str, key: Callable[[str], str] | None) -> str:
        """The URL of ``target``, a path that may ask for a part, with a key for exactly that if ``key`` makes them."""
        return self.url + target + (f"{'&' if '?' in target else '?'}key={key(target)}" if key else "")

    def _stored(self, row, parts: Parts, message: str, n: int | None, max_side: int, key) -> list:
        """The pictures of the message, or of its part #n, that never reached Telegram, each with its description."""
        result = []
        for i, image in parts.pictures.items():
            if n not in (None, i) or i in parts.files:  # get() gives the better of the two
                continue
            numbered = parts.merged or i > 1
            part = f"{row.master_msg_id}#{i}" if numbered else message
            about = {"id": part, "type": "Photo", "mime": None}
            later = self.reader.sent_later(*parts.ids[i])
            if later:
                about["sent_later_as"] = later
            try:
                # The log has an address only for a picture that the server had; one from the sightings is a guess.
                wait = 60 if image else BACKUP_WAIT
                image = image or self._sighted(*parts.ids[i])
                if image:
                    about["md5"] = image["md5"]
                if "url" not in image:
                    raise Unavailable(NOT_STORED if image else NOT_KNOWN, 404)
                with self._from_backup(image["url"], wait) as source:
                    data = source.read()
            except Exception as error:  # noqa: BLE001 - a failed download; the others still count
                if isinstance(error, Unavailable):
                    about["error"] = str(error)
                    if error.status == 404 and not later:
                        about["error"] += f"; {self._outlook(*parts.ids[i])}"
                else:
                    log.warning("MCP bridge: stored picture of %s not available (%s)", part, type(error).__name__)
                    about["error"] = "the picture cannot be fetched from the backup server"
                if later:
                    about["error"] = "not here: the picture came later, in the message sent_later_as"
                result.append(about)
                continue
            if magic.from_buffer(data, mime=True).startswith("video/"):  # an album can hold videos too
                about["type"] = "Video"
            target = f"/media/{row.master_msg_id}" + (f"?part={i}" if numbered else "")
            result += _kept(data, about, self._link(target, key), max_side)
        return result

    def open(self, message: str, part: int | None = None) -> tuple[BinaryIO, str | None]:
        """The file of a message, or of part ``part`` of a merged one, to read and close, and its size in bytes if
        known: the backup server's for a picture that it has, else Telegram's. ``message`` is the plain id only, without
        #n. The database connection is given back before either is asked."""
        if parse_message_id(message)[0] != message:
            raise ValueError(f"Not a message id: {message!r}")
        with connection_scope(database):
            row = self.reader.row(message)
        if row is None:
            raise ValueError(f"No message {message}")
        parts = _parts(row)
        number = min(parts.files, default=1) if part is None else part
        if number in parts.files:
            file = parts.files[number]
            source, original = None, self._original(file, parts.pictures.get(number, {}))
            if original:
                with contextlib.suppress(Unavailable):
                    source = self._from_backup(original["url"], BACKUP_WAIT)
            source = source or _open(self._file(file).file_path)
        else:
            # A merged message without a file in Telegram has no picture of its own, only its parts have.
            image = parts.pictures.get(part if part is not None else None if parts.merged else 1)
            if image is None:
                raise ValueError(f"Message {message} has no file in Telegram")
            image = image or self._sighted(*parts.ids[number])
            if "url" not in image:
                raise ValueError(f"Neither Telegram nor the backup server has this picture of message {message}")
            source = self._from_backup(image["url"])
        if isinstance(source, io.BufferedReader):
            return source, str(os.fstat(source.fileno()).st_size)
        return source, source.headers["Content-Length"]

    def _original(self, row, logged: dict) -> dict | None:
        """The MD5 and the backup server's address of the picture that Telegram has a copy of, if they are known: from
        the message log, which has ``logged`` for it, or for a QQ picture from the sightings, which do not tell whether
        the server has it."""
        if not (self.backup and _is_picture(row)):
            return None
        if "url" in logged:
            return logged
        try:
            return self._sighted(row.slave_origin_uid, row.slave_message_id) or None
        except Unavailable:
            return None

    def _sighted(self, chat: str, slave_id: str) -> dict:
        """The MD5 and the backup server's address of a QQ message's picture from the sightings, or {} if they have none.
        With several, nothing tells which of them this one is."""
        found = self._noted(SIGHTED, chat, slave_id) if self.backup else []
        if len(found) != 1:
            return {}
        md5 = found[0][0]
        return {"md5": md5, "url": f"{self.backup}/{md5[:2]}/{md5[2:4]}/{md5}"}

    def _outlook(self, chat: str, slave_id: str) -> str:
        """Whether a later call can give a QQ message's picture that is nowhere now."""
        try:
            waiting = self._noted(WAITING, chat, slave_id)
        except Unavailable:
            return "whether it is tried again cannot be looked up now"
        if not waiting:
            return "no further try is planned, so calling again is unlikely to help"
        next_try = datetime.fromtimestamp(waiting[0][0], self.reader.tz).isoformat(timespec="seconds")
        return f"it is tried again, next at {next_try}: call again after that"

    def _noted(self, query: str, chat: str, slave_id: str) -> list[tuple]:
        """What the qqimg.fallback middleware has noted about a message; nothing for one that is not from QQ."""
        channel, _, uid = chat.partition(" ")
        if channel != "milkice.qq" or not self.sightings:
            return []
        try:
            file = f"{self.sightings.absolute().as_uri()}?mode=ro"
            with contextlib.closing(sqlite3.connect(file, uri=True, timeout=TABLE_WAIT)) as table:
                return table.execute(query, (channel, uid, slave_id)).fetchall()
        except sqlite3.Error as error:
            log.warning("MCP bridge: the notes about a picture cannot be read (%s)", error)
            raise Unavailable("the notes about the picture cannot be read now; try again later", 503) from None

    def _from_backup(self, address: str, wait: float = 60) -> BinaryIO:
        """The picture at the address the message log has for it, fetched only if it is one of the backup server's."""
        if not (self.backup and re.fullmatch(re.escape(self.backup) + BACKUP_FILE, address)):
            log.warning("MCP bridge: a picture's address is not on the backup server; not fetched")
            raise Unavailable("the picture's recorded address is not on the backup server, so it is not fetched", 404)
        try:
            return _backup_server.open(address, timeout=wait)
        except Exception as error:  # noqa: BLE001 - its text may name the address, so it goes no further
            if isinstance(error, urllib.error.HTTPError) and error.code == 404:
                raise Unavailable(NOT_STORED, 404) from None
            log.warning("MCP bridge: the backup server did not give a picture (%s)", type(error).__name__)
            raise Unavailable("the backup server does not give the picture now; try again later", 503) from None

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


def _parts(row) -> Parts:
    """The parts of a message. The row's pickle has pictures that never reached Telegram as ``images``: {(chat, slave
    message id): {"md5", "url" if the backup server has a copy}}. The pictures of an album upload that have no part of
    their own are there as <id of the card>_<n> and are numbered after the parts; not those of a recalled card. A picture
    that failed since those were written has only its text."""
    misc = pickle.loads(bytes(row.pickle)) if row.pickle else {}
    aggregate = misc.get("aggregate")
    files = {1: row} if row.file_id else {}
    ids, gone, texts = {1: (row.slave_origin_uid, row.slave_message_id)}, set(), {1: row.text}
    if aggregate:
        files = part_files(row, aggregate)
        children = dict(enumerate(aggregate["children"], 1))
        ids = {i: (c["origin_uid"], c["source_id"]) for i, c in children.items()}
        gone = {i for i, c in children.items() if c["status"] != "active"}
        texts = {i: member_message(c).text for i, c in children.items()}
    images, recalled = misc.get("images", {}), {ids[i] for i in gone}
    failed = {i for i, text in texts.items() if i not in files and FAILED_PICTURE.fullmatch(text or "")}
    pictures = {i: images.get(key, {}) for i, key in ids.items() if (key in images or i in failed) and i not in gone}
    others = [key for key in images if key not in ids.values()]
    others = [(chat, id) for chat, id in others if (chat, id.rpartition("_")[0]) not in recalled]
    more = dict(enumerate(others, len(ids) + 1))
    pictures |= {i: images[key] for i, key in more.items()}
    return Parts(bool(aggregate), files, pictures, ids | more, gone)


def _kept(data: bytes, about: dict, url: str, max_side: int) -> list:
    """The backup server's copy of a picture, whose MD5 ``about`` has, to look at, and its description."""
    copy = "original" if hashlib.md5(data).hexdigest() == about["md5"].lower() else "re-encoded"
    about = {**about, "size": len(data), "url": url, "copy": copy}
    try:
        return [ImageResult(data=_still(data, max_side), format="jpeg"), about]
    except Exception as error:  # noqa: BLE001 - a broken file or a format nothing here reads
        log.warning("MCP bridge: stored picture of %s not shown (%s)", about["id"], type(error).__name__)
        return [{**about, "error": "the picture cannot be shown; download the file from its url"}]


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
