"""Sending: allow-list, per-chat rate limit, slave message building, optional echo to Telegram."""

from __future__ import annotations

import base64
import binascii
import io
import logging
import tempfile
import threading
import time
import uuid
from collections import defaultdict, deque
from pathlib import Path
from typing import BinaryIO, cast

from efb_telegram_master.aggregate import MemberStatus, member_message
from efb_telegram_master.db import database
from efb_telegram_master.db_runtime import connection_scope
from ehforwarderbot import Message, MsgType, coordinator
from ehforwarderbot.channel import MasterChannel, SlaveChannel
from ehforwarderbot.chat import Chat, ChatMember
from ehforwarderbot.types import ChatID, MessageID, ModuleID
from PIL import Image, UnidentifiedImageError

from .read import SELF, find_row, member_uid, parse_message_id

log = logging.getLogger(__name__)


class SendError(Exception):
    """A refusal or failure whose text is meant for the agent."""


class Sender:
    def __init__(
        self,
        send_allowed_chats: list[str] | None = None,
        send_rate_per_minute: int = 5,
        echo_channels: list[str] | None = None,
        echo_prefix: str = "🤖 ",
    ) -> None:
        self.allowed = set(send_allowed_chats or [])
        self.rate = send_rate_per_minute
        self.echo_channels = set(echo_channels or [])
        self.echo_prefix = echo_prefix
        self._sent: dict[str, deque[float]] = defaultdict(deque[float])
        self._lock = threading.Lock()

    def send(
        self, chat: str, text: str | None = None, image: str | None = None, reply_to: str | None = None
    ) -> dict[str, object]:
        """Send to the slave chat ``chat`` (``<channel> <chat uid>``); blocking, call it off the event loop."""
        if "*" not in self.allowed and chat not in self.allowed:
            raise SendError(f"sending to {chat!r} is not allowed")
        if not text and not image:
            raise SendError("give text, an image, or both")
        channel_id, _, chat_uid = chat.partition(" ")
        slave = coordinator.slaves.get(ModuleID(channel_id))
        if slave is None or not chat_uid:
            raise SendError(f"unknown chat {chat!r}")
        try:
            slave_chat = slave.get_chat(ChatID(chat_uid))
        except Exception as e:
            raise SendError(f"chat {chat!r} not found on its channel: {e}") from e
        if slave_chat.self is None:
            raise SendError(f"chat {chat!r} has no own member to send as")

        data, mime = _read_image(image) if image else (None, None)
        target = _reply_target(slave_chat, chat, reply_to) if reply_to else None
        self._take_slot(chat)

        try:
            sent = coordinator.send_message(self._message(slave_chat, slave, text or "", data, mime, target))
        except Exception as e:
            raise SendError(f"the channel failed to send: {e}") from e
        if sent is None:
            raise SendError("the channel did not accept the message")
        result: dict[str, object] = {"id": sent.uid, "chat": chat, "echoed": False}
        if channel_id in self.echo_channels:
            echo_text = (self.echo_prefix + text) if text else self.echo_prefix.rstrip()
            echo = self._message(slave_chat, coordinator.master, echo_text, data, mime, target)
            echo.uid = sent.uid
            try:
                coordinator.send_message(echo)
                result["echoed"] = True
            except Exception as e:
                log.exception("echo to master failed")
                result["echo_error"] = str(e)
        return result

    def _take_slot(self, chat: str) -> None:
        now = time.monotonic()
        with self._lock:
            window = self._sent[chat]
            while window and now - window[0] >= 60:
                window.popleft()
            if len(window) >= self.rate:
                raise SendError(f"rate limit: at most {self.rate} messages per minute to {chat!r}")
            window.append(now)

    @staticmethod
    def _message(
        chat: Chat,
        deliver_to: MasterChannel | SlaveChannel,
        text: str,
        data: bytes | None,
        mime: str | None,
        target: Message | None,
    ) -> Message:
        message = Message(
            chat=chat,
            author=cast(ChatMember, chat.self),  # send() refuses a chat without one
            deliver_to=deliver_to,
            type=MsgType.Text,
            text=text,
            uid=MessageID(uuid.uuid4().hex),
            target=target,
        )
        if data is not None and mime is not None:
            suffix = "." + mime.split("/")[1]
            file = tempfile.NamedTemporaryFile(suffix=suffix)  # noqa: SIM115 - the channel reads and closes it
            file.write(data)
            file.seek(0)
            message.type = MsgType.Image
            # The wrapper NamedTemporaryFile returns is a binary file, which typeshed does not say.
            message.file, message.path, message.mime = cast(BinaryIO, file), Path(file.name), mime
            message.filename = "image" + suffix
        return message


def _read_image(image: str) -> tuple[bytes, str]:
    """Bytes and MIME type of ``image``, a local file path or base64; anything but a real picture is refused."""
    path = Path(image)
    try:
        is_file = path.is_file()
    except (OSError, ValueError):  # a long base64 string is not a usable path
        is_file = False
    if is_file:
        data = path.read_bytes()
    else:
        try:
            data = base64.b64decode(image, validate=True)
        except binascii.Error as e:
            raise SendError("image is neither a readable file path nor valid base64") from e
    try:
        with Image.open(io.BytesIO(data)) as picture:
            mime = Image.MIME[picture.format or ""]
    except (UnidentifiedImageError, KeyError, OSError) as e:
        raise SendError("image is not a picture") from e
    return data, mime


def _reply_target(chat: Chat, chat_id: str, reply_to: str) -> Message:
    """The quoted message from msglog; ``<master_msg_id>#<n>`` picks part n of a merged one, numbered as message ids
    are (from 1, removed parts included)."""
    try:
        master_msg_id, number = parse_message_id(reply_to)
    except ValueError:
        raise SendError(f"reply_to {reply_to!r} is not a message id") from None
    with connection_scope(database):
        row = find_row(master_msg_id)
        if row is None:
            raise SendError(f"reply_to {reply_to!r} not found")
        aggregate = row.aggregate
    if aggregate is None:
        if number is not None or row.slave_origin_uid != chat_id:
            raise SendError(f"reply_to {reply_to!r} is not a message of {chat_id!r}")
        return _target(chat, row.slave_message_id, row.text, MsgType(row.msg_type), row.slave_member_uid, None)
    children = aggregate["children"]
    if number is None or not 1 <= number <= len(children) or children[number - 1]["status"] != MemberStatus.ACTIVE:
        raise SendError(f"{master_msg_id!r} is a merged message; reply to one of its parts by that part's id (#n)")
    child = children[number - 1]
    if child["origin_uid"] != chat_id:
        raise SendError(f"reply_to {reply_to!r} is not a message of {chat_id!r}")
    quoted = member_message(child)
    return _target(chat, child["source_id"], quoted.text, quoted.type, child["author_uid"], child["author_name"])


def _target(
    chat: Chat, uid: str, text: str, msg_type: MsgType, author_uid: str | None, author_name: str | None
) -> Message:
    """A minimum message for the slave to quote."""
    member = member_uid(author_uid) if author_uid and " " in author_uid else ""
    if member == SELF:
        author = cast(ChatMember, chat.self)
    else:
        author = ChatMember(chat, name=author_name or member, uid=ChatID(member))
    return Message(chat=chat, author=author, text=text, type=msg_type, uid=MessageID(uid))
