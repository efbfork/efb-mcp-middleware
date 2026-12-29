"""Read bridged chats and messages from ETM's tables as plain dicts.

Every query goes through ETM's own models and connection, has a LIMIT, and is bounded in time or by an index key.
Times in ETM's tables are naive UTC; times given to and returned from here are in the configured time zone.
"""

from __future__ import annotations

import datetime
import functools
import logging
import operator
import pickle
import re
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, wait
from time import monotonic
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast, overload
from urllib.parse import unquote
from zoneinfo import ZoneInfo

from efb_telegram_master.aggregate import member_message
from efb_telegram_master.db import MsgLog, MsgLogMember, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.db_runtime import connection_scope
from ehforwarderbot import coordinator
from peewee import SQL, Asc, Desc, Function, Node, OperationalError, PostgresqlDatabase, Select, ValuesList, fn
from peewee import Tuple as Key
from telegram.error import BadRequest, Forbidden
from telegram.helpers import escape_markdown

from . import qzone

if TYPE_CHECKING:
    from efb_telegram_master import TelegramChannel
    from efb_telegram_master.aggregate import AggregatePayload, SourceMember
    from ehforwarderbot.chat import Chat

log = logging.getLogger(__name__)

MASTER = "blueset.telegram"
SELF = "__self__"
BATCH = 200  # rows per query
MAX_SCAN = 2000  # rows one call reads at most
WINDOW = datetime.timedelta(days=30)  # the longest time range one call reads
RECENT = datetime.timedelta(days=7)  # default range of search, list_chats activity and get_chat members
SLICE = datetime.timedelta(hours=1)  # the first time range read when the rows of several chats are put in order
# The longest time range one query over several chats reads. For one of weeks PostgreSQL may read the whole table instead
# of using the index.
SEARCH_SLICE = datetime.timedelta(days=1)
SENDER_SLICE = datetime.timedelta(days=7)  # the same for a sender in one chat: a week of a busy one can take 5 seconds
# Seconds a search, or get_messages with a sender, may take, waiting included: forwarding needs the same database and
# processors.
SEARCH_TIME = 10
NEAR = datetime.timedelta(minutes=10)  # locate by time without a chat looks this far either side
# ETM keeps appending children to an aggregate while they arrive within its idle window, so an aggregate grows long
# after its row's time (the longest seen spanned 1.8 h); get_updates re-reads rows this far behind its cursor. A photo
# that text was added to keeps the time it was saved, a little after its first children arrived. So where a time is
# given to get_messages or search_messages, they read the rows this far beyond it too.
AGGREGATE_SPAN = datetime.timedelta(hours=2)
# A row is saved once Telegram confirms it, stamped with the time its first source arrived, so it can show up a little
# after newer rows; get_updates returns only what arrived at least this long ago.
SETTLE = datetime.timedelta(seconds=60)
NAME_REACH = 200  # rows of its chat before a message, and after it, that are searched for the name of its sender
# Seconds this may take for the messages of an answer, also after a search that has used up its time, and as many again to
# find the messages that its replies answer.
NAME_TIME = 5
SENDER_ROWS = 500  # merged messages with a name given as the sender, the latest, that are read to find who it is
PEOPLE_SHOWN = 20  # of those whom such a name fits
UPDATES_MAX = 1000  # new rows per get_updates call
UPDATES_PAGE = 100  # messages one get_updates call returns, more only for messages that share the last one's time
LOOKBACK_MAX = 5000  # rows re-read behind the cursor per get_updates call
TITLES_WAIT = 5  # seconds list_chats waits for the titles of topic groups, all together
MESSAGE_ID = re.compile(r"(-?\d+\.\d+)(?:#(\d+))?")
CURSOR = re.compile(r"([^@]+)@(?:(before|after):(.+))?")  # as _resume makes them
TME_LINK = re.compile(r"(?:https?://)?t\.me/c/(\d+)/(?:\d+/)?(\d+)")
TOPIC_LINK = re.compile(r"(?:https?://)?t\.me/c/(\d+)/(\d+)(?:/\d+)?/?")  # a topic, or a message in it
# What is typed in Telegram ETM saves as it is, or, if it is formatted, as MarkdownV2: a backslash before every special
# character that is not a formatting mark (https://a\.com). A MarkdownV2 text is made of plain and escaped characters,
# code (a ```pre``` block reads as three spans) and marks, which MARKDOWN captures; > is one only where a line starts.
ESCAPED = re.compile(r"\\([\\_*\[\]()~`>#+\-=|{}.!])")
MARKDOWN = re.compile(
    r"[^\\_*\[\]()~`>#+\-=|{}.!]"
    r"|\\[\\_*\[\]()~`>#+\-=|{}.!]"
    r"|`(?:\\[\\`]|[^\\`])*`"
    r"|((?<![^\n])(?:\*\*)?>|\]\((?:\\[\\)]|[^\\)])*\)|!?\[|\|\||[*_~])"
)
EXPANDABLE_END = re.compile(r"(?m)^(?:\*\*)?>.*\|\|$")  # an expandable quote ends with a || that nothing opens
# Before a typed reply a slave puts a quote of the other message, and ETM saves both: 「…」, then a dashed line (WeChat)
# or an empty line (QQ, after an @ code in groups).
QUOTE = re.compile(r"(?s)(?:\[CQ:at,[^\]]*\])?「.*?」\n(?:- - - - - - - - - - - - - - -)?\n")
# The whole text the QQ slave gives instead of a picture it could not download, with the picture's link if that may work.
FAILED_PICTURE = re.compile(r"\[Image download failed[^\]\n]*\](?:\nhttps?://\S+)?")
# The same, or what it gives instead of a shop sticker it could not download: only the sticker's name.
MISSING_PICTURE = re.compile(rf"{FAILED_PICTURE.pattern}|\[[^\]\n]+\]")
# The kinds of files a merged message can show. Its row has the type of the first only.
MERGED_MEDIA = ("Image", "Animation", "Video", "Voice")
# How the QQ slave starts the text of a card about a group album: an upload, with the album's name and the number of files
# if QQ states one, and a comment or an answer to one. An upload had the heading of a channel post before.
ALBUM_UPLOAD = re.compile(r"【(?:群相册|频道帖子)】\n\n群相册《(.*)》(?:\n上传(\d{1,4})[张个])?")
ALBUM_COMMENT = re.compile(r"【群相册】\n\n(?:评论了|回复了)")
# The number of the upload in the link of such a card, decoded: a web address, or one for the QQ app before.
ALBUM_BATCH = re.compile(r"(?:/photo/group/batch\?(?:\S*&)?p|[?&]batchid)=(\d+)", re.IGNORECASE)
# Types of messages that ETM saves as a text or a picture: words that are in the text of each, and how it starts.
CARDS = {
    "album_upload": ("】\n\n群相册《", ALBUM_UPLOAD),
    "announcement": ("群公告", re.compile(r"[\[［]群公告[\]］]")),
}
WORDS = re.compile(r'(?<!\S)"([^"]+)"(?!\S)|(\S+)')  # of a query: a text in quotes is one, with its spaces
# A sender's uid: in QQ and QQ Zone, in WeChat, a reserved one, as SELF, and others in QQ: in a private chat, of a member
# in old messages, of an anonymous member.
UID = re.compile(r"[0-9]+|[0-9a-f]{8}|__\S+__|(?:private|friend|member)_[0-9_]+|anonymous_\S+")
# In the vendor data of a message: the slave message id of the one it answers, where a slave has put that one's text in
# front of the reply (QQ). ETM also keeps it as "reply_to" in the row of a message that is not merged.
REPLY_KEY = "blueset.telegram.reply_to"
CLOCK = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?")
ISO_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")  # not "20261217": Python 3.11+ reads it as a date


class Author(TypedDict):
    uid: str | None
    name: str | None
    me: bool


class TypedAuthor(Author, total=False):
    telegram_sender_name: str


class Member(TypedAuthor):
    last_seen: str


class AlbumFields(TypedDict, total=False):
    """What _album_card gives a message."""

    event: str
    batch_id: str
    album: str
    declared_count: int
    pictures: list[str]


# Written as a call because "from" is a Python keyword.
MessageFields = TypedDict(
    "MessageFields",
    {
        "id": str,
        "chat": str,
        "time": str,
        "from": TypedAuthor,
        "type": str,
        "text": str,
        "reply_to": "tuple[str, str] | str | None",  # the pair until _link has put the message's id there
        "media": bool,
    },
)


class Message(MessageFields, AlbumFields, total=False):
    """A message as the tools give it."""

    media_status: str
    original_time: str
    shared_post: str | None


class PageNotes(TypedDict, total=False):
    incomplete: str
    note: str


class Page(PageNotes):
    messages: list[Message]
    has_more: bool
    cursor: str | None


class TopicOfChat(TypedDict, total=False):
    topic_group: dict[str, str] | None
    topic_id: str | None


class ChatEntry(TopicOfChat):
    """A chat as list_chats and get_chat give it."""

    chat: str
    name: str | None
    alias: str | None
    type: str | None
    last_message_time: str | None
    messages_since: int


class Picture(TypedDict, total=False):
    """A picture that has no file in Telegram of its own: what the message log or the sightings have of it, or the names
    that the files of a QQ Zone post can have."""

    md5: str
    url: str
    saved: list[str]


Names = dict[tuple[str, str | None], str]  # by (chat, uid)
Edge = tuple[datetime.datetime, str | None]  # a place in the order of the rows: a time, and a master_msg_id if known
# A place as _position gives it: time, master_msg_id, part number, and the time a message itself must be before (after).
Place = tuple[datetime.datetime, str | None, int | None, datetime.datetime | None]


def parse_message_id(text: str) -> tuple[str, int | None]:
    """``<master_msg_id>`` or ``<master_msg_id>#n`` as (master_msg_id, n); n counts from 1 over all of the
    aggregate's children, removed ones included."""
    match = MESSAGE_ID.fullmatch(text.strip())
    if not match:
        raise ValueError(f"Not a message id: {text!r}")
    return match[1], int(match[2]) if match[2] else None


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def _cursor(time: datetime.datetime) -> str:
    """A time to pass back, to the microsecond so that no row falls between two calls."""
    return time.replace(tzinfo=datetime.timezone.utc).isoformat()


def _resume(place: str | datetime.datetime, border: datetime.datetime | None, later: bool) -> str:
    """The cursor to go on from ``place``, a message id or a row's time. If the call was given a time, ``border``, its
    next pages need it too: ``<place>@before:<border>``, or ``after`` if ``later``. Without one a message id stays as it
    is, and a row's time gets an @, because a time alone is a border."""
    if not isinstance(place, str):
        place = _cursor(place)
        if border is None:
            return f"{place}@"
    return f"{place}@{'after' if later else 'before'}:{_cursor(border)}" if border else place


@overload
def member_uid(member: str) -> str: ...
@overload
def member_uid(member: None) -> None: ...
def member_uid(member: str | None) -> str | None:
    """The member's own id: the second of ``<channel> <uid> <chat_uid>``."""
    return member.split(" ")[1] if member and " " in member else member


def _known(name: str | None, uid: str | None) -> str | None:
    """``name``, or None if it is blank or the uid, which ETM takes for the name of a member it does not know."""
    return name if name and name != uid else None


def _etm_chats() -> dict[tuple[str, str], Chat]:
    """The chats ETM has in memory, by (channel, chat uid). This only looks: its get_chat would ask QQ for another."""
    manager = getattr(getattr(coordinator, "master", None), "chat_manager", None)
    return manager.cache if manager else {}


def _is_markdown(text: str) -> bool:
    """Whether nothing in ``text`` is unescaped but marks, and those are closed as PTB closes them."""
    if MARKDOWN.sub("", text):
        return False
    marks = MARKDOWN.findall(text)
    return (
        all(marks.count(mark) % 2 == 0 for mark in "*_~")
        and marks.count("[") + marks.count("![") == sum(mark.startswith("](") for mark in marks)
        and (marks.count("||") % 2 == 0 or EXPANDABLE_END.search(text) is not None)
    )


def _unescaped(text: str) -> str:
    """A text typed in Telegram, without MarkdownV2's backslashes if it was saved as MarkdownV2; a quote before it
    stays as it is."""
    quote = QUOTE.match(text)
    start = quote.end() if quote else 0
    typed = text[start:]
    plain = ESCAPED.sub(r"\1", typed)
    # Without a formatting mark it would only be the escaped text, and ETM then saves the text itself.
    if _is_markdown(typed) and escape_markdown(plain, version=2) != typed:
        return text[:start] + plain
    return text


def find_row(row_id: str, scope: object = None) -> MsgLog | None:
    """The row whose master_msg_id (preferred) or master_msg_id_alt is ``row_id``, within ``scope`` (a where clause) if given."""
    where = (MsgLog.master_msg_id == row_id) | (MsgLog.master_msg_id_alt == row_id)
    query = MsgLog.select().where(where).order_by((MsgLog.master_msg_id == row_id).desc())
    return (query if scope is None else query.where(scope)).limit(1).first()


def part_files(row: MsgLog, aggregate: AggregatePayload, images: dict[tuple[str, str], Picture]) -> dict[int, MsgLog]:
    """The Telegram files of a merged message's active parts by part number, each as the row it would have as a message
    of its own. ETM keeps the file of a picture with its part. Where it has kept none, the message is a photo to which
    text was added, its first part, or a text that was later given the picture of a part whose download had failed: the
    only one that says so and has its picture in the row's ``images``, else the only one that says so or is just a name
    in brackets, as for a shop sticker. If there is none, nothing tells which part the file is of: its number is 0."""
    if not row.file_id:
        return {}
    files: dict[int, MsgLog] = {}
    parts = [member_message(child) for child in aggregate["children"]]
    for n, (child, part) in enumerate(zip(aggregate["children"], parts), 1):
        if part.file_id and child["status"] == "active":
            files[n] = MsgLog(
                master_msg_id=row.master_msg_id,
                msg_type=part.type.name,
                media_type=part.type_telegram.value,
                mime=part.mime,
                file_id=part.file_id,
                sender_bot_id=part.file_bot_id,
            )
    if any(part.file_id for part in parts):
        return files
    if parts[0].type.name != "Text":
        return {1: row}
    keys = [(child["origin_uid"], child["source_id"]) for child in aggregate["children"]]
    texts = [(n, part.text or "") for n, part in enumerate(parts, 1)]
    found = [n for n, text in texts if keys[n - 1] in images and FAILED_PICTURE.fullmatch(text)]
    if len(found) != 1:
        found = [n for n, text in texts if MISSING_PICTURE.fullmatch(text)]
    return {found[0] if len(found) == 1 else 0: row}


def answered_by(child: SourceMember) -> tuple[str, str] | None:
    """The chat and slave message id of the message that this part of a merged message answers."""
    if child["reply"]:
        return child["reply"]["origin_uid"], child["reply"]["source_id"]
    # Decoding a snapshot is slow, and few have the key.
    if REPLY_KEY.encode() not in child["snapshot"]:
        return None
    answered = (member_message(child).vendor_specific or {}).get(REPLY_KEY)
    return (child["origin_uid"], answered) if answered else None


def other_pictures(
    images: dict[tuple[str, str], Picture], ids: dict[int, tuple[str, str]], gone: set[int]
) -> dict[int, tuple[str, str]]:
    """The pictures in a row's ``images`` that have no part of their own, those of album uploads, as <id of the card>_<n>:
    their keys, numbered after the parts. ``ids`` has the keys of the parts; the pictures of one in ``gone`` are left
    out."""
    recalled = {ids[n] for n in gone}
    others = [key for key in images if key not in ids.values()]
    others = [(chat, id) for chat, id in others if (chat, id.rpartition("_")[0]) not in recalled]
    return dict(enumerate(others, len(ids) + 1))


def _album_card(
    message: Message,
    n: int,
    ids: dict[int, tuple[str, str]],
    files: dict[int, MsgLog],
    gone: set[int],
    images: dict[tuple[str, str], Picture],
) -> AlbumFields:
    """The fields that only ``message``, part ``n`` of its row, has if it is a QQ card about a group album; {} for any
    other. The pictures of an upload are the one it may have itself and those with the slave message id <its own>_<n>, by
    the ids that get_media takes."""
    upload = ALBUM_UPLOAD.match(message["text"])
    if not upload and not ALBUM_COMMENT.match(message["text"]):
        return {}
    batch = ALBUM_BATCH.search(unquote(message["text"]))
    fields: AlbumFields = {"event": "upload" if upload else "comment", **({"batch_id": batch[1]} if batch else {})}
    if not upload:
        return fields
    fields["album"] = upload[1]
    if upload[2]:
        fields["declared_count"] = int(upload[2])
    others = {i: key for i, key in ids.items() if i not in gone} | other_pictures(images, ids, gone)
    chat, card = ids[n]
    pictures = [n] if n in files or ids[n] in images else []
    pictures += [i for i, (origin, id) in others.items() if (origin, id.rpartition("_")[0]) == (chat, card)]
    row_id = message["id"].partition("#")[0]
    # Without #n, the id of a message that is not merged stands for all its pictures.
    fields["pictures"] = [message["id"]] if pictures == [n] else [f"{row_id}#{i}" for i in pictures]
    return fields


def _not_echo():
    """Leave out the copy a slave reports of a message sent from Telegram (QQ does): a row received from the slave,
    sent by the account itself, with the same chat and slave message id as a row sent from Telegram."""
    twin = MsgLog.alias()
    sent = twin.select(SQL("1")).where(
        twin.slave_origin_uid == MsgLog.slave_origin_uid,
        twin.slave_message_id == MsgLog.slave_message_id,
        twin.sent_to != MASTER,
    )
    echo = (MsgLog.sent_to == MASTER) & fn.COALESCE(MsgLog.slave_member_uid, "").contains(f" {SELF} ")
    return ~(echo & fn.EXISTS(sent))


def _matches(message: Message, sender: str | None, type: str | None = None) -> bool:
    who = message["from"]
    if type in CARDS:
        if not CARDS[type][1].match(message["text"]):
            return False
    elif type and message["type"] != type and not (type == "image" and "media_status" in message):
        return False
    if sender in ("me", "others"):
        return who["me"] == (sender == "me")
    return sender is None or who["uid"] == sender


def _of_source(chat: str, source: str | None) -> bool:
    """Whether ``chat`` is of the channel ``source``, or with "-" before it of another. Without a source each is."""
    return not source or (chat.partition(" ")[0] == source.removeprefix("-")) != source.startswith("-")


def _pickled(text: bytes | Node, pickled: object = MsgLog.pickle):
    """Whether a row's pickle has ``text``, in UTF-8, somewhere in it."""
    # By its full name PostgreSQL's position takes the same arguments as SQLite's instr.
    name = "pg_catalog.position" if isinstance(database.obj, PostgresqlDatabase) else "instr"
    return Function(name, (pickled, text)) > 0


def _may_match(sender: str | None, type: str | None) -> list[object]:
    """Clauses that leave out most rows without a message for which _matches is true, but none with one: the columns of a
    merged message have only its first sender and its first file's type, the pickle has all of them as plain text."""
    clauses: list[object] = []
    if sender and sender != "others":
        uid = f" {SELF if sender == 'me' else sender}"  # after the channel's id
        clauses.append(MsgLog.slave_member_uid.contains(uid) | _pickled(uid.encode()))
    if type in CARDS:
        clauses.append(MsgLog.text.contains(CARDS[type][0]))
    elif type and type != "text":
        kind = type.capitalize()
        rows = MsgLog.msg_type == kind
        if kind in MERGED_MEDIA:
            rows |= MsgLog.msg_type.in_([other for other in MERGED_MEDIA if other != kind]) & _pickled(kind.encode())
        if kind == "Image":
            rows |= MsgLog.text.contains("[Image download failed")
        clauses.append(rows)
    return clauses


def _beyond(time: datetime.datetime, row_id: str | None, later: bool):
    """Rows strictly after (or before) a time, or a row's place in (time, master_msg_id) order."""
    if row_id is None:
        return MsgLog.time > time if later else MsgLog.time < time
    key, at = Key(MsgLog.time, MsgLog.master_msg_id), Key(time, row_id)
    return key > at if later else key < at


class Running:
    """A search while it runs. Its time counts from here, and another thread can stop it."""

    def __init__(self) -> None:
        self.end = monotonic() + SEARCH_TIME
        self.stopped = False
        self.connection: Any = None  # PostgreSQL's, while a query of the search runs on it
        self.lock = threading.Lock()

    def left(self) -> float:
        return self.end - monotonic()

    def stop(self) -> None:
        """End the query that runs now, if any, and let no other start."""
        with self.lock:  # rows() needs it to go on, so a late cancel cannot reach the connection's next query
            self.stopped = True
            if self.connection:
                self.connection.cancel()

    def rows(self, query: Select, seconds: float | None = None) -> list[Any] | None:
        """The rows of ``query``, or None if the search was stopped or its time was up before it had them. With
        ``seconds`` the query has these instead of the time left. SQLite cannot limit the time of a query, so there one
        that has started runs to its end."""
        milliseconds = int((self.left() if seconds is None else seconds) * 1000)
        if milliseconds < 1:  # 0 would mean no limit
            return None
        postgres = isinstance(database.obj, PostgresqlDatabase)
        try:
            with database.atomic():
                if postgres:  # for this transaction only: the connection goes back to the pool shared with forwarding
                    database.execute_sql("SELECT set_config('statement_timeout', %s, true)", (str(milliseconds),))
                with self.lock:
                    if self.stopped:
                        return None
                    self.connection = database.connection() if postgres else None
                try:
                    return list(query)
                finally:
                    with self.lock:
                        self.connection = None
        except OperationalError as error:
            if getattr(error.orig, "pgcode", None) != "57014":  # query_canceled, by the time limit or by stop()
                raise
            return None


def _scan(
    clauses: list[object],
    edge: Edge,
    stop: datetime.datetime,
    later: bool,
    take: Callable[[list[MsgLog]], object],
    full: Callable[[], bool],
    reach: datetime.timedelta,
    longest: datetime.timedelta = SEARCH_SLICE,
    size: int = BATCH,
    running: Running | None = None,
) -> tuple[Edge, bool]:
    """Give ``take`` the rows matching ``clauses`` in (time, master_msg_id) order, or in reverse if not ``later``, from
    the place ``edge``, a time and a master_msg_id or None, to the time ``stop``, at most BATCH rows at once. This ends
    when ``full`` is true, ``take`` returns False, MAX_SCAN rows have been read or the time of ``running``, if given, is
    up. Returns the place up to which every row has been taken, and whether that is ``stop``.

    Within one chat the index gives this order, and a query stops at its LIMIT, ``size``. Over several chats, or where
    ``clauses`` match few rows, a query reads every row of its time range. So go on in ranges that do not overlap, each
    read by one query: the first as long as ``reach``, each one after it twice as long, up to ``longest``."""
    order = (MsgLog.time, MsgLog.master_msg_id) if later else (MsgLog.time.desc(), MsgLog.master_msg_id.desc())
    scanned = 0
    while not full() and scanned < MAX_SCAN:
        far = min(edge[0] + reach, stop) if later else max(edge[0] - reach, stop)
        limit = min(size, MAX_SCAN - scanned)
        within = MsgLog.time <= far if later else MsgLog.time >= far
        query = MsgLog.select().where(within, _beyond(*edge, later), *clauses).order_by(*order).limit(limit)
        rows = running.rows(query) if running else list(query)
        if rows is None:
            break
        scanned += len(rows)
        for at in range(0, len(rows), BATCH):  # a post of the QQ Zone mirror is large, so not all at once
            part = rows[at : at + BATCH]
            if full() or take(part) is False:
                return edge, False
            edge = (part[-1].time, part[-1].master_msg_id)
        if len(rows) < limit:
            if far == stop:
                return edge, True
            edge, reach = (far, None), min(2 * reach, longest)
    return edge, False


class Reader:
    def __init__(self, timezone: str = "Asia/Shanghai", chats: list[str] | tuple[str, ...] = ("*",)) -> None:
        self.tz = ZoneInfo(timezone)
        self.chats = list(chats)
        self.titles: dict[str, str | None] = {}  # topic groups' titles; None: Telegram does not tell this bot

    # ---- tools

    def list_chats(
        self,
        query: str | None = None,
        type: str | None = None,
        active_since: str | None = None,
        limit: int = 50,
        topic_group: str | None = None,
        source: str | None = None,
    ) -> dict[str, object]:
        """Chats with their topic, last message time and the number of Telegram messages (an aggregate counts once)
        since ``active_since`` (default: the last 7 days). With ``active_since`` only chats active since then, with
        ``topic_group`` only chats with a topic in it, with ``source`` only chats of this channel, or with "-" before it
        only chats of the others. A chat ETM has no name for has only its id."""
        since = self._utc(active_since) if active_since else _now() - RECENT
        with connection_scope(database):
            topics = {topic.slave_uid: topic for topic in self._topics(topic_group)}
            activity: dict[str, tuple[datetime.datetime, int]] = {
                row.slave_origin_uid: (row.last, row.count)
                for row in MsgLog.select(
                    MsgLog.slave_origin_uid, fn.MAX(MsgLog.time).alias("last"), fn.COUNT(SQL("*")).alias("count")
                )
                .where(MsgLog.time >= since, self._within(list(topics) if topic_group else None))
                .group_by(MsgLog.slave_origin_uid)
                .limit(10000)
            }
            chat_id = SlaveChatInfo.slave_channel_id.concat(" ").concat(SlaveChatInfo.slave_chat_uid)
            named = SlaveChatInfo.select(
                SlaveChatInfo.slave_channel_id,
                SlaveChatInfo.slave_chat_uid,
                SlaveChatInfo.slave_chat_name,
                SlaveChatInfo.slave_chat_alias,
                SlaveChatInfo.slave_chat_type,
            ).where(SlaveChatInfo.slave_chat_group_id.is_null(), self._scope(chat_id))
            infos = {self._chat_id(info): info for info in named.limit(10000)}
            if active_since:
                known = set(activity)
            else:
                known = set(topics) if topic_group else {*infos, *topics, *self._logged()}
            known = {chat for chat in known if _of_source(chat, source)}
            posters = qzone.names() if self._mirrored(known) else {}
        chats = [self._chat(chat, infos.get(chat), *activity.get(chat, (None, 0))) for chat in known]
        for chat in chats:
            chat["name"] = chat["name"] or posters.get(chat["chat"])
        if query:
            chats = [c for c in chats if query.lower() in f"{c['alias'] or ''} {c['name'] or ''} {c['chat']}".lower()]
        if type:
            chats = [c for c in chats if c["type"] == type.lower()]
        epoch = datetime.datetime.min
        chats.sort(key=lambda c: (activity.get(c["chat"], (epoch,))[0], c["chat"]), reverse=True)
        page = chats[:limit]
        self._ask_titles({topics[c["chat"]].topic_chat_id for c in page if c["chat"] in topics})
        for chat in page:
            topic = topics.get(chat["chat"])
            group = topic.topic_chat_id if topic else ""
            chat["topic_group"] = topic and {"id": group, "title": self.titles.get(group) or group}
            chat["topic_id"] = topic and topic.message_thread_id
        return {"chats": page, "since": self._out(since)}

    def get_chat(self, chat: str) -> dict[str, object]:
        """The chat and the members seen in its messages of the last 7 days (no slave is asked)."""
        chat = self._readable(chat)
        since = _now() - RECENT
        channel, _, uid = chat.partition(" ")
        with connection_scope(database):
            info = SlaveChatInfo.get_or_none(
                SlaveChatInfo.slave_channel_id == channel,
                SlaveChatInfo.slave_chat_uid == uid,
                SlaveChatInfo.slave_chat_group_id.is_null(),
            )
            rows = list(
                MsgLog.select()
                .where(MsgLog.slave_origin_uid == chat, MsgLog.time >= since, _not_echo())
                .order_by(MsgLog.time.desc())
                .limit(MAX_SCAN)
            )
        names: Names = {}
        found = sorted((item for row in rows for item in self._expand(row, names)), key=lambda item: item[0])
        last = {message["from"]["uid"]: message for _, _, message in found}
        self._name(list(last.values()), names)
        members = [cast("Member", {**message["from"], "last_seen": message["time"]}) for message in last.values()]
        entry = self._chat(chat, info, rows[0].time if rows else None, len(rows)) if info else {"chat": chat}
        result: dict[str, object] = {**entry}
        result["members"] = sorted(members, key=lambda m: m["last_seen"], reverse=True)
        result["members_seen_since"] = self._out(since)
        return result

    def get_messages(
        self,
        chat: str | None = None,
        before: str | None = None,
        after: str | None = None,
        from_: str | None = None,
        limit: int = 50,
        topic_group: str | None = None,
        running: Running | None = None,
    ) -> Page:
        """Messages of ``chat``, or of all chats with a topic in ``topic_group``, in time order: the newest ``limit``,
        or those before/after a time or message id. ``from_`` is "me", "others", a member's uid or name. While
        ``has_more``, pass ``cursor`` again as ``before`` (if this call had no ``after``) or as ``after`` to get the
        next page. One call reads at most 30 days, and with ``from_`` only as long as a search may take or until
        ``running`` is stopped. ``incomplete`` is there only if the page is not full and there may be more, and says how
        far it got. ``note`` is there only if an argument was not taken as it is."""
        names: Names = {}
        page = self._page(names, chat, before, after, from_, limit, topic_group, running)
        self._name(page["messages"], names, running)
        self._link(page["messages"], running)
        return page

    def _page(
        self,
        names: Names,
        chat: str | None = None,
        before: str | None = None,
        after: str | None = None,
        from_: str | None = None,
        limit: int = 50,
        topic_group: str | None = None,
        running: Running | None = None,
    ) -> Page:
        """What get_messages returns, before _name and _link."""
        if not chat and not topic_group:
            raise ValueError("Give a chat or a topic group, or use search_messages, which can do without")
        running = running or Running()
        notes: list[str] = []
        with connection_scope(database):
            chats = self._chats([chat] if chat else [], topic_group)
            assert chats is not None  # a chat or a topic group was given
            several = len(chats) > 1
            low = self._position(chats, after, later=True, notes=notes)
            high = self._position(chats, before, later=False, notes=notes)
            sender = self._sender(from_, chats, running)
            since, until = low and low[3], high and high[3]
            descending = after is None
            start, end = (high, low) if descending else (low, high)
            origin = start[0] if start else _now()
            boundary = origin + (-WINDOW if descending else WINDOW)
            clauses = [self._within(chats), _not_echo()]
            if end:
                clauses.append(_beyond(end[0], end[1], later=descending))
            found: list[Message] = []

            def take(row: MsgLog, *edges: tuple[Place | None, bool]) -> None:
                """Add the row's messages between the times given, in scan order, only children past each (anchor row, n)
                edge."""
                items = [
                    item
                    for item in self._expand(row, names)
                    if (since is None or item[0] > since) and (until is None or item[0] < until)
                ]
                for edge, past_start in edges:
                    if edge and edge[1] == row.master_msg_id and edge[2]:
                        later = past_start != descending  # keep the children numbered above the anchor's
                        items = [item for item in items if (item[1] > edge[2] if later else item[1] < edge[2])]
                for _, _, message in reversed(items) if descending else items:
                    if _matches(message, sender):
                        found.append(message)

            def take_page(rows: list[MsgLog]) -> None:
                for row in rows:
                    if len(found) > limit:
                        break
                    take(row)

            if start and start[2]:
                take(cast(MsgLog, self.row(cast(str, start[1]))), (start, True), (end, False))  # _position found it
            begin = (origin, start and start[1])
            edge, exhausted = _scan(
                [*clauses, *_may_match(sender, None)],
                begin,
                boundary,
                not descending,
                take_page,
                lambda: len(found) > limit,
                reach=SLICE if several or sender else WINDOW,
                longest=SEARCH_SLICE if several else SENDER_SLICE,
                running=running if sender else None,
            )
            # An end anchor (there is one only when paging forward) gives its children before #n last, and only once
            # the 30 days reach its row; until then the next page starts from the window's edge.
            end_children = end and end[2] and (not start or end[1] != start[1])
            end_beyond = end and end_children and end[0] > boundary
            if exhausted and len(found) <= limit and end and end_children and not end_beyond:
                take(cast(MsgLog, self.row(cast(str, end[1]))), (end, False))  # as above
            cursor, border = None, until if descending else since
            if len(found) > limit:
                cursor = _resume(found[limit - 1]["id"], border, not descending)
            elif not exhausted:
                cursor = _resume(edge[1] or edge[0], border, not descending)
            else:
                # The 30 days ran out short of a page: point past them if the chat has older (newer) rows.
                past = MsgLog.time < boundary if descending else MsgLog.time > boundary
                rest = MsgLog.select(MsgLog.master_msg_id).where(*clauses, past).limit(1)
                if (descending or boundary < _now()) and (
                    (end and end_beyond and cast(int, end[2]) > 1) or rest.exists()
                ):
                    edge = (boundary, None)
                    cursor = _resume(boundary, border, not descending)
        page, incomplete = found[:limit], ""
        if cursor and len(found) <= limit:
            how_far = self._how_far(edge, begin, border, not descending)
            incomplete = f"{how_far} with cursor as {'before' if descending else 'after'}."
        return {
            **({"incomplete": incomplete} if incomplete else {}),
            **({"note": "; ".join(notes)} if notes else {}),
            "messages": page[::-1] if descending else page,
            "has_more": cursor is not None,
            "cursor": cursor,
        }

    def search_messages(
        self,
        query: str = "",
        chat: str | None = None,
        from_: str | None = None,
        since: str | None = None,
        until: str | None = None,
        limit: int = 30,
        topic_group: str | None = None,
        type: str | None = None,
        source: str | None = None,
        running: Running | None = None,
    ) -> dict[str, object]:
        """Messages with all words of ``query`` (case ignored) from ``from_`` and of ``type`` (as in results, or one of
        CARDS), each if given, in all chats, ``chat`` or ``topic_group``, newest first, in ``since``..``until``
        (default: the last 7 days; of a longer range only the last 30 days). ``until`` is a time or a message id; while
        ``has_more``, pass ``cursor`` as ``until`` with the same ``since`` to get the next page. ``incomplete`` is there
        only if the search ended before the page was full and the range read: after SEARCH_TIME or MAX_SCAN rows, or
        because ``running`` was stopped. ``source`` is as in list_chats. Without it and ``chat`` the posts of the QQ Zone
        mirror are left out, since looking through them is slow, and ``note`` says so. ``from_`` and other notes are as in
        get_messages."""
        words = [quoted or word for quoted, word in WORDS.findall(query)]
        if not (words or chat or topic_group or from_ or type):
            raise ValueError("Give a query, a chat, from or type")
        running = running or Running()
        names: Names = {}
        notes: list[str] = []
        found: list[Message] = []

        def take(rows: list[MsgLog], below: int | None = None) -> bool:
            """Add the hits of ``rows`` between the times given, newest first, only the children numbered below ``below``
            if given. False if the search's time was up before it had their texts."""
            rows = [row for row in rows if _of_source(row.slave_origin_uid, source)]  # until may be of another source
            items = [item for row in rows for item in reversed(self._expand(row, names))]
            if words and not self._fill_in([message for *_, message in items], running):
                return False
            # An aggregate's text keeps removed children: a hit counts only in an active child's own text.
            for received, n, message in items:
                if received < start or border and received >= border or below is not None and n >= below:
                    continue
                text = message["text"].lower()
                if all(word.lower() in text for word in words) and _matches(message, sender, type):
                    found.append(message)
            return True

        with connection_scope(database):
            chats = self._chats([chat] if chat else [], topic_group)
            place = self._position(chats, until, later=False, notes=notes)
            top, anchor, below, border = place or (_now(), None, None, None)
            end = min(top, border) if border else top
            start = self._utc(since) if since else end - RECENT
            if end - start > WINDOW:
                # In whole seconds, as the answer gives it: a search with that as until leaves nothing out.
                start = (end - WINDOW).replace(microsecond=0)
                moved = self._out(start)
                notes.append(
                    f"a search covers 30 days, so since was moved to {moved}; give that as until for older ones"
                )
            sender = self._sender(from_, chats, running)
            if not chat and not source and self._mirrored(chats):
                source = f"-{qzone.CHANNEL}"
                notes.append(f"QQ Zone posts were not searched; for those set source to {qzone.CHANNEL}")
            texts = [MsgLog.text.contains(word) for word in words]
            if words and _of_source(qzone.CHATS, source) and self._mirrored(chats):
                texts = [functools.reduce(operator.and_, texts) | qzone.may_have(words)]
            clauses = [
                *texts,
                *_may_match(sender, type),
                _not_echo(),
                self._within(chats),
            ]
            if source:
                theirs = MsgLog.slave_origin_uid.startswith(f"{source.removeprefix('-')} ")
                clauses.append(~theirs if source.startswith("-") else theirs)
            floor = start - AGGREGATE_SPAN  # rows from here on can have parts after start
            if below:
                take([cast(MsgLog, self.row(cast(str, anchor)))], below)  # only a message id has a part number
            # Also in one chat reading the pickles of weeks for a sender or type can take longer than a search may.
            several = chats is None or len(chats) > 1
            edge, exhausted = _scan(
                clauses,
                (top, anchor),
                floor,
                False,
                take,
                lambda: len(found) > limit,
                reach=SLICE if several or sender or type else WINDOW,
                size=MAX_SCAN if several else BATCH,
                running=running,
            )
        self._name(found[:limit], names, running)
        self._link(found[:limit], running)
        cursor: str | None = None
        incomplete: dict[str, str] = {}
        if len(found) > limit:
            cursor = _resume(found[limit - 1]["id"], border, later=False)
        elif not exhausted:
            cursor = _resume(edge[1] or edge[0], border, later=False)
            how_far = self._how_far(edge, (top, anchor), border, later=False)
            less = "search less: name a chat or a topic_group, or give a later since."
            incomplete = {"incomplete": f"{how_far} with cursor as until, or {less}"}
        return {
            **incomplete,
            **({"note": "; ".join(notes)} if notes else {}),
            "messages": found[:limit],
            "has_more": cursor is not None,
            "cursor": cursor,
            "since": self._out(start),
            "until": self._out(end),
        }

    def locate(self, ref: str, chat: str | None = None, context: int = 10) -> dict[str, object]:
        """Find a message by Telegram link, master_msg_id (or its alt, optionally with #n), time, or slave message
        id (without ``chat``: of the last 30 days), and return it with ``context`` messages either side. Several matches in different chats come back as
        ``candidates`` for the agent to choose from; nothing found is an empty ``candidates``."""
        if chat:
            chat = self._readable(chat)
        ref = ref.strip()
        link = TME_LINK.search(ref)
        if link:
            ref = f"-100{link[1]}.{link[2]}"
        hits: Sequence[tuple[MsgLog, datetime.datetime | int | None]]
        with connection_scope(database):
            if MESSAGE_ID.fullmatch(ref):
                row_id, n = parse_message_id(ref)
                row = self.row(row_id)
                hits = [(row, n)] if row else []
            else:
                try:
                    moment = self._utc(ref)
                except ValueError:
                    hits = self._by_slave_id(ref, chat)
                else:
                    hits = self._by_time(moment, chat)
            hits = [(row, n) for row, n in hits if not chat or row.slave_origin_uid == chat]
            names: Names = {}
            picked: list[Message] = []
            for row, n in hits:
                items = self._expand(row, names)
                if isinstance(n, datetime.datetime):  # by time: the child that arrived nearest to it
                    items = sorted(items, key=lambda item: abs(item[0] - n))[:1]
                elif n is not None:
                    items = [item for item in items if item[1] == n]
                picked += [message for _, _, message in items[:1]]
        if len(picked) != 1:
            self._name(picked, names)
            self._link(picked)
            return {"candidates": picked}
        message = picked[0]
        before = self._page(names, message["chat"], before=message["id"], limit=context)["messages"]
        after = self._page(names, message["chat"], after=message["id"], limit=context)["messages"]
        self._name([message, *before, *after], names)
        self._link([message, *before, *after])
        return {"message": message, "before": before, "after": after}

    def get_updates(
        self, since: str, chats: list[str] | None = None, topic_group: str | None = None
    ) -> dict[str, object]:
        """Messages that arrived after ``since`` (a cursor from an earlier call, or a time), including children
        appended later to an aggregate, in arrival order, with the cursor for the next call. A call returns about
        UPDATES_PAGE messages; while has_more, call again with the cursor. Messages show up here 60 s after they
        arrive."""
        cursor = self._utc(since)
        now = _now()
        if cursor < now - WINDOW:
            raise ValueError("since is more than 30 days ago; use get_messages")
        settled = now - SETTLE
        with connection_scope(database):
            chats = self._chats(chats or [], topic_group)
            scope = self._within(chats)
            several = chats is None or len(chats) > 1
            new: list[MsgLog] = []
            _scan(
                [scope, _not_echo()],
                (cursor, None),
                settled,
                True,
                lambda rows: new.extend(rows[: UPDATES_MAX - len(new)]),
                lambda: len(new) == UPDATES_MAX,
                reach=SLICE if several else WINDOW,
                size=UPDATES_MAX,
            )
            older = list(
                MsgLog.select()
                .where(MsgLog.time > cursor - AGGREGATE_SPAN, MsgLog.time <= cursor, scope, _not_echo())
                .order_by(MsgLog.time.desc())
                .limit(LOOKBACK_MAX)
            )
        more = len(new) == UPDATES_MAX
        # When rows were left out, stop just before the last one read: the rows after it come next time.
        until = new[-1].time - datetime.timedelta(microseconds=1) if more else settled
        names: Names = {}
        found = [
            (received, message)
            for row in older + new
            for received, _, message in self._expand(row, names)
            if cursor < received <= until
        ]
        found.sort(key=lambda item: item[0])
        if len(found) > UPDATES_PAGE:
            # A page ends at the arrival time of its last message and keeps every message with that time, so the
            # next call, which starts after that time, repeats none and misses none.
            until = found[UPDATES_PAGE - 1][0]
            found = [item for item in found if item[0] <= until]
            more = True
        messages = [message for _, message in found]
        self._name(messages, names)
        self._link(messages)
        last = until if more else found[-1][0] if found else cursor
        return {
            "cursor": _cursor(last),
            "has_more": more,
            "messages": messages,
        }

    # ---- rows to messages

    def _expand(self, row: MsgLog, names: Names) -> list[tuple[datetime.datetime, int, Message]]:
        """The row's messages as (arrival time, n, message): each active child of an aggregate as ``<id>#n``, else
        the row itself with n = 0. An author whose name the row does not have gets it from _name; ``names`` collects
        those that aggregate children carry. Where the row has only the slave message id of an answered message,
        ``reply_to`` is (chat, slave message id) until _link."""
        misc: dict[str, Any] = pickle.loads(bytes(row.pickle)) if row.pickle else {}
        aggregate: AggregatePayload | None = misc.get("aggregate")
        images: dict[tuple[str, str], Picture] = misc.get("images", {})
        chat = row.slave_origin_uid
        if not aggregate:
            uid = member_uid(row.slave_member_uid)
            sender: TypedAuthor = {"uid": uid, "name": "我" if uid == SELF else None, "me": uid == SELF}
            if misc.get("telegram_sender_name"):
                sender["telegram_sender_name"] = misc["telegram_sender_name"]
            text = row.text or ""
            if row.sent_to != MASTER:  # typed in Telegram; a chat's own backslashes are part of its text
                text = _unescaped(text)
            card = misc.get("attributes")  # one MessageAttribute; only a link card has a URL
            if getattr(card, "url", None):
                text += f"\n[{getattr(card, 'title', '') or ''}] {card.url}"
                if getattr(card, "description", None):
                    text += f"\n{card.description}"
            answered = misc.get("target")
            if not answered and misc.get("reply_to"):
                answered = chat, misc["reply_to"]
            message = self._message(row.master_msg_id, row, row.time, sender, row.msg_type, text, answered)
            if misc.get("source_time"):
                message["original_time"] = self._out(misc["source_time"])
            self._mark_failed(message, images.get((chat, row.slave_message_id), {}))
            ids, files = {1: (chat, row.slave_message_id)}, {1: row} if row.file_id else {}
            message |= cast("Message", _album_card(message, 1, ids, files, set(), images))  # only its fields
            return [(row.time, 0, message)]
        encoded = aggregate["confirmed_text"].encode("utf-16-le")
        spans = {(r["origin_uid"], r["source_id"]): r for r in aggregate["confirmed_ranges"]}
        files = part_files(row, aggregate, images)
        ids = {n: (c["origin_uid"], c["source_id"]) for n, c in enumerate(aggregate["children"], 1)}
        gone = {n for n, c in enumerate(aggregate["children"], 1) if c["status"] != "active"}
        items: list[tuple[datetime.datetime, int, Message]] = []
        for n, child in enumerate(aggregate["children"], 1):
            uid = member_uid(child["author_uid"])
            name = _known(child.get("author_name"), uid)
            if name:
                names[chat, uid] = name
            span = spans.get(ids[n])
            if n in gone or span is None:
                continue
            # A child's text reads "Name: HH:MM\n" (in ETM's display time zone), then its body.
            text = encoded[span["start"] * 2 : span["end"] * 2].decode("utf-16-le").partition("\n")[2]
            me = uid == SELF
            sender = {"uid": uid, "name": "我" if me else name, "me": me}
            kind = files[n].msg_type if n in files else "Text"
            message = self._message(f"{row.master_msg_id}#{n}", row, child["received_time"], sender, kind, text, None)
            message["reply_to"] = answered_by(child)
            message["media"] = n in files
            self._mark_failed(message, images.get(ids[n], {}))
            if child.get("source_time"):
                message["original_time"] = self._out(child["source_time"])
            message |= cast("Message", _album_card(message, n, ids, files, gone, images))  # as above
            items.append((child["received_time"], n, message))
        return items

    def _message(
        self,
        message_id: str,
        row: MsgLog,
        time: datetime.datetime,
        sender: TypedAuthor,
        kind: str | None,
        text: str,
        reply_to: tuple[str, str] | None,
    ) -> Message:
        return {
            "id": message_id,
            "chat": row.slave_origin_uid,
            "time": self._out(time),
            "from": sender,
            "type": (kind or "Text").lower(),
            "text": text,
            "reply_to": reply_to,
            "media": bool(row.file_id),
        }

    @staticmethod
    def _mark_failed(message: Message, image: Picture) -> None:
        """Give a message that stands for a picture whose download failed its ``media_status``: "backup" if ``image``,
        what the message log has of the picture, says that the backup server has a copy, else "failed"."""
        if not message["media"] and FAILED_PICTURE.fullmatch(message["text"]):
            message["media_status"] = "backup" if "url" in image else "failed"

    def _name(self, messages: list[Message], names: Names, running: Running | None = None) -> None:
        """Name the authors that have none yet (a row of its own has only the uid): as ETM knows them now, else as a
        merged message near theirs does. Neither depends on what else is in the answer, so a message has the same name in
        every answer. Only for those still left ``names`` counts, then the uid. Posts of the QQ Zone mirror get theirs,
        with their text, from its tables."""
        self._fill_in(messages)
        places: dict[
            tuple[str, str | None, datetime.datetime], list[Message]
        ] = {}  # messages by what the name depends on
        for message in messages:
            sender = message["from"]
            if sender["name"] is None:
                sender["name"] = self._in_memory(message["chat"], sender["uid"])
            if sender["name"] is None:
                place = message["chat"], sender["uid"], self._utc(message["time"])
                places.setdefault(place, []).append(message)
        near = self._nearby(list(places), running or Running()) if places else {}
        for place, unnamed in places.items():
            for message in unnamed:
                message["from"]["name"] = near.get(place) or names.get(place[:2]) or place[1]

    def _mirrored(self, chats: list[str] | set[str] | None) -> bool:
        """Whether posts of the QQ Zone mirror can be in ``chats`` (None: every readable chat) and its tables are there."""
        chats = self.chats if chats is None else chats
        return any(chat == "*" or chat.startswith(qzone.CHATS) for chat in chats) and qzone.installed()

    def _fill_in(self, messages: list[Message], running: Running | None = None) -> bool:
        """Give the posts of the QQ Zone mirror among ``messages`` their text, the time they were published and the
        poster's name. False if ``running`` ended before that."""
        # A post is never part of a merged message, so ETM gives it no original time: one that has it was filled in before.
        bare = [m for m in messages if m["chat"].startswith(qzone.CHATS) and "original_time" not in m]
        if not bare:
            return True
        with connection_scope(database):
            if not qzone.installed():
                return True
            query = qzone.posts([message["id"] for message in bare])
            rows = running.rows(query) if running else list(query)
        if rows is None:
            return False
        posts = {row_id: post for row_id, *post in rows}
        for message in bare:
            if message["id"] in posts:
                raw, published, name = posts[message["id"]]
                message["text"] = qzone.text(raw)
                message["original_time"] = self._out(datetime.datetime.fromtimestamp(published, datetime.timezone.utc))
                message["from"]["name"] = name
        return True

    @staticmethod
    def _in_memory(chat: str, uid: str | None) -> str | None:
        """The name ETM shows for a member of ``chat``, if they wrote there since it started."""
        channel, _, chat_uid = chat.partition(" ")
        known = _etm_chats().get((channel, chat_uid))
        members = known.members if known else ()
        return next((m.long_name for m in members if m.uid == uid and _known(m.long_name, uid)), None)

    @staticmethod
    def _nearby(
        places: list[tuple[str, str | None, datetime.datetime]], running: Running
    ) -> dict[tuple[str, str | None, datetime.datetime], str]:
        """For each place, a (chat, uid, time), the member's name in the last merged message before it with a part of
        theirs, else in the first one after it, among NAME_REACH rows each way. One query for all places."""
        values = [
            (n, chat, f" {uid} {chat.partition(' ')[2]}".encode(), at) for n, (chat, uid, at) in enumerate(places)
        ]
        wanted = ValuesList(values, alias="wanted")
        # PostgreSQL and SQLite both name the columns of a VALUES list like this.
        number, chat, author, time = (getattr(wanted.c, f"column{n}") for n in (1, 2, 3, 4))

        def nearest(side: object, order: Callable[[object], object]) -> Select:
            rows = MsgLog.select(MsgLog.time, MsgLog.pickle).where(MsgLog.slave_origin_uid == chat, side)
            rows = rows.order_by(order(MsgLog.time)).limit(NAME_REACH).alias("near")
            theirs = _pickled(author, rows.c.pickle) & _pickled(b"aggregate", rows.c.pickle)
            return Select([rows], [rows.c.pickle]).where(theirs).order_by(order(rows.c.time)).limit(1)

        merged = fn.COALESCE(nearest(MsgLog.time <= time, Desc), nearest(MsgLog.time > time, Asc))
        query = Select([wanted], [number, merged]).tuples().bind(database)
        with connection_scope(database):
            found = running.rows(query, NAME_TIME) or []
        names: dict[tuple[str, str | None, datetime.datetime], str] = {}
        for n, raw in found:
            chat, uid, _ = places[n]
            for child in pickle.loads(bytes(raw))["aggregate"]["children"] if raw else ():
                name = _known(child.get("author_name"), uid)
                if name and member_uid(child["author_uid"]) == uid:
                    names[places[n]] = name
        return names

    def _link(self, messages: list[Message], running: Running | None = None) -> None:
        """Put the message's id in each ``reply_to`` that is still a (chat, slave message id), or None if no list has
        that message or the query takes longer than NAME_TIME, and give a message with the link of a QQ Zone post, as a
        card that shares one has, the id of the mirror's message as ``shared_post``, if there is one. One query for
        all."""
        links: list[tuple[Message, Literal["reply_to", "shared_post"], tuple[str, str]]] = [
            (m, "reply_to", m["reply_to"]) for m in messages if isinstance(m["reply_to"], tuple)
        ]
        links += [(m, "shared_post", post) for m in messages if (post := qzone.shared(m["text"]))]
        if not links:
            return
        chats, ids = zip(*{key for _, _, key in links})
        single, part = (
            table.select(table.master_msg_id).where(table.slave_origin_uid.in_(chats), table.slave_message_id.in_(ids))
            for table in (MsgLog, MsgLogMember)
        )
        rows = MsgLog.select().where(MsgLog.master_msg_id.in_(single | part), self._scope(), _not_echo())
        with connection_scope(database):
            holders = (running or Running()).rows(rows.limit(MAX_SCAN), NAME_TIME) or []
        shown: dict[
            tuple[str, str], list[tuple[datetime.datetime, str]]
        ] = {}  # the times and ids of the messages in the lists, by what links have
        for row in holders:
            for n, child in enumerate(row.aggregate["children"] if row.aggregate else (), 1):
                if child["status"] == "active":
                    place = child["received_time"], f"{row.master_msg_id}#{n}"
                    shown.setdefault((child["origin_uid"], child["source_id"]), []).append(place)
            if not row.aggregate:
                key = row.slave_origin_uid, row.slave_message_id
                shown.setdefault(key, []).append((row.time, row.master_msg_id))
        for message, field, key in links:
            at = self._utc(message["time"])
            places = shown.get(key, [])
            # Of several with this id the last one before the message; one that was sent again can be after it.
            nearest = min(places, key=lambda place: (place[0] > at, abs(place[0] - at)), default=(None, None))
            if nearest[1] or field == "reply_to":
                message[field] = nearest[1]

    # ---- lookups

    def row(self, row_id: str) -> MsgLog | None:
        return find_row(row_id, self._scope())

    def _position(self, chats: list[str] | None, ref: str | None, later: bool, notes: list[str]) -> Place | None:
        """A before value (or after, if ``later``) as (time, master_msg_id or None, n or None, border or None), or None:
        a place in the order of the rows, and the time each message itself must be before (after). A message id is only
        a place; if ``chats`` are given and it is of another readable chat, it counts as its time, and ``notes`` gets a
        line that says so. For a time the place is AGGREGATE_SPAN beyond it. A cursor can have both, but in the other
        direction than its call's it is only a place."""
        if ref is None:
            return None
        ref, border = ref.strip(), None
        cursor = CURSOR.fullmatch(ref)
        if cursor:
            ref = cursor[1]
            if cursor[2] == ("after" if later else "before"):
                border = self._utc(cursor[3])
        if MESSAGE_ID.fullmatch(ref):
            row_id, n = parse_message_id(ref)
            row = self.row(row_id)
            if row is None:
                place = f" in {chats[0]}" if chats and len(chats) == 1 else " in this topic group" if chats else ""
                raise ValueError(f"No message {ref}{place}")
            if not chats or row.slave_origin_uid in chats:
                return row.time, row.master_msg_id, n, border
            time = next((received for received, part, _ in self._expand(row, {}) if part == n), row.time)
            notes.append(f"{ref} is a message of {row.slave_origin_uid}, so only its time counts: {self._out(time)}")
        else:
            time = self._utc(ref)
            if cursor:
                return time, None, None, border
        return time - AGGREGATE_SPAN if later else time + AGGREGATE_SPAN, None, None, time

    def _how_far(self, edge: Edge, begin: Edge, border: datetime.datetime | None, later: bool) -> str:
        """The start of ``incomplete``, for a call that read from the place ``begin`` to ``edge`` for messages before
        the time ``border``, or after it if ``later``."""
        if edge == begin:
            return "The database is busy, so no more messages were searched. In a few minutes, call again"
        time = (max if later else min)(edge[0], border or edge[0])
        to, more = ("up to", "newer") if later else ("back to", "older")
        return f"Only messages {to} {self._out(time)} were searched; {more} ones may match too. Call again"

    def _sender(self, who: str | None, chats: list[str] | None, running: Running) -> str | None:
        """The sender for _matches: a name becomes the uid of the one person it fits, all else stays as it is. It fits
        those with exactly this name, or if there are none, those with it as a part of theirs, among the members ETM has
        in memory, the posters of the QQ Zone mirror and the authors of merged messages: in one chat those of the last 30
        days, else of the last 7."""
        who = (who or "").strip()
        if not who or who in ("me", "others") or UID.fullmatch(who):
            return who or None
        # In a private chat the other's uid is the chat's, which WeChat's own accounts have as a word: weixin.
        if any(chat.partition(" ")[2] == who for chat in chats or self._logged()):
            return who
        days = WINDOW if chats and len(chats) == 1 else RECENT
        # The text of a merged message has its authors' names as headings.
        merged = MsgLog.text.contains(who) & _pickled(b"aggregate")
        query = MsgLog.select(MsgLog.pickle).where(MsgLog.time >= _now() - days, self._within(chats), merged)
        rows = running.rows(query.order_by(MsgLog.time.desc()).limit(SENDER_ROWS), NAME_TIME)
        if rows is None:
            raise ValueError("The database is busy: give the uid as from, or try again in a few minutes")
        seen: list[tuple[str, str | None]] = [(SELF, "我")]
        scope = set(chats or self.chats)
        for key, chat in list(_etm_chats().items()):
            if "*" in scope or " ".join(key) in scope:
                seen += [(member.uid, member.long_name) for member in chat.members]
        for row in rows:
            children = (row.aggregate or {}).get("children", [])
            seen += [(member_uid(child["author_uid"]), child.get("author_name")) for child in children]
        if self._mirrored(chats):
            posters = qzone.names().items()
            seen += [(chat.partition(" ")[2], name) for chat, name in posters if "*" in scope or chat in scope]
        if any(uid == who for uid, _ in seen):
            return who
        for fits in (str.__eq__, str.__contains__):
            people: dict[str, str] = {}  # each with the latest name that fits, those seen last first
            for uid, name in seen:
                if (known := _known(name, uid)) and fits(known.casefold(), who.casefold()):
                    people.setdefault(uid, known)
            if len(people) == 1:
                return next(iter(people))
            if people:
                shown = ", ".join(f"{uid} {name}" for uid, name in list(people.items())[:PEOPLE_SHOWN])
                more = f" and {len(people) - PEOPLE_SHOWN} more" if len(people) > PEOPLE_SHOWN else ""
                raise ValueError(f"{who!r} fits several people, give the uid of one as from: {shown}{more}")
        raise ValueError(f"Nobody called {who!r} was seen here in the last {days.days} days; give the uid as from")

    def _by_slave_id(self, slave_id: str, chat: str | None) -> list[tuple[MsgLog, int | None]]:
        """Rows holding a slave message id: as a single row, or as an aggregate child (in msglogmember). The two are
        separate queries, each on ETM's (chat, slave message id) index of its table; joined by OR, PostgreSQL scans
        the whole msglog. Without a chat only rows of the last 30 days are read."""
        member = MsgLogMember.select(MsgLogMember.master_msg_id).where(MsgLogMember.slave_message_id == slave_id)
        if chat:
            member = member.where(MsgLogMember.slave_origin_uid == chat)
            bound = MsgLog.slave_origin_uid == chat
        else:
            bound = self._scope() & (MsgLog.time >= _now() - WINDOW)
        hits: dict[str, tuple[MsgLog, int | None]] = {}
        for found in (MsgLog.slave_message_id == slave_id, MsgLog.master_msg_id.in_(member.limit(20))):
            for row in MsgLog.select().where(found, bound, _not_echo()).limit(20):
                children = (row.aggregate or {}).get("children", [])
                n = next((i for i, c in enumerate(children, 1) if c["source_id"] == slave_id), None)
                hits.setdefault(row.master_msg_id, (row, n))
        return list(hits.values())[:20]

    def _by_time(self, moment: datetime.datetime, chat: str | None) -> list[tuple[MsgLog, datetime.datetime]]:
        """The row nearest to a time in ``chat`` (within a day), or without a chat the nearest row of each chat with a
        message within 10 minutes of it."""
        reach = datetime.timedelta(days=1) if chat else NEAR
        where = [_not_echo(), MsgLog.slave_origin_uid == chat if chat else self._scope()]
        rows = list(
            MsgLog.select()
            .where(*where, MsgLog.time <= moment, MsgLog.time >= moment - reach)
            .order_by(MsgLog.time.desc())
            .limit(1 if chat else BATCH)
        ) + list(
            MsgLog.select()
            .where(*where, MsgLog.time > moment, MsgLog.time <= moment + reach)
            .order_by(MsgLog.time)
            .limit(1 if chat else BATCH)
        )
        nearest: dict[str, MsgLog] = {}
        for row in sorted(rows, key=lambda r: abs(r.time - moment)):
            nearest.setdefault(row.slave_origin_uid, row)
        return [(row, moment) for row in nearest.values()]

    # ---- chats, scope and time

    def _scope(self, column: Node = MsgLog.slave_origin_uid):
        return column.is_null(False) if "*" in self.chats else column.in_(self.chats)

    def _within(self, chats: list[str] | None):
        """Rows of ``chats``, which are readable, or if None of every readable chat."""
        return self._scope() if chats is None else MsgLog.slave_origin_uid.in_(chats)

    def _readable(self, chat: str) -> str:
        """The id of a chat given by its id, by its topic's link, or by the id without the channel or also without the
        kind, as in group_<number>, if one readable chat has it."""
        chat = chat.strip()
        link = TOPIC_LINK.fullmatch(chat)
        if link:
            in_topic = (TopicAssoc.topic_chat_id == f"-100{link[1]}") & (TopicAssoc.message_thread_id == link[2])
            with connection_scope(database):
                topic = TopicAssoc.get_or_none(in_topic, self._scope(TopicAssoc.slave_uid))
            if topic is None:
                raise ValueError(f"No chat has the topic {chat}")
            return topic.slave_uid
        known = self._known_chats(chat) if "*" in self.chats else self.chats
        if chat in known:
            return chat
        uids = {other: other.partition(" ")[2] for other in known}
        fits = sorted(other for other, uid in uids.items() if chat and chat in (uid, uid.partition("_")[2]))
        if len(fits) > 1:
            raise ValueError(f"{chat!r} fits several chats: {', '.join(fits)}")
        if not fits:
            why = f"No chat {chat!r}; list_chats has the ids" if "*" in self.chats else f"Chat {chat!r} is not readable"
            raise ValueError(why)
        return fits[0]

    def _known_chats(self, chat: str) -> set[str]:
        """``chat`` alone if it has messages, else all chats that have messages, a name or a topic or are in ETM's
        memory."""
        with connection_scope(database):
            # In the order of the index: without one PostgreSQL may read the table until it meets a row of the chat.
            if MsgLog.select().where(MsgLog.slave_origin_uid == chat).order_by(MsgLog.time.desc()).exists():
                return {chat}
            named = SlaveChatInfo.select(SlaveChatInfo.slave_channel_id, SlaveChatInfo.slave_chat_uid)
            named = named.where(SlaveChatInfo.slave_chat_group_id.is_null()).limit(10000)
            topics = [topic.slave_uid for topic in self._topics(None)]
            return {*self._logged(), *map(self._chat_id, named), *topics, *map(" ".join, list(_etm_chats()))}

    def _chats(self, chats: list[str], topic_group: str | None) -> list[str] | None:
        """The ids of the chats a call is about: ``chats``, which must be in ``topic_group`` if both are given, or all
        of the group's; None if neither is given."""
        chats = [self._readable(chat) for chat in chats]
        if not topic_group:
            return chats or None
        members = [topic.slave_uid for topic in self._topics(topic_group)]
        for chat in chats:
            if chat not in members:
                raise ValueError(f"Chat {chat!r} has no topic in {topic_group}")
        return chats or members

    def _topics(self, topic_group: str | None) -> list[TopicAssoc]:
        """The topics of the readable chats, in ``topic_group`` if given."""
        query = TopicAssoc.select().where(self._scope(TopicAssoc.slave_uid)).order_by(TopicAssoc.id).limit(10000)
        topics = list(query.where(TopicAssoc.topic_chat_id == topic_group) if topic_group else query)
        if topic_group and not topics:
            raise ValueError(f"No topic group {topic_group!r}")
        return topics

    def _logged(self) -> list[str]:
        """The readable chats that have messages. Each step looks up the next chat id in the index; DISTINCT would
        read the whole log."""
        row = MsgLog.alias()
        first = MsgLog.select(fn.MIN(MsgLog.slave_origin_uid).alias("chat")).cte("logged", recursive=True)
        following = row.select(fn.MIN(row.slave_origin_uid)).where(row.slave_origin_uid > first.c.chat)
        logged = first.union_all(Select([first], [following]).where(first.c.chat.is_null(False)))
        chats = logged.select_from(logged.c.chat).where(self._scope(logged.c.chat), logged.c.chat.is_null(False))
        return [chat for (chat,) in chats.limit(10000).tuples().execute(database)]

    def _ask_titles(self, groups: set[str]) -> None:
        """Get the titles not known yet, one Telegram call each, for at most TITLES_WAIT seconds. A call still running
        then goes on and keeps its title for the next time. Call this without a database connection."""

        def ask(group: str) -> None:
            try:
                master = cast("TelegramChannel", coordinator.master)
                self.titles[group] = master.bot_manager.get_chat_info(int(group)).title
            except (BadRequest, Forbidden):  # the bot is not in that group: asking again is no use
                self.titles[group] = None
            except Exception as error:  # noqa: BLE001 - Telegram does not answer: the next call asks again
                log.warning("MCP bridge: title of a topic group not available (%s)", type(error).__name__)

        pool = ThreadPoolExecutor(8)
        wait([pool.submit(ask, group) for group in groups - self.titles.keys()], timeout=TITLES_WAIT)
        pool.shutdown(wait=False, cancel_futures=True)

    @staticmethod
    def _chat_id(info: SlaveChatInfo) -> str:
        return f"{info.slave_channel_id} {info.slave_chat_uid}"

    def _chat(self, chat: str, info: SlaveChatInfo | None, last: datetime.datetime | None, count: int) -> ChatEntry:
        return {
            "chat": chat,
            "name": info and info.slave_chat_name,
            "alias": info and info.slave_chat_alias,
            "type": info and info.slave_chat_type.lower(),
            "last_message_time": self._out(last) if last else None,
            "messages_since": count,
        }

    def _out(self, time: datetime.datetime) -> str:
        return time.replace(tzinfo=datetime.timezone.utc).astimezone(self.tz).isoformat(timespec="seconds")

    def _utc(self, value: str) -> datetime.datetime:
        """A time the agent gave (ISO 8601, "2026-12-16 21:30", "昨天 21:30", "今天 21:30" or "21:30"; without an
        offset in the configured time zone) as naive UTC."""
        text = value.strip()
        day = None
        today = datetime.datetime.now(self.tz).date()
        for word, back in (("昨天", 1), ("今天", 0)):
            if text.startswith(word):
                day, text = today - datetime.timedelta(days=back), text[len(word) :].strip()
        try:
            if CLOCK.fullmatch(text):
                clock = datetime.datetime.strptime(text, "%H:%M:%S" if text.count(":") == 2 else "%H:%M").time()
                moment = datetime.datetime.combine(day or today, clock)
            elif day is None and ISO_DAY.match(text):
                moment = datetime.datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
            else:
                raise ValueError
        except ValueError:
            raise ValueError(f"Not a time: {value!r}") from None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=self.tz)
        return moment.astimezone(datetime.timezone.utc).replace(tzinfo=None)
