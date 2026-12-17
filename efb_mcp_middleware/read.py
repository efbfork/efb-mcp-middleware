"""Read bridged chats and messages from ETM's tables as plain dicts.

Every query goes through ETM's own models and connection, has a LIMIT, and is bounded in time or by an index key.
Times in ETM's tables are naive UTC; times given to and returned from here are in the configured time zone.
"""

from __future__ import annotations

import datetime
import pickle
import re
from zoneinfo import ZoneInfo

from efb_telegram_master.db import MsgLog, MsgLogMember, SlaveChatInfo, database
from efb_telegram_master.db_runtime import connection_scope
from peewee import SQL, fn
from peewee import Tuple as Key

MASTER = "blueset.telegram"
SELF = "__self__"
BATCH = 200  # rows per query
MAX_SCAN = 2000  # rows one call reads at most
WINDOW = datetime.timedelta(days=30)  # the longest time range one call reads
RECENT = datetime.timedelta(days=7)  # default range of search, list_chats activity and get_chat members
NEAR = datetime.timedelta(minutes=10)  # locate by time without a chat looks this far either side
# ETM keeps appending children to an aggregate while they arrive within its idle window, so an aggregate grows long
# after its row's time (the longest seen spanned 1.8 h); get_updates re-reads rows this far behind its cursor.
AGGREGATE_SPAN = datetime.timedelta(hours=2)
# A row is saved once Telegram confirms it, stamped with the time its first source arrived, so it can show up a little
# after newer rows; get_updates returns only what arrived at least this long ago.
SETTLE = datetime.timedelta(seconds=60)
UPDATES_MAX = 1000  # new rows per get_updates call
UPDATES_PAGE = 100  # messages one get_updates call returns, more only for messages that share the last one's time
LOOKBACK_MAX = 5000  # rows re-read behind the cursor per get_updates call
MESSAGE_ID = re.compile(r"(-?\d+\.\d+)(?:#(\d+))?")
TME_LINK = re.compile(r"(?:https?://)?t\.me/c/(\d+)/(?:\d+/)?(\d+)")
CLOCK = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?")
ISO_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")  # not "20261217": Python 3.11+ reads it as a date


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


def member_uid(member: str | None) -> str | None:
    """The member's own id: the second of ``<channel> <uid> <chat_uid>``."""
    return member.split(" ")[1] if member and " " in member else member


def find_row(row_id: str, scope=None) -> MsgLog | None:
    """The row whose master_msg_id (preferred) or master_msg_id_alt is ``row_id``, within ``scope`` (a where clause) if given."""
    where = (MsgLog.master_msg_id == row_id) | (MsgLog.master_msg_id_alt == row_id)
    query = MsgLog.select().where(where).order_by((MsgLog.master_msg_id == row_id).desc())
    return (query if scope is None else query.where(scope)).limit(1).first()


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


def _matches(message: dict, sender: str | None) -> bool:
    who = message["from"]
    if sender in ("me", "others"):
        return who["me"] == (sender == "me")
    return sender is None or who["uid"] == sender


def _beyond(time: datetime.datetime, row_id: str | None, later: bool):
    """Rows strictly after (or before) a time, or a row's place in (time, master_msg_id) order."""
    if row_id is None:
        return MsgLog.time > time if later else MsgLog.time < time
    key, at = Key(MsgLog.time, MsgLog.master_msg_id), Key(time, row_id)
    return key > at if later else key < at


class Reader:
    def __init__(self, timezone: str = "Asia/Shanghai", chats: list[str] | tuple[str, ...] = ("*",)):
        self.tz = ZoneInfo(timezone)
        self.chats = list(chats)

    # ---- tools

    def list_chats(self, query=None, type=None, active_since=None, limit=50) -> dict:
        """Chats with their last message time and the number of Telegram messages (an aggregate counts once) since
        ``active_since`` (default: the last 7 days). With ``active_since`` only chats active since then."""
        since = self._utc(active_since) if active_since else _now() - RECENT
        with connection_scope(database):
            activity = {
                row.slave_origin_uid: (row.last, row.count)
                for row in MsgLog.select(
                    MsgLog.slave_origin_uid, fn.MAX(MsgLog.time).alias("last"), fn.COUNT(SQL("*")).alias("count")
                )
                .where(MsgLog.time >= since, self._scope())
                .group_by(MsgLog.slave_origin_uid)
                .limit(10000)
            }
            chat_id = SlaveChatInfo.slave_channel_id.concat(" ").concat(SlaveChatInfo.slave_chat_uid)
            clauses = [SlaveChatInfo.slave_chat_group_id.is_null(), self._scope(chat_id)]
            if query:
                name = fn.COALESCE(SlaveChatInfo.slave_chat_alias, "").concat(" ").concat(SlaveChatInfo.slave_chat_name)
                clauses.append(name.concat(" ").concat(chat_id).contains(query))
            if type:
                clauses.append(fn.LOWER(SlaveChatInfo.slave_chat_type) == type.lower())
            if active_since:
                clauses.append(chat_id.in_(list(activity)))
            infos = list(SlaveChatInfo.select().where(*clauses).limit(10000))
        chats = [self._chat(info, *activity.get(self._chat_id(info), (None, 0))) for info in infos]
        epoch = datetime.datetime.min
        chats.sort(key=lambda c: (activity.get(c["chat"], (epoch,))[0] or epoch, c["chat"]), reverse=True)
        return {"chats": chats[:limit], "since": self._out(since)}

    def get_chat(self, chat: str) -> dict:
        """The chat and the members seen in its messages of the last 7 days (no slave is asked)."""
        self._readable(chat)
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
        names: dict = {}
        found = [item for row in rows for item in self._expand(row, names)]
        self._name([message for _, _, message in found], names)
        members: dict[str, dict] = {}
        for _, _, message in sorted(found, key=lambda item: item[0]):
            members[message["from"]["uid"]] = {**message["from"], "last_seen": message["time"]}
        result = self._chat(info, rows[0].time if rows else None, len(rows)) if info else {"chat": chat}
        result["members"] = sorted(members.values(), key=lambda m: m["last_seen"], reverse=True)
        result["members_seen_since"] = self._out(since)
        return result

    def get_messages(self, chat: str, before=None, after=None, from_=None, limit=50) -> dict:
        """Messages of ``chat`` in time order: the newest ``limit``, or those before/after a time or message id.
        ``from_`` is "me", "others" or a member uid. While ``has_more``, pass ``cursor`` again as ``before`` (if
        this call had no ``after``) or as ``after`` to get the next page. One call reads at most 30 days."""
        self._readable(chat)
        with connection_scope(database):
            low, high = self._position(chat, after), self._position(chat, before)
            descending = after is None
            start, end = (high, low) if descending else (low, high)
            boundary = (start[0] if start else _now()) + (-WINDOW if descending else WINDOW)
            clauses = [MsgLog.slave_origin_uid == chat, _not_echo()]
            window = MsgLog.time >= boundary if descending else MsgLog.time <= boundary
            if start:
                clauses.append(_beyond(start[0], start[1], later=not descending))
            if end:
                clauses.append(_beyond(end[0], end[1], later=descending))
            order = (MsgLog.time, MsgLog.master_msg_id)
            if descending:
                order = (MsgLog.time.desc(), MsgLog.master_msg_id.desc())
            names: dict = {}
            found: list[dict] = []

            def take(row, *edges):
                """Add the row's messages in scan order, only children past each (anchor row, n) edge."""
                items = self._expand(row, names)
                for edge, past_start in edges:
                    if edge and edge[1] == row.master_msg_id and edge[2]:
                        later = past_start != descending  # keep the children numbered above the anchor's
                        items = [item for item in items if (item[1] > edge[2] if later else item[1] < edge[2])]
                for _, _, message in reversed(items) if descending else items:
                    if _matches(message, from_):
                        found.append(message)

            if start and start[2]:
                take(self.row(start[1]), (start, True), (end, False))
            scanned, last, exhausted = 0, None, False
            while len(found) <= limit and scanned < MAX_SCAN:
                query = MsgLog.select().where(*clauses, window)
                if last is not None:
                    query = query.where(_beyond(last.time, last.master_msg_id, later=not descending))
                batch = list(query.order_by(*order).limit(BATCH))
                scanned += len(batch)
                for last in batch:
                    take(last)
                    if len(found) > limit:
                        break
                if len(batch) < BATCH:
                    exhausted = True
                    break
            # An end anchor (there is one only when paging forward) gives its children before #n last, and only once
            # the 30 days reach its row; until then the next page starts from the window's edge.
            end_children = end and end[2] and (not start or end[1] != start[1])
            end_beyond = end_children and end[0] > boundary
            if exhausted and len(found) <= limit and end_children and not end_beyond:
                take(self.row(end[1]), (end, False))
            cursor = None
            if len(found) > limit:
                cursor = found[limit - 1]["id"]
            elif not exhausted:
                cursor = last.master_msg_id
            else:
                # The 30 days ran out short of a page: point past them if the chat has older (newer) rows.
                past = MsgLog.time < boundary if descending else MsgLog.time > boundary
                rest = MsgLog.select(MsgLog.master_msg_id).where(*clauses, past).limit(1)
                if (descending or boundary < _now()) and ((end_beyond and end[2] > 1) or rest.exists()):
                    cursor = _cursor(boundary)
        page = found[:limit]
        self._name(page, names)
        return {"messages": page[::-1] if descending else page, "has_more": cursor is not None, "cursor": cursor}

    def search_messages(self, query: str, chat=None, from_=None, since=None, until=None, limit=30) -> dict:
        """Messages containing ``query`` (case ignored), newest first, in ``since``..``until`` (default: the last 7
        days; at most 30 days). ``until`` is a time or a message id; while ``has_more``, pass ``cursor`` as ``until``
        with the same ``since`` to get the next page."""
        if not query.strip():
            raise ValueError("Empty query")
        if chat:
            self._readable(chat)
        needle = query.lower()
        names: dict = {}
        found: list[dict] = []

        def take(row, below=None):
            """Add the row's hits newest first, only the children numbered below ``below`` if given."""
            # An aggregate's text keeps removed children: a hit counts only in an active child's own text.
            for _, n, message in reversed(self._expand(row, names)):
                if (below is None or n < below) and needle in message["text"].lower() and _matches(message, from_):
                    found.append(message)

        with connection_scope(database):
            end, anchor, below = self._position(chat, until) or (_now(), None, None)
            start = self._utc(since) if since else end - RECENT
            if end - start > WINDOW:
                raise ValueError("Search at most 30 days at a time")
            clauses = [MsgLog.time >= start, _beyond(end, anchor, later=False), MsgLog.text.contains(query)]
            clauses += [_not_echo(), MsgLog.slave_origin_uid == chat if chat else self._scope()]
            if below and end >= start:
                take(self.row(anchor), below)
            scanned, last, exhausted = 0, None, False
            while len(found) <= limit and scanned < MAX_SCAN:
                select = MsgLog.select().where(*clauses)
                if last is not None:
                    select = select.where(_beyond(last.time, last.master_msg_id, later=False))
                batch = list(select.order_by(MsgLog.time.desc(), MsgLog.master_msg_id.desc()).limit(BATCH))
                scanned += len(batch)
                for last in batch:
                    take(last)
                if len(batch) < BATCH:
                    exhausted = True
                    break
        self._name(found, names)
        cursor = found[limit - 1]["id"] if len(found) > limit else None if exhausted else last.master_msg_id
        return {
            "messages": found[:limit],
            "has_more": cursor is not None,
            "cursor": cursor,
            "since": self._out(start),
            "until": self._out(end),
        }

    def locate(self, ref: str, chat=None, context=10) -> dict:
        """Find a message by Telegram link, master_msg_id (or its alt, optionally with #n), time, or slave message
        id (without ``chat``: of the last 30 days), and return it with ``context`` messages either side. Several matches in different chats come back as
        ``candidates`` for the agent to choose from; nothing found is an empty ``candidates``."""
        if chat:
            self._readable(chat)
        ref = ref.strip()
        link = TME_LINK.search(ref)
        if link:
            ref = f"-100{link[1]}.{link[2]}"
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
            names: dict = {}
            picked = []
            for row, n in hits:
                items = self._expand(row, names)
                if isinstance(n, datetime.datetime):  # by time: the child that arrived nearest to it
                    items = sorted(items, key=lambda item: abs(item[0] - n))[:1]
                elif n is not None:
                    items = [item for item in items if item[1] == n]
                picked += [message for _, _, message in items[:1]]
        self._name(picked, names)
        if len(picked) != 1:
            return {"candidates": picked}
        message = picked[0]
        return {
            "message": message,
            "before": self.get_messages(message["chat"], before=message["id"], limit=context)["messages"],
            "after": self.get_messages(message["chat"], after=message["id"], limit=context)["messages"],
        }

    def get_updates(self, since: str, chats=None) -> dict:
        """Messages that arrived after ``since`` (a cursor from an earlier call, or a time), including children
        appended later to an aggregate, in arrival order, with the cursor for the next call. A call returns about
        UPDATES_PAGE messages; while has_more, call again with the cursor. Messages show up here 60 s after they
        arrive."""
        cursor = self._utc(since)
        now = _now()
        if cursor < now - WINDOW:
            raise ValueError("since is more than 30 days ago; use get_messages")
        for chat in chats or []:
            self._readable(chat)
        settled = now - SETTLE
        scope = MsgLog.slave_origin_uid.in_(chats) if chats else self._scope()
        with connection_scope(database):
            new = list(
                MsgLog.select()
                .where(MsgLog.time > cursor, MsgLog.time <= settled, scope, _not_echo())
                .order_by(MsgLog.time, MsgLog.master_msg_id)
                .limit(UPDATES_MAX)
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
        names: dict = {}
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
        self._name([message for _, message in found], names)
        last = until if more else found[-1][0] if found else cursor
        return {
            "cursor": _cursor(last),
            "has_more": more,
            "messages": [message for _, message in found],
        }

    # ---- rows to messages

    def _expand(self, row: MsgLog, names: dict) -> list[tuple[datetime.datetime, int, dict]]:
        """The row's messages as (arrival time, n, message): each active child of an aggregate as ``<id>#n``, else
        the row itself with n = 0. Records the author names aggregate children carry in ``names``."""
        misc = pickle.loads(bytes(row.pickle)) if row.pickle else {}
        aggregate = misc.get("aggregate")
        chat = row.slave_origin_uid
        if not aggregate:
            uid = member_uid(row.slave_member_uid)
            sender = {"uid": uid, "name": "我" if uid == SELF else None, "me": uid == SELF}
            if misc.get("telegram_sender_name"):
                sender["telegram_sender_name"] = misc["telegram_sender_name"]
            text = row.text or ""
            card = misc.get("attributes")  # one MessageAttribute; only a link card has a URL
            if getattr(card, "url", None):
                text += f"\n[{getattr(card, 'title', '') or ''}] {card.url}"
            message = self._message(row.master_msg_id, row, row.time, sender, row.msg_type, text, misc.get("target"))
            return [(row.time, 0, message)]
        encoded = aggregate["confirmed_text"].encode("utf-16-le")
        spans = {(r["origin_uid"], r["source_id"]): r for r in aggregate["confirmed_ranges"]}
        items = []
        for n, child in enumerate(aggregate["children"], 1):
            uid = member_uid(child["author_uid"])
            if child.get("author_name"):
                names[chat, uid] = child["author_name"]
            span = spans.get((child["origin_uid"], child["source_id"]))
            if child["status"] != "active" or span is None:
                continue
            # A child's text reads "Name: HH:MM\n" (in ETM's display time zone), then its body.
            text = encoded[span["start"] * 2 : span["end"] * 2].decode("utf-16-le").partition("\n")[2]
            me = uid == SELF
            sender = {"uid": uid, "name": "我" if me else child.get("author_name") or uid, "me": me}
            photo = n == 1 and row.file_id  # a photo's caption aggregate: the photo is the first child's
            kind = row.msg_type if photo else "Text"
            message = self._message(f"{row.master_msg_id}#{n}", row, child["received_time"], sender, kind, text, None)
            message["media"] = bool(photo)
            items.append((child["received_time"], n, message))
        return items

    def _message(self, message_id, row, time, sender, kind, text, reply_to) -> dict:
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
    def _name(messages: list[dict], names: dict) -> None:
        """Name the authors of single rows from the aggregate children seen in the same call, else by uid."""
        for message in messages:
            sender = message["from"]
            if sender["name"] is None:
                sender["name"] = names.get((message["chat"], sender["uid"])) or sender["uid"]

    # ---- lookups

    def row(self, row_id: str) -> MsgLog | None:
        return find_row(row_id, self._scope())

    def _position(self, chat: str | None, ref):
        """A before/after value as (time, master_msg_id or None, n or None), or None. A message id must be of
        ``chat`` if given, else of a readable chat."""
        if ref is None:
            return None
        if MESSAGE_ID.fullmatch(ref.strip()):
            row_id, n = parse_message_id(ref)
            row = self.row(row_id)
            if row is None or chat and row.slave_origin_uid != chat:
                raise ValueError(f"No message {ref} in {chat}" if chat else f"No message {ref}")
            return row.time, row.master_msg_id, n
        return self._utc(ref), None, None

    def _by_slave_id(self, slave_id: str, chat) -> list[tuple[MsgLog, int | None]]:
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

    def _by_time(self, moment: datetime.datetime, chat) -> list[tuple[MsgLog, datetime.datetime]]:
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

    def _scope(self, column=MsgLog.slave_origin_uid):
        return column.is_null(False) if "*" in self.chats else column.in_(self.chats)

    def _readable(self, chat: str) -> None:
        if "*" not in self.chats and chat not in self.chats:
            raise ValueError(f"Chat {chat!r} is not readable")

    @staticmethod
    def _chat_id(info: SlaveChatInfo) -> str:
        return f"{info.slave_channel_id} {info.slave_chat_uid}"

    def _chat(self, info: SlaveChatInfo, last, count) -> dict:
        return {
            "chat": self._chat_id(info),
            "name": info.slave_chat_name,
            "alias": info.slave_chat_alias,
            "type": info.slave_chat_type.lower(),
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
