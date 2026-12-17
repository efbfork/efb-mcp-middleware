"""The read layer against ETM's own models on SQLite."""

import datetime
import itertools
import pickle
from zoneinfo import ZoneInfo

import pytest
from efb_telegram_master.db import MsgLog, MsgLogMember, SlaveChatInfo, database
from ehforwarderbot.message import LinkAttribute
from peewee import SqliteDatabase

from efb_mcp_middleware import read
from efb_mcp_middleware.read import Reader, parse_message_id

QQ = "milkice.qq group_1"
WX = "blueset.wechat friend_2"
TG = "-1001234567890"
SHANGHAI = ZoneInfo("Asia/Shanghai")
ids = itertools.count(100)


def now():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def yesterday(hour, minute):
    """Yesterday in Shanghai at hour:minute, as the naive UTC msglog stores."""
    day = datetime.datetime.now(SHANGHAI).date() - datetime.timedelta(days=1)
    local = datetime.datetime.combine(day, datetime.time(hour, minute), SHANGHAI)
    return local.astimezone(datetime.timezone.utc).replace(tzinfo=None)


@pytest.fixture
def reader(tmp_path):
    database.initialize(SqliteDatabase(str(tmp_path / "tgdata.db")))
    database.create_tables([MsgLog, MsgLogMember, SlaveChatInfo])
    for channel, uid, name, kind in (
        ("milkice.qq", "group_1", "爬山群", "Group"),
        ("blueset.wechat", "friend_2", "老王", "Private"),
    ):
        SlaveChatInfo.create(
            slave_channel_id=channel,
            slave_channel_emoji="Q",
            slave_chat_uid=uid,
            slave_chat_name=name,
            slave_chat_type=kind,
        )
    yield Reader()
    database.close()


def add(chat, at, text="", who="10001", sent_to="blueset.telegram", slave_id=None, misc=None, file_id=None, alt=None):
    master_id = f"{TG}.{next(ids)}"
    channel, chat_uid = chat.split(" ")
    MsgLog.create(
        master_msg_id=master_id,
        master_msg_id_alt=alt,
        slave_message_id=slave_id or f"s{master_id}",
        text=text,
        slave_origin_uid=chat,
        slave_member_uid=f"{channel} {who} {chat_uid}",
        media_type="Photo" if file_id else "Text",
        file_id=file_id,
        msg_type="Image" if file_id else "Text",
        pickle=misc and pickle.dumps(misc),
        sent_to=sent_to,
        time=at,
    )
    return master_id


def child(chat, uid, name, body, at, source_id, status="active"):
    channel, chat_uid = chat.split(" ")
    author = f"{channel} {uid} {chat_uid}"
    return {
        "origin_uid": chat,
        "source_id": source_id,
        "author_uid": author,
        "author_name": name,
        "body": body,
        "received_time": at,
        "source_time": None,
        "status": status,
        "reply": None,
    }


def aggregate(chat, children, master_id=None):
    """Save an aggregate the way ETM does: each child's "Name: HH:MM\\nbody" joined by blank lines, UTF-16 ranges."""
    parts, ranges, offset = [], [], 0
    for c in children:
        visible = f"{c['author_name']}: {c['received_time']:%H:%M}\n{c['body']}"
        size = len(visible.encode("utf-16-le")) // 2
        ranges.append({"origin_uid": chat, "source_id": c["source_id"], "start": offset, "end": offset + size})
        offset += size + 2
        parts.append(visible)
    payload = {
        "format_version": 1,
        "revision": 1,
        "children": children,
        "confirmed_text": "\n\n".join(parts),
        "confirmed_ranges": ranges,
    }
    if master_id is None:
        first = children[0]
        master_id = add(chat, first["received_time"], who=first["author_uid"].split()[1], slave_id=first["source_id"])
    MsgLog.update(text=payload["confirmed_text"], pickle=pickle.dumps({"aggregate": payload})).where(
        MsgLog.master_msg_id == master_id
    ).execute()
    for c in children:
        MsgLogMember.insert(
            master_msg_id=master_id, slave_origin_uid=chat, slave_message_id=c["source_id"]
        ).on_conflict_ignore().execute()
    return master_id


def texts(result):
    return [m["text"] for m in result["messages"]]


def test_both_directions_me_and_qq_echo_dedup(reader):
    add(QQ, yesterday(21, 30), "hi from bob")
    telegram = add(
        QQ,
        yesterday(21, 31),
        "sent from telegram",
        who="__self__",
        sent_to="milkice.qq",
        slave_id="777",
        misc={"telegram_sender_name": "Ovler"},
    )
    add(QQ, yesterday(21, 31) + datetime.timedelta(seconds=2), "sent from telegram", who="__self__", slave_id="777")
    add(QQ, yesterday(21, 32), "typed on the phone", who="__self__")

    every = reader.get_messages(QQ)
    assert texts(every) == ["hi from bob", "sent from telegram", "typed on the phone"]
    bob, sent, phone = every["messages"]
    assert bob["from"] == {"uid": "10001", "name": "10001", "me": False}
    assert sent["id"] == telegram
    assert sent["from"] == {"uid": "__self__", "name": "我", "me": True, "telegram_sender_name": "Ovler"}
    assert phone["from"]["me"] and phone["from"]["name"] == "我"
    day = (datetime.datetime.now(SHANGHAI).date() - datetime.timedelta(days=1)).isoformat()
    assert bob["time"] == f"{day}T21:30:00+08:00"
    assert Reader(timezone="UTC").get_messages(QQ)["messages"][0]["time"] == f"{day}T13:30:00+00:00"

    assert texts(reader.get_messages(QQ, from_="me")) == ["sent from telegram", "typed on the phone"]
    assert texts(reader.get_messages(QQ, from_="others")) == ["hi from bob"]
    assert texts(reader.search_messages("telegram")) == ["sent from telegram"]
    assert reader.locate("777")["message"]["id"] == telegram  # the slave id QQ's echo shares


@pytest.fixture
def chat_with_aggregate(reader):
    start = yesterday(20, 0)
    minute = datetime.timedelta(minutes=1)
    master_id = aggregate(
        QQ,
        [
            child(QQ, "10001", "张三", "第一条 😀", start, "a1"),
            child(QQ, "10002", "李四", "second", start + minute, "a2"),
            child(QQ, "10001", "张三", "删掉的秘密", start + 2 * minute, "a3", status="removed"),
            child(QQ, "10001", "张三", "third 😀 again", start + 3 * minute, "a4"),
            child(QQ, "10002", "李四", "fourth", start + 4 * minute, "a5"),
        ],
    )
    card = LinkAttribute(title="Example", url="https://example.com/")
    photo = add(QQ, yesterday(20, 30), "look", who="10002", file_id="photo-1", misc={"attributes": card})
    return master_id, photo


def test_aggregate_children_names_and_from_filter(reader, chat_with_aggregate):
    master_id, photo = chat_with_aggregate
    every = reader.get_messages(QQ)
    assert [m["id"] for m in every["messages"]] == [f"{master_id}#{n}" for n in (1, 2, 4, 5)] + [photo]
    assert texts(every) == ["第一条 😀", "second", "third 😀 again", "fourth", "look\n[Example] https://example.com/"]
    assert [m["from"]["name"] for m in every["messages"]] == ["张三", "李四", "张三", "李四", "李四"]
    assert every["messages"][-1]["type"] == "image" and every["messages"][-1]["media"]
    assert not every["has_more"]

    page = reader.get_messages(QQ, from_="10001", limit=1)
    assert [m["id"] for m in page["messages"]] == [f"{master_id}#4"] and page["has_more"]
    page = reader.get_messages(QQ, from_="10001", limit=1, before=page["cursor"])
    assert [m["id"] for m in page["messages"]] == [f"{master_id}#1"] and not page["has_more"]
    later = reader.get_messages(QQ, after=f"{master_id}#2")
    assert [m["id"] for m in later["messages"]] == [f"{master_id}#4", f"{master_id}#5", photo]
    assert parse_message_id(f"{master_id}#4") == (master_id, 4)


def test_search_confirms_active_child_text(reader, chat_with_aggregate):
    master_id, _ = chat_with_aggregate
    assert reader.search_messages("删掉的秘密")["messages"] == []
    assert [m["id"] for m in reader.search_messages("THIRD")["messages"]] == [f"{master_id}#4"]
    add(QQ, now() - datetime.timedelta(days=10), "third, older")
    assert len(reader.search_messages("third")["messages"]) == 1
    since = (now() - datetime.timedelta(days=12)).isoformat() + "Z"
    assert len(reader.search_messages("third", chat=QQ, since=since)["messages"]) == 2
    with pytest.raises(ValueError, match="30 days"):
        reader.search_messages("third", since=(now() - datetime.timedelta(days=31)).isoformat() + "Z")


def search_pages(reader, query, **kwargs):
    """Follow search's cursor to the end: the pages' message ids and the cursors given."""
    ids, cursors, until, since = [], [], None, None
    while True:
        page = reader.search_messages(query, since=since, until=until, **kwargs)
        ids += [m["id"] for m in page["messages"]]
        if not page["has_more"]:
            return ids, cursors
        since, until = page["since"], page["cursor"]
        cursors.append(until)


def test_search_cursor_resumes_inside_aggregates_and_same_second_rows(reader):
    t = yesterday(10, 0)
    minute = datetime.timedelta(minutes=1)
    oldest = add(QQ, t - minute, "hit oldest")
    bodies = ("hit 1", "hit 2", "miss", "hit 4", "hit 5")
    merged = aggregate(QQ, [child(QQ, "10001", "张三", b, t + n * minute, f"m{n}") for n, b in enumerate(bodies)])
    same_second = add(QQ, t, "hit same second")
    newest = add(WX, t + 10 * minute, "hit newest")
    add(QQ, t + 11 * minute, "nothing here")

    ids, cursors = search_pages(reader, "HIT", limit=2)
    children = [f"{merged}#{n}" for n in (5, 4, 2, 1)]
    assert ids == [newest, same_second, *children, oldest]
    assert cursors == [same_second, f"{merged}#4", f"{merged}#1"]
    assert [m["id"] for m in reader.search_messages("hit", until=f"{merged}#3")["messages"]] == [*children[2:], oldest]

    with pytest.raises(ValueError, match="No message"):
        reader.search_messages("hit", chat=QQ, until=newest)
    with pytest.raises(ValueError, match="No message"):
        Reader(chats=[WX]).search_messages("hit", until=oldest)


def test_search_cursor_after_scan_cap_is_the_last_row_read(reader, monkeypatch):
    monkeypatch.setattr(read, "BATCH", 2)
    monkeypatch.setattr(read, "MAX_SCAN", 3)
    t = yesterday(9, 0)
    rows = [add(QQ, t - n * datetime.timedelta(minutes=1), "needle", who=who) for n, who in enumerate("ABAAABA")]
    ids, cursors = search_pages(reader, "needle", from_="B", limit=10)
    assert ids == [rows[1], rows[5]]
    assert cursors == [rows[3]]


def test_locate_each_kind(reader, chat_with_aggregate):
    master_id, photo = chat_with_aggregate
    near = add(QQ, yesterday(21, 29), "near half past nine", alt=f"{TG}.99999")
    add(WX, yesterday(21, 33), "in another chat")

    def found(ref, chat=None):
        return reader.locate(ref, chat=chat, context=2)["message"]["id"]

    assert found(f"https://t.me/c/{TG[4:]}/{photo.split('.')[1]}") == photo
    assert found(f"t.me/c/{TG[4:]}/7/{photo.split('.')[1]}") == photo  # a Topic link
    assert found(photo) == photo
    assert found(f"{TG}.99999") == near  # master_msg_id_alt
    assert found(f"{master_id}#5") == f"{master_id}#5"
    assert found("a4") == f"{master_id}#4"  # an aggregate child's slave id, through msglogmember
    assert found("昨天 21:30", chat=QQ) == near
    assert found("昨天 20:03", chat=QQ) == f"{master_id}#4"  # the child that arrived nearest to that time
    assert [m["chat"] for m in reader.locate("昨天 21:31")["candidates"]] == [QQ, WX]
    assert reader.locate("no-such-id")["candidates"] == []
    assert reader.locate(f"{master_id}#3")["candidates"] == []  # a removed child

    located = reader.locate(f"{master_id}#4", context=2)
    assert [m["id"] for m in located["before"]] == [f"{master_id}#1", f"{master_id}#2"]
    assert [m["id"] for m in located["after"]] == [f"{master_id}#5", photo]


def test_get_updates_catches_children_appended_to_an_open_aggregate(reader):
    first = child(QQ, "10001", "张三", "opening", now() - datetime.timedelta(minutes=30), "u1")
    master_id = aggregate(QQ, [first])
    updates = reader.get_updates((now() - datetime.timedelta(minutes=40)).isoformat() + "Z")
    assert [m["id"] for m in updates["messages"]] == [f"{master_id}#1"]

    # Twenty minutes later ETM appends a child to the same row, whose own time stays at the first child's.
    aggregate(
        QQ, [first, child(QQ, "10002", "李四", "appended", now() - datetime.timedelta(minutes=10), "u2")], master_id
    )
    plain = add(QQ, now() - datetime.timedelta(minutes=5), "plain")
    add(QQ, now() - datetime.timedelta(seconds=5), "too fresh: ETM may still save older rows")
    updates = reader.get_updates(updates["cursor"])
    assert [m["id"] for m in updates["messages"]] == [f"{master_id}#2", plain]
    assert reader.get_updates(updates["cursor"])["messages"] == []


def test_get_updates_pages_through_a_backlog_once_each(reader):
    start = now() - datetime.timedelta(hours=3)
    # 250 messages a second apart; the 100th and 101st arrive at the same moment, so the first page keeps both.
    sent = [add(QQ, start + datetime.timedelta(seconds=i - (i > 99)), f"m{i}") for i in range(250)]
    cursor, seen, sizes = (start - datetime.timedelta(seconds=1)).isoformat() + "Z", [], []
    while True:
        page = reader.get_updates(cursor)
        assert list(page)[:2] == ["cursor", "has_more"]
        seen += [m["id"] for m in page["messages"]]
        sizes.append(len(page["messages"]))
        cursor = page["cursor"]
        if not page["has_more"]:
            break
    assert sorted(seen) == sorted(sent) and len(seen) == len(set(seen))
    assert sizes == [101, 100, 49]  # the first page ends with the whole tie at the cap


def test_chats_and_members(reader, chat_with_aggregate):
    assert [c["chat"] for c in reader.list_chats()["chats"]] == [QQ, WX]
    assert [c["chat"] for c in reader.list_chats(type="private")["chats"]] == [WX]
    assert [c["chat"] for c in reader.list_chats(query="爬山")["chats"]] == [QQ]
    assert [c["chat"] for c in reader.list_chats(active_since="昨天 00:00")["chats"]] == [QQ]

    chat = reader.get_chat(QQ)
    assert (chat["name"], chat["type"]) == ("爬山群", "group")
    assert [(m["uid"], m["name"]) for m in chat["members"]] == [("10002", "李四"), ("10001", "张三")]

    narrow = Reader(chats=[WX])
    assert [c["chat"] for c in narrow.list_chats()["chats"]] == [WX]
    assert narrow.search_messages("second")["messages"] == []
    with pytest.raises(ValueError, match="not readable"):
        narrow.get_messages(QQ)


def test_messages_between_a_time_and_a_child_further_than_30_days(reader):
    very_old = add(QQ, now() - datetime.timedelta(days=50), "very old")
    middle = add(QQ, now() - datetime.timedelta(days=10), "middle")
    start = now() - datetime.timedelta(days=1)
    minute = datetime.timedelta(minutes=1)
    master_id = aggregate(
        QQ, [child(QQ, "10001", "张三", body, start + i * minute, f"b{i}") for i, body in enumerate("xyz")]
    )
    since = (now() - datetime.timedelta(days=60)).isoformat() + "Z"
    page = reader.get_messages(QQ, after=since, before=f"{master_id}#3")
    assert [m["id"] for m in page["messages"]] == [very_old] and page["has_more"]
    page = reader.get_messages(QQ, after=page["cursor"], before=f"{master_id}#3")
    assert [m["id"] for m in page["messages"]] == [middle, f"{master_id}#1", f"{master_id}#2"]
    assert not page["has_more"]

    # With nothing but the anchor's own earlier children past the 30 days, the next page still brings them.
    MsgLog.delete().where(MsgLog.master_msg_id == middle).execute()
    page = reader.get_messages(QQ, after=since, before=f"{master_id}#3")
    assert [m["id"] for m in page["messages"]] == [very_old] and page["has_more"]
    page = reader.get_messages(QQ, after=page["cursor"], before=f"{master_id}#3")
    assert [m["id"] for m in page["messages"]] == [f"{master_id}#1", f"{master_id}#2"]


def test_locate_by_slave_id_without_chat_reads_30_days(reader):
    long_ago = now() - datetime.timedelta(days=40)
    row = add(QQ, long_ago, "old single row", slave_id="old-1")
    master_id = aggregate(QQ, [child(QQ, "10001", "张三", "old child", long_ago, "old-2")])
    recent = add(QQ, now() - datetime.timedelta(days=20), "recent", slave_id="new-1")

    assert reader.locate("old-1")["candidates"] == []
    assert reader.locate("old-2")["candidates"] == []
    assert reader.locate("new-1")["message"]["id"] == recent
    assert reader.locate("old-1", chat=QQ)["message"]["id"] == row
    assert reader.locate("old-2", chat=QQ)["message"]["id"] == f"{master_id}#1"


def test_locate_reads_a_compact_date_as_a_slave_id_not_a_time(reader):
    row = add(QQ, now() - datetime.timedelta(days=1), "id looks like a date", slave_id="20261217")

    assert reader.locate("20261217")["message"]["id"] == row
    with pytest.raises(ValueError, match="Not a time"):
        Reader()._utc("20261217")


def test_locate_by_slave_id_runs_two_indexed_queries(reader, chat_with_aggregate, monkeypatch):
    master_id, _ = chat_with_aggregate
    queries = []
    execute = database.obj.execute_sql
    monkeypatch.setattr(database.obj, "execute_sql", lambda sql, *a, **k: queries.append(sql) or execute(sql, *a, **k))

    # The aggregate row carries its first child's slave id too, so both queries find it; it comes back once.
    assert reader.locate("a1")["message"]["id"] == f"{master_id}#1"
    assert reader.locate("a1", chat=QQ)["message"]["id"] == f"{master_id}#1"
    lookups = [
        sql for sql in queries if '"slave_message_id" = ?' in sql and "msglogmember" not in sql.split("WHERE")[0]
    ]
    assert len(lookups) == 4
    assert all(" OR " not in sql and "LIMIT" in sql for sql in lookups)  # an OR makes PostgreSQL scan all of msglog
    assert all('"time" >=' in sql for sql in lookups[:2])
