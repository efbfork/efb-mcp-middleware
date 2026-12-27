"""The read layer against ETM's own models on SQLite."""

import base64
import contextlib
import datetime
import functools
import itertools
import json
import pickle
import tempfile
import threading
import time
import types
from concurrent.futures import ThreadPoolExecutor
from zoneinfo import ZoneInfo

import pytest
from efb_telegram_master import queued_log
from efb_telegram_master.db import MsgLog, MsgLogMember, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.message import ETMMsg
from ehforwarderbot import MsgType, coordinator
from ehforwarderbot.chat import ChatMember, GroupChat
from ehforwarderbot.message import LinkAttribute
from peewee import SqliteDatabase
from playhouse.pool import PooledPostgresqlDatabase
from telegram.error import BadRequest, TimedOut

from efb_mcp_middleware import qzone, read
from efb_mcp_middleware.read import Reader, Running, parse_message_id

QQ = "milkice.qq group_1"
WX = "blueset.wechat friend_2"
TG = "-1001234567890"
UNLISTED = "milkice.qq group_3"  # no name in slavechatinfo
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
    database.create_tables([MsgLog, MsgLogMember, SlaveChatInfo, TopicAssoc])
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


def child(chat, uid, name, body, at, source_id, status="active", reply=None, vendor=None):
    channel, chat_uid = chat.split(" ")
    group = GroupChat(module_id=channel, uid=chat_uid, with_self=False)
    message = ETMMsg(type=MsgType.Text, chat=group, author=ChatMember(group, uid=uid), uid=source_id, text=body)
    message.vendor_specific = vendor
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
        "reply": reply and {"origin_uid": chat, "source_id": reply, "author_name": "", "excerpt": ""},
        "snapshot": queued_log.encode(message, None),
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


def test_a_message_has_the_same_name_in_every_answer(reader, monkeypatch):
    start = yesterday(20, 0)

    def at(minute):
        return start + datetime.timedelta(minutes=minute)

    def names(answer):
        return {m["id"]: m["from"]["name"] for m in answer["messages"]}

    aggregate(QQ, [child(QQ, "10001", "Bob", "hi", at(0), "a1")])
    for n in (1, 2, 3):
        aggregate(QQ, [child(QQ, "10002", "Eve", "x", at(n), f"e{n}")])
    add(QQ, at(4), "@Bob", who="10002", misc={"substitutions": {(0, 4): "milkice.qq 10001 group_1"}})
    photo = add(QQ, at(5), who="10001", file_id="photo")
    second = add(QQ, at(6), who="10003", file_id="photo")  # of somebody named only later
    aggregate(QQ, [child(QQ, "10002", "Eve", "x", at(8), "b1"), child(QQ, "10003", "Al", "x", at(8), "b2")])
    aggregate(QQ, [child(QQ, "10001", "Robert", "my new name", at(9), "c1")])

    before = f"{at(4).isoformat()}Z"
    answers = [
        reader.get_messages(QQ),
        reader.get_messages(QQ, before=second, limit=1),
        reader.get_messages(QQ, after=before),
        reader.search_messages(type="image"),
        reader.get_updates(before),
        {"messages": [reader.locate(photo, context=0)["message"]]},
        {"messages": reader.locate(second, context=1)["before"]},
    ]
    assert [names(answer)[photo] for answer in answers] == ["Bob"] * 7
    assert names(reader.get_messages(QQ, after=photo, limit=1)) == {second: "Al"}

    # Further from the merged messages, only an answer that has one of them has a name.
    monkeypatch.setattr(read, "NAME_REACH", 2)
    assert names(reader.get_messages(QQ, before=second, limit=1)) == {photo: "10001"}
    assert names(reader.get_messages(QQ))[photo] in ("Bob", "Robert")


def test_names_etm_has_in_memory_come_first(reader, chat_with_aggregate, monkeypatch):
    """ETM takes the uid as the name of a member it has to make up."""
    _, photo = chat_with_aggregate
    unnamed = aggregate(QQ, [child(QQ, "10003", "10003", "hi", yesterday(21, 0), "u1")])
    elsewhere = add(UNLISTED, yesterday(21, 0), "hi")
    group = GroupChat(module_id="milkice.qq", uid="group_1", with_self=False)
    group.add_member(name="Li", alias="李四四", uid="10002")
    group.add_member(name="王五", uid="10003")
    group.add_member(name="10001", uid="10001")
    manager = types.SimpleNamespace(cache={("milkice.qq", "group_1"): group})  # without get_chat, which can ask QQ
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace(chat_manager=manager), raising=False)
    last = add(QQ, yesterday(21, 1), "look", who="10001", file_id="photo-2")

    found = {m["id"]: m["from"]["name"] for m in reader.search_messages(since="昨天 00:00", from_="others")["messages"]}
    assert (found[photo], found[f"{unnamed}#1"], found[last]) == ("李四四 (Li)", "王五", "张三")
    assert found[elsewhere] == "10001"
    assert [m["name"] for m in reader.get_chat(QQ)["members"]] == ["张三", "王五", "李四四 (Li)"]


def quoting(slave_id):
    """The vendor data of a reply to ``slave_id`` that has that message's text in its own."""
    return {"blueset.telegram.reply_to": slave_id}


def linked(answer):
    return {m["text"]: m["reply_to"] for m in answer["messages"] if m["reply_to"]}


def test_a_reply_names_the_message_it_answers_in_every_answer(reader, chat_with_aggregate):
    master_id, _ = chat_with_aggregate  # a3 in it is removed
    add(WX, yesterday(20, 50), "in another chat", slave_id="p1")
    photo = add(QQ, yesterday(20, 50), who="10002", file_id="photo", slave_id="p1")
    sent = add(QQ, yesterday(20, 51), "typed", who="__self__", sent_to="milkice.qq", slave_id="777")
    add(QQ, yesterday(20, 52), "typed", who="__self__", slave_id="777")  # QQ's echo, in no list
    at = yesterday(21, 0)
    aggregate(
        QQ,
        [
            child(QQ, "10001", "张三", "to a part", at, "r1", vendor=quoting("a2")),
            child(QQ, "10001", "张三", "to a photo", at, "r2", reply="p1"),
            child(QQ, "10001", "张三", "to what I typed", at, "r3", vendor=quoting("777")),
            child(QQ, "10001", "张三", "to a part before it", at, "r4", vendor=quoting("r1")),
            child(QQ, "10001", "张三", "to a removed part", at, "r5", vendor=quoting("a3")),
            child(QQ, "10001", "张三", "to nothing in the log", at, "r6", reply="gone"),
            child(QQ, "10001", "张三", "blueset.telegram.reply_to", at, "r7"),
        ],
        merged := add(QQ, at, slave_id="r1"),
    )
    single = add(QQ, yesterday(21, 1), "a single one", misc={"reply_to": "a5"})
    add(QQ, yesterday(21, 2), "typed in Telegram", sent_to="milkice.qq", misc={"target": photo})

    found = {
        "to a part": f"{master_id}#2",
        "to a photo": photo,
        "to what I typed": sent,
        "to a part before it": f"{merged}#1",
        "a single one": f"{master_id}#5",
        "typed in Telegram": photo,
    }
    assert linked(reader.get_messages(QQ)) == found
    assert linked(reader.search_messages(chat=QQ)) == found
    assert linked(reader.get_updates(f"{at.isoformat()}Z", [QQ])) == {k: found[k] for k in list(found)[4:]}
    located = reader.locate(single, context=10)
    assert linked({"messages": [located["message"], *located["before"], *located["after"]]}) == found


def test_of_several_messages_with_an_id_a_reply_names_the_last_one_before_it(reader):
    _, last, _ = (add(QQ, yesterday(hour, 0), slave_id="same") for hour in (9, 10, 12))
    # Only the new message of a part that was sent again is in the lists.
    aggregate(QQ, [child(QQ, "10001", "张三", "moved", yesterday(9, 0), "again", status="redirected")])
    new = add(QQ, yesterday(12, 0), "moved", slave_id="again")
    add(QQ, yesterday(11, 30), "to the last", misc={"reply_to": "same"})
    add(QQ, yesterday(11, 0), "to one sent again", misc={"reply_to": "again"})
    assert linked(reader.get_messages(QQ)) == {"to the last": last, "to one sent again": new}


@pytest.mark.parametrize(
    "call, queries",
    [
        (lambda reader, photo: reader.get_messages(QQ), 2),
        (lambda reader, photo: reader.search_messages("look"), 2),
        (lambda reader, photo: reader.locate(photo), 2),
        (lambda reader, photo: reader.get_updates("昨天 00:00"), 2),
        (lambda reader, photo: reader.get_chat(QQ), 1),  # it gives no replies
    ],
)
def test_names_and_replies_take_one_query_each_of_an_answer(reader, chat_with_aggregate, monkeypatch, call, queries):
    _, photo = chat_with_aggregate
    for n in range(5):
        add(QQ, yesterday(21, n), "look", who=f"1000{n}", file_id="photo", misc={"reply_to": f"a{n}"})
    lookups, rows = [], Running.rows
    monkeypatch.setattr(
        Running, "rows", lambda self, query, *time: time and lookups.append(1) or rows(self, query, *time)
    )
    call(reader, photo)
    assert len(lookups) == queries


@pytest.mark.parametrize(
    "stored, returned",
    [
        (r"*new* https://a\.com/x\_y\_\(1\)?a\=1", "*new* https://a.com/x_y_(1)?a=1"),  # a visible URL in bold text
        (r"see [the page](https://a.com/p_(1\))\.", "see [the page](https://a.com/p_(1))."),  # a link behind text
        ("`a\\\\.b`\n```\nc\\\\d\n``` https://a\\.com", "`a\\.b`\n```\nc\\d\n``` https://a.com"),  # code
        # typed without formatting, ETM keeps the text itself
        (r"¯\_(ツ)_/¯ C:\tmp https://a.com", r"¯\_(ツ)_/¯ C:\tmp https://a.com"),
        (r"type a\*b", r"type a\*b"),
        (r"C:\_build_dir", r"C:\_build_dir"),  # the second _ is not escaped, but nothing closes it
        # a reply: the slave's quote of the other message comes before what was typed, and is kept as it is
        (
            "「a\\.b」\n- - - - - - - - - - - - - - -\n*x* https://a\\.com",
            "「a\\.b」\n- - - - - - - - - - - - - - -\n*x* https://a.com",
        ),
        ("[CQ:at,qq=1]「q.」\n\n*x* https://a\\.com", "[CQ:at,qq=1]「q.」\n\n*x* https://a.com"),
    ],
)
def test_text_typed_in_telegram_loses_only_markdown_backslashes(reader, stored, returned):
    add(QQ, yesterday(12, 0), stored, who="__self__", sent_to="milkice.qq")
    assert texts(reader.get_messages(QQ)) == [returned]


def test_text_from_a_chat_keeps_its_backslashes(reader):
    add(QQ, yesterday(12, 0), r"*动作* \(^o^)/ 1\.5")
    assert texts(reader.get_messages(QQ)) == [r"*动作* \(^o^)/ 1\.5"]


def test_card_description_follows_title_and_url(reader):
    card = LinkAttribute(title="Example", description="What it says", url="https://example.com/")
    add(WX, yesterday(12, 0), misc={"attributes": card})
    assert texts(reader.get_messages(WX)) == ["\n[Example] https://example.com/\nWhat it says"]


def test_search_confirms_active_child_text(reader, chat_with_aggregate):
    master_id, _ = chat_with_aggregate
    assert reader.search_messages("删掉的秘密")["messages"] == []
    assert [m["id"] for m in reader.search_messages("THIRD")["messages"]] == [f"{master_id}#4"]
    add(QQ, now() - datetime.timedelta(days=10), "third, older")
    assert len(reader.search_messages("third")["messages"]) == 1
    since = (now() - datetime.timedelta(days=12)).isoformat() + "Z"
    assert len(reader.search_messages("third", chat=QQ, since=since)["messages"]) == 2


def test_a_search_of_a_longer_range_covers_its_last_30_days(reader):
    end = yesterday(12, 0)
    inside, before = (add(QQ, end - datetime.timedelta(days=days), "hit") for days in (29, 31))
    since = (end - datetime.timedelta(days=40)).isoformat() + "Z"
    result = reader.search_messages("hit", since=since, until=end.isoformat() + "Z")
    assert [m["id"] for m in result["messages"]] == [inside]
    assert reader._utc(result["since"]) == end - datetime.timedelta(days=30) and result["since"] in result["note"]
    rest = reader.search_messages("hit", since=since, until=result["since"])
    assert [m["id"] for m in rest["messages"]] == [before] and "note" not in rest


def test_search_needs_no_query_with_a_chat_a_sender_or_a_type(reader, chat_with_aggregate):
    merged, after_it = chat_with_aggregate
    minute = datetime.timedelta(minutes=1)
    single = add(WX, yesterday(20, 30), "alone", who="10002")
    mine = add(WX, yesterday(20, 31), "typed", who="__self__", sent_to="blueset.wechat")
    # The row has the first member's uid only.
    later = aggregate(WX, [child(WX, who, who, who, yesterday(20, 32) + minute, f"w{who}") for who in ("1", "10002")])

    def found(**kwargs):
        return [m["id"] for m in reader.search_messages(**kwargs)["messages"]]

    assert found(from_="10002") == [f"{later}#2", single, after_it, f"{merged}#5", f"{merged}#2"]
    assert found(from_="10002", chat=WX) == [f"{later}#2", single]
    assert found(from_="10002", query="second") == [f"{merged}#2"]
    assert found(from_="1000") == []  # only the start of a uid
    assert found(from_="me") == [mine]
    assert found(chat=WX) == [f"{later}#2", f"{later}#1", mine, single] == found(chat=WX, query=" ")
    assert found(chat=WX, from_="others") == [f"{later}#2", f"{later}#1", single]
    for query in ("", " \u3000"):
        with pytest.raises(ValueError, match="Give a query"):
            reader.search_messages(query)


@pytest.mark.parametrize(
    "query, found",
    [
        ("本子 多少", ["both", "far"]),
        ("多少\u3000本子", ["both", "far"]),
        ("HOW much", ["english"]),
        ('"本子 多少"', ["both"]),
        ('本子 "3 元"', ["far"]),
        ('5" 屏', ["inch"]),
        ('"', ["inch"]),
        ("张三 本子", []),  # a merged message's heading has the name
        ("甲 乙", []),  # in two parts of one merged message
    ],
)
def test_all_words_of_a_query_are_in_a_message(reader, query, found):
    t = yesterday(10, 0)
    aggregate(QQ, [child(QQ, "10001", "张三", body, t, body) for body in ("本子甲", "乙")])
    bodies = {
        "both": "这个本子 多少",
        "far": "多少钱？3 元一本子",
        "one": "多少",
        "english": "how MUCH",
        "inch": '5" 屏',
    }
    names = {add(QQ, t, body): name for name, body in bodies.items()}
    assert sorted(names.get(m["id"], m["id"]) for m in reader.search_messages(query)["messages"]) == found


def test_album_uploads_and_announcements_are_types_to_search_for(reader):
    t = yesterday(10, 0)
    upload = "\n\n群相册《样张》\n上传3张图片\n\nhttps://example.com/album"
    cards = {
        "upload": "【群相册】" + upload,
        "upload under the old title": "【频道帖子】" + upload,
        "comment": "【群相册】\n\n评论了群相册《样张》\n好看",
        "new album": "【群相册】\n\n创建了群相册《样张》",
        "post": "【频道帖子】\n\n新刊",
        "quoted": "看这个：【群相册】" + upload,
        "announcement": "[群公告]\n\n周六集合",
        "old announcement": "［群公告］ 【通知】周六集合",
        "about one": "看一下群公告",
    }
    names = {add(QQ, t, text, file_id="f" if name == "upload" else None): name for name, text in cards.items()}
    part = aggregate(WX, [child(WX, "1", "Q", text, t, f"p{n}") for n, text in enumerate(("hi", cards["upload"]))])
    names[f"{part}#2"] = "part"

    def found(**kwargs):
        return sorted(names[m["id"]] for m in reader.search_messages(**kwargs)["messages"])

    assert found(type="album_upload") == ["part", "upload", "upload under the old title"]
    assert found(type="album_upload", chat=WX) == found(type="album_upload", from_="1") == ["part"]
    assert found(type="announcement", query="集合") == ["announcement", "old announcement"]


ALBUM_LINK = (
    "https://example.com/detail/https%3A%2F%2Fexample.com%2Fphoto%2Fgroup%2Fbatch%3Fi%3DV1a2%26u%3D31%26p%3D1702345678"
    "%26f%3DNDR0%26a%3D422%26v%3D2/groupphoto?_wv=3"
)
APP_LINK = "mqzone://arouse/groupalbum/feeddetail?groupid=31&albumid=V1a2&batchid=1702345678&time=5&batchId=1702345678"
BATCH = "1702345678"


@pytest.mark.parametrize(
    "text, fields",
    [
        (
            f"【群相册】\n\n群相册《样张《二》》\n上传12张图片\n\n{ALBUM_LINK}",
            {"event": "upload", "album": "样张《二》", "batch_id": BATCH, "declared_count": 12, "pictures": []},
        ),
        (
            "【群相册】\n\n群相册《样张》\n上传3个图片和视频\n\nhttps://example.com/album?p=5",
            {"event": "upload", "album": "样张", "declared_count": 3, "pictures": []},
        ),
        (
            f"【频道帖子】\n\n群相册《样张》\n\n{APP_LINK}",
            {"event": "upload", "album": "样张", "batch_id": BATCH, "pictures": []},
        ),
        (f"【群相册】\n\n评论了李四的照片\n好看\n\n{ALBUM_LINK}", {"event": "comment", "batch_id": BATCH}),
        (f"【群相册】\n\n回复了李四\n群相册《样张》\n\n{ALBUM_LINK}", {"event": "comment", "batch_id": BATCH}),
        (f"【群相册】\n\n创建了群相册《样张》\n\n{ALBUM_LINK}", {}),
        (f"【频道帖子】\n\n新刊\n\n{ALBUM_LINK}", {}),
        (f"图在群相册《样张》里，上传3张图片 {ALBUM_LINK}", {}),
        (f"看这个：【群相册】\n\n群相册《样张》\n上传3张图片\n\n{ALBUM_LINK}", {}),
    ],
)
def test_a_card_about_a_group_album_has_what_it_says_in_fields(reader, text, fields):
    plain = {"id", "chat", "time", "from", "type", "text", "reply_to", "media"}
    single = add(QQ, yesterday(10, 0), text)
    part = aggregate(QQ, [child(QQ, "1", "Q", body, yesterday(11, 0), body[:9]) for body in ("hi", text)])
    messages = {m["id"]: m for m in reader.get_messages(QQ)["messages"]}
    for id in (single, f"{part}#2"):
        assert messages[id]["text"] == text
        assert {key: value for key, value in messages[id].items() if key not in plain} == fields


def test_a_part_with_the_time_of_its_source_has_it_beside_that_of_its_arrival(reader):
    parts = [child(QQ, "1", "Q", body, yesterday(11, 0), body) for body in ("late", "in time")]
    parts[0]["source_time"] = yesterday(9, 56)
    aggregate(QQ, parts)
    late, in_time = reader.get_messages(QQ)["messages"]
    assert (late["original_time"][11:], late["time"][11:]) == ("09:56:00+08:00", "11:00:00+08:00")
    assert "original_time" not in in_time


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
    assert reader.search_messages("hit", until=f"{merged}#3", source="blueset.wechat")["messages"] == []

    with pytest.raises(ValueError, match="No message"):
        Reader(chats=[WX]).search_messages("hit", until=oldest)


def test_search_cursor_after_scan_cap_is_the_last_row_read(reader, monkeypatch):
    monkeypatch.setattr(read, "MAX_SCAN", 3)
    t = yesterday(9, 0)
    senders = ("__self__" if n not in (1, 5) else "10001" for n in range(7))
    rows = [add(QQ, t - n * datetime.timedelta(minutes=1), "needle", who=who) for n, who in enumerate(senders)]
    ids, cursors = search_pages(reader, "needle", from_="others", limit=10)
    assert ids == [rows[1], rows[5]]
    assert cursors == [rows[2], rows[5]]


@pytest.mark.parametrize(
    "arguments", [{"query": "张三"}, {"query": "word", "from_": "10009"}, {"from_": "10009", "chat": QQ}]
)
def test_search_over_several_chats_or_for_a_sender_reads_no_row_twice(reader, monkeypatch, arguments):
    """Neither a member's name, which is only in the headings of merged messages, nor a sender without a match."""
    monkeypatch.setattr(read, "BATCH", 2)
    for n in range(8):
        aggregate(QQ, [child(QQ, "10001", "张三", "word", now() - datetime.timedelta(hours=9 * n + 1), f"n{n}")])
    ranges = []
    execute = database.obj.execute_sql

    def execute_sql(sql, params=None):
        if "LIKE" in sql:
            ranges.append([value for value in params if isinstance(value, datetime.datetime)])
        return execute(sql, params)

    monkeypatch.setattr(database.obj, "execute_sql", execute_sql)
    start = now() - datetime.timedelta(days=5)
    result = reader.search_messages(**arguments, since=start.isoformat() + "Z")
    assert result["messages"] == [] and not result["has_more"] and "incomplete" not in result
    assert all(low < high <= low + datetime.timedelta(days=1) for low, high in ranges)
    assert [high for _, high in ranges[1:]] == [low for low, _ in ranges[:-1]]
    assert ranges[-1][0] == start - datetime.timedelta(hours=2)  # a merged message begun there can have later parts


class Short(Running):
    """A search whose time is up after so many queries."""

    def __init__(self, queries):
        super().__init__()
        self.queries = queries

    def left(self):
        self.queries -= 1
        return self.queries + 1


@pytest.mark.parametrize("queries", [1, 2, 3])
@pytest.mark.parametrize("arguments", [{"limit": 50}, {"limit": 2}, {"chat": QQ, "limit": 50}])
def test_a_search_cut_short_goes_on_where_it_stopped(reader, monkeypatch, queries, arguments):
    monkeypatch.setattr(read, "BATCH", 2)
    t = now() - datetime.timedelta(hours=1, minutes=30)
    for chat in (QQ, WX):
        aggregate(chat, [child(chat, "10001", "张三", f"hit {n}", t, f"{chat}{n}") for n in range(3)])
        for hours in (0, 0, 3, 3, 30, 60, 61, 100):
            add(chat, t - datetime.timedelta(hours=hours), "hit")
    whole, _ = search_pages(reader, "hit", **arguments)
    assert len(whole) == (11 if "chat" in arguments else 22)

    # Nothing was read: the answer says so, and its cursor leaves out the parts of a merged message it has given.
    merged = next(message for message in whole if message.endswith("#3"))
    for until, given in ((None, []), (merged, [merged[:-1] + "2", merged[:-1] + "1"])):
        page = reader.search_messages("hit", until=until, running=Short(0), **arguments)
        assert next(iter(page)) == "incomplete" and "busy" in page["incomplete"]
        ids = [m["id"] for m in page["messages"]]
        assert ids == given and page["has_more"]
        while page["has_more"]:
            page = reader.search_messages(
                "hit", since=page["since"], until=page["cursor"], running=Short(queries), **arguments
            )
            ids += [m["id"] for m in page["messages"]]
            assert page["has_more"] or "incomplete" not in page
            assert (
                len(page["messages"]) == arguments["limit"] or not page["has_more"] or "back to" in page["incomplete"]
            )
        assert ids == whole[whole.index(until) + 1 if until else 0 :]


@pytest.fixture
def postgres():
    """An empty PostgreSQL behind ETM's kind of pool, with one connection, and its address."""
    pytest.importorskip("psycopg2")
    pgserver = pytest.importorskip("pgserver")
    with tempfile.TemporaryDirectory(prefix="efb-mcp-postgres-") as folder:
        server = pgserver.get_server(folder)
        host = server.get_uri().partition("host=")[2]
        pool = PooledPostgresqlDatabase("postgres", host=host, user="postgres", max_connections=1)
        database.initialize(pool)
        with pool:
            pool.create_tables([MsgLog, MsgLogMember, SlaveChatInfo, TopicAssoc])
        yield server.get_uri()
        pool.close_all()
        server.cleanup()


def test_a_query_ends_when_its_time_is_up_or_it_is_stopped(postgres, monkeypatch):
    def connection():
        with database.obj:
            return database.execute_sql("SELECT pg_backend_pid(), current_setting('statement_timeout')").fetchone()

    def waits():
        cursor.execute("SELECT count(*) FROM pg_locks WHERE NOT granted")
        return cursor.fetchone() != (0,)

    before = connection()
    other = pytest.importorskip("psycopg2").connect(postgres)
    with contextlib.closing(other), other.cursor() as cursor, ThreadPoolExecutor() as threads:
        cursor.execute("LOCK TABLE msglog")  # every search has to wait
        monkeypatch.setattr(read, "SEARCH_TIME", 0.5)
        assert "busy" in Reader().search_messages("x")["incomplete"]
        assert not waits() and connection() == before

        monkeypatch.setattr(read, "SEARCH_TIME", 20)
        running = Running()
        search = threads.submit(Reader().search_messages, "x", running=running)
        while not waits() and not search.done():
            time.sleep(0.01)
        running.stop()
        assert "busy" in search.result(timeout=2)["incomplete"]
        assert not waits() and connection() == before
    assert "incomplete" not in Reader().search_messages("x")


def test_postgresql_finds_the_sender_of_a_later_part(postgres):
    t = yesterday(10, 0)
    with database.obj:
        merged = aggregate(QQ, [child(QQ, who, who, "hit", t, f"p{who}") for who in ("10001", "10002")])
        add(QQ, t, "hit")
    assert [m["id"] for m in Reader().search_messages(from_="10002")["messages"]] == [f"{merged}#2"]


def test_postgresql_finds_a_chat_by_its_number_and_a_sender_by_name(postgres):
    with database.obj:
        merged = aggregate(QQ, [child(QQ, "10001", "Ann", "hit", yesterday(10, 0), "a1")])
    assert [m["id"] for m in Reader().get_messages("1", from_="ann")["messages"]] == [f"{merged}#1"]
    with pytest.raises(ValueError, match="No chat '2'"):
        Reader().get_messages("2")


def test_postgresql_finds_the_names_of_senders(postgres):
    t = yesterday(10, 0)
    minute = datetime.timedelta(minutes=1)
    with database.obj:
        aggregate(QQ, [child(QQ, "10001", "张三", "hit", t, "a1"), child(QQ, "10002", "李四", "hit", t, "a2")])
        photos = [add(QQ, t + minute, who=who, file_id="photo") for who in ("10002", "10003", "10004")]
        aggregate(QQ, [child(QQ, "10003", "王五", "hit", t + 2 * minute, "b1")])
    found = {m["id"]: m["from"]["name"] for m in Reader().search_messages(type="image")["messages"]}
    assert [found[photo] for photo in photos] == ["李四", "王五", "10004"]


def test_postgresql_finds_the_messages_that_replies_answer(postgres):
    t = yesterday(10, 0)
    with database.obj:
        merged = aggregate(QQ, [child(QQ, "10001", "张三", "x", t, "a1"), child(QQ, "10002", "李四", "x", t, "a2")])
        photo = add(QQ, t, file_id="photo", slave_id="p1")
        for answered in ("a2", "p1", "gone"):
            add(QQ, yesterday(10, 1), f"to {answered}", misc={"reply_to": answered})
    assert linked(Reader().get_messages(QQ)) == {"to a2": f"{merged}#2", "to p1": photo}


MIRROR = "qzone.mirror 20001"
PUBLISHED = 1355702400  # 2012-12-17 08:00 in Shanghai


def post(at, raw, uin="20001"):
    """A post as the QQ Zone mirror sent it to Telegram at this time: ETM's row has no text."""
    master_id = add(f"qzone.mirror {uin}", at)
    MsgLog.update(slave_member_uid=f"qzone.mirror {uin}").where(MsgLog.master_msg_id == master_id).execute()
    raw = json.dumps(raw if isinstance(raw, dict) else {"summary": {"summary": raw}}, ensure_ascii=False)
    qzone.QzonePost.insert(key=f"s{master_id}", uin=uin, time=PUBLISHED, raw=raw).execute()
    return master_id


@pytest.fixture
def mirror(reader):
    database.create_tables([qzone.QzonePost, qzone.QzoneAuthor])
    qzone.QzoneAuthor.insert_many([(20001, "小明"), (20002, "小红")]).execute()
    return reader


ALBUM = "上传了1张照片到相册《春游》"
CARD = {"title": "一首歌", "actionturl": "https://example.com/s", "summary": "3 次播放"}


@pytest.mark.parametrize(
    "raw, text",
    [
        ("到了[em]e100[/em]\n@{uin:20002,nick:小红}看 @{uin:20002,nick:小红} 看", "到了[表情]\n@小红 看 @小红 看"),
        ({"remark": {"remark": ALBUM}}, ALBUM),
        ("看{url:https://example.com/?a=1,b,text:网页链接}吧", "看[网页链接] https://example.com/?a=1,b 吧"),
        ({"title": {"title": "《日志》"}, "summary": {"summary": " 正文"}}, "《日志》\n正文"),
        (
            {"summary": {"summary": "好听"}, "cell_left_thumb": CARD, "original": {"cell_comm": {}}},
            "好听\n[一首歌] https://example.com/s\n3 次播放",
        ),
        (
            {
                "summary": {"summary": "同感"},
                "original": {
                    "cell_userinfo": {"user": {"nickname": "小红"}},
                    "cell_title": {"title": "：《日志》"},
                    "cell_summary": {"summary": "：下雪了"},
                },
            },
            "同感\n「小红：《日志》\n下雪了」",
        ),
        (
            {
                "comm": {"orglikekey": "http://user.qzone.qq.com/20003/mood/abc"},
                "original": {"cell_summary": {"summary": "暂不支持查看。"}},
            },
            "「20003：暂不支持查看。」",
        ),
        ({"pic": {"picdata": [{}]}}, ""),
    ],
)
def test_a_post_has_its_text_the_time_it_was_published_and_its_person(mirror, raw, text):
    at = now() - datetime.timedelta(hours=1)
    master_id = post(at, raw)
    page = mirror.get_messages(MIRROR)["messages"]
    assert [(m["id"], m["text"], m["type"]) for m in page] == [(master_id, text, "text")]
    assert page[0]["from"] == {"uid": "20001", "name": "小明", "me": False}
    assert page[0]["original_time"] == "2012-12-17T08:00:00+08:00"
    assert page[0]["time"] == mirror._out(at)
    assert mirror.locate(master_id)["message"] == page[0]


@pytest.mark.parametrize(
    "arguments, found",
    [
        ({"query": "下雪"}, ["hers", "his"]),
        ({"query": "下雪 HELLO"}, ["his"]),
        ({"query": '"下雪了 hello"'}, ["his"]),
        ({"query": '说"下雪'}, ["his"]),  # JSON has a backslash between these
        ({"query": "@小红"}, ["his"]),
        ({"query": '"@小红 [表情]说"'}, ["his"]),  # JSON has another mark for a face
        ({"query": "[表情]"}, ["his"]),
        ({"query": "情]说"}, ["his"]),
        ({"query": "下雪", "chat": MIRROR}, ["his"]),
        ({"query": "下雪", "from_": "20002"}, ["hers"]),
        ({"query": "下雪", "chat": QQ}, ["message"]),
        ({"query": "summary"}, []),  # in the JSON of each post, not in its text
        ({"from_": "20001"}, ["his"]),
    ],
)
def test_search_finds_posts_by_their_text(mirror, arguments, found):
    """In the chats of all posters, if no chat is given."""
    t = yesterday(10, 0)
    ids = {
        "his": post(t, '@{uin:20002,nick:小红} [em]e100[/em]说"下雪了 hello"'),
        "hers": post(t + datetime.timedelta(minutes=1), "下雪", uin="20002"),
        "message": add(QQ, t + datetime.timedelta(minutes=2), "下雪了"),
    }
    result = mirror.search_messages(**arguments, source=None if "chat" in arguments else "qzone.mirror")
    assert [m["id"] for m in result["messages"]] == [ids[name] for name in found] and not result["has_more"]


@pytest.mark.parametrize("query, only", [("下雪", {}), ("", {"from_": "20001"}), ("", {"type": "text"})])
def test_a_search_in_all_chats_reads_posts_only_if_their_source_is_given(mirror, monkeypatch, query, only):
    t = yesterday(10, 0)
    messages, posts = [], []
    for n in range(5):
        messages.insert(0, add(QQ, t + datetime.timedelta(minutes=n), "下雪了", who="20001"))
        posts.insert(0, post(t + datetime.timedelta(minutes=n, seconds=30), "下雪了"))
    queries = []
    execute = database.obj.execute_sql
    monkeypatch.setattr(database.obj, "execute_sql", lambda sql, *a, **k: queries.append(sql) or execute(sql, *a, **k))
    for source, found in (
        (None, messages),
        ("-qzone.mirror", messages),
        ("milkice.qq", messages),
        ("blueset.wechat", []),
        ("qzone.mirror", posts),
    ):
        queries.clear()
        assert search_pages(mirror, query, limit=2, source=source, **only)[0] == found
        assert any("qzone_post" in sql for sql in queries) == (found == posts)
        note = mirror.search_messages(query, source=source, **only).get("note")
        assert note == (None if source else "QQ Zone posts were not searched; for those set source to qzone.mirror")
    assert "note" not in Reader(chats=[QQ]).search_messages(query, **only)  # may not read them


@pytest.mark.parametrize("queries", [2, 3, 4])
@pytest.mark.parametrize("arguments", [{"source": "qzone.mirror"}, {"chat": MIRROR}])
def test_a_search_cut_short_among_posts_misses_none(mirror, monkeypatch, queries, arguments):
    monkeypatch.setattr(read, "BATCH", 2)
    t = now() - datetime.timedelta(hours=1)
    words = ["hit", "miss", "miss", "hit", "miss", "hit", "hit"]
    rows = [post(t - datetime.timedelta(minutes=n), {"summary": {"summary": w}, "hit": 1}) for n, w in enumerate(words)]
    wanted, ids, page = [row for row, word in zip(rows, words) if word == "hit"], [], {"cursor": None, "since": None}
    while len(ids) < 100 and ("messages" not in page or page["has_more"]):
        page = mirror.search_messages(
            "hit", since=page["since"], until=page["cursor"], limit=2, running=Short(queries), **arguments
        )
        ids += [m["id"] for m in page["messages"]]
        assert all(m["text"] == "hit" for m in page["messages"])
    assert ids == wanted


def test_postgresql_finds_a_post_by_its_text(postgres):
    t = yesterday(10, 0)
    with database.obj:
        database.create_tables([qzone.QzonePost, qzone.QzoneAuthor])
        row, _ = post(t, "100% 下雪"), post(t, "1000 下雪")
        message = add(QQ, t, "100% 下雪")
    for source, found in (("qzone.mirror", row), (None, message)):
        assert [m["id"] for m in Reader().search_messages('"0% 下"', source=source)["messages"]] == [found]


def test_a_poster_can_be_given_by_name(mirror):
    at = yesterday(10, 0)
    his, hers = post(at, "下雪"), post(at, "下雪", uin="20002")
    assert [m["id"] for m in mirror.get_messages(MIRROR, from_="小明")["messages"]] == [his]
    assert [m["id"] for m in mirror.search_messages("下雪", from_="小红", source="qzone.mirror")["messages"]] == [hers]
    message = add(QQ, at, "下雪", who="20002")  # a poster's uid is the same in QQ
    assert [m["id"] for m in mirror.search_messages("下雪", from_="小红")["messages"]] == [message]
    with pytest.raises(ValueError, match="'小' fits several people.*: 20001 小明, 20002 小红$"):
        mirror.search_messages(from_="小")
    with pytest.raises(ValueError, match="Nobody called '小红'"):
        mirror.get_messages(MIRROR, from_="小红")
    with pytest.raises(ValueError, match="Nobody called '小明'"):
        Reader(chats=[QQ]).search_messages(from_="小明")


def test_messages_of_a_mirror_without_its_tables_stay_as_etm_has_them(reader):
    row = add(MIRROR, yesterday(10, 0), who="20001")
    (message,) = reader.get_messages(MIRROR)["messages"]
    assert (message["id"], message["text"], message["from"]["name"]) == (row, "", "20001")
    assert "original_time" not in message
    page = reader.search_messages("下雪")
    assert page["messages"] == [] and "note" not in page
    assert [(c["chat"], c["name"]) for c in reader.list_chats(query="qzone")["chats"]] == [(MIRROR, None)]


def test_chats_of_the_mirror_have_names_and_can_be_left_out(mirror):
    post(yesterday(10, 0), "下雪")
    chats = [(c["chat"], c["name"]) for c in mirror.list_chats()["chats"]]
    assert chats == [(MIRROR, "小明"), (QQ, "爬山群"), (WX, "老王")]
    assert [c["chat"] for c in mirror.list_chats(query="小明")["chats"]] == [MIRROR]
    assert [c["chat"] for c in mirror.list_chats(source="qzone.mirror")["chats"]] == [MIRROR]
    assert [c["chat"] for c in mirror.list_chats(source="-qzone.mirror")["chats"]] == [QQ, WX]
    assert [m["name"] for m in mirror.get_chat(MIRROR)["members"]] == ["小明"]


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


READS = [
    lambda reader, chat: reader.get_messages(chat),
    lambda reader, chat: reader.search_messages("x", chat),
    lambda reader, chat: reader.get_chat(chat),
    lambda reader, chat: reader.locate("x", chat),
    lambda reader, chat: reader.get_updates("昨天 00:00", [chat]),
]


@pytest.mark.parametrize("read_chat", READS)
def test_a_chat_that_does_not_exist_is_an_error(reader, read_chat):
    add(UNLISTED, yesterday(12, 0), "hi")
    for unknown in ("9", "group_9", "milkice.qq group_9", "group_"):
        with pytest.raises(ValueError, match=f"No chat '{unknown}'"):
            read_chat(reader, unknown)
    for hidden in ("3", UNLISTED):
        with pytest.raises(ValueError, match="not readable"):
            read_chat(Reader(chats=[QQ]), hidden)


def test_a_chat_without_messages_exists(reader, monkeypatch):
    TopicAssoc.create(topic_chat_id="-1007", message_thread_id="12", slave_uid=UNLISTED)
    in_memory = types.SimpleNamespace(
        cache={("milkice.qq", "group_4"): GroupChat(module_id="milkice.qq", uid="group_4")}
    )
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace(chat_manager=in_memory), raising=False)
    for chat in (QQ, UNLISTED, "milkice.qq group_4"):
        assert reader.get_messages(chat)["messages"] == []
        assert reader.get_chat(chat)["chat"] == chat


def test_a_chat_can_be_given_by_its_number(reader):
    hit = add(UNLISTED, yesterday(12, 0), "hit")
    other = add(QQ, yesterday(12, 0), "hit")
    for reads in (reader, Reader(chats=[UNLISTED])):
        for number in ("3", " group_3 "):
            assert [m["id"] for m in reads.get_messages(number)["messages"]] == [hit]
    assert [m["id"] for m in reader.search_messages("hit", "1")["messages"]] == [other]

    add("milkice.qq private_3", yesterday(12, 0), "hit")
    with pytest.raises(ValueError, match="'3' fits several chats: milkice.qq group_3, milkice.qq private_3"):
        reader.get_messages("3")
    add("milkice.qq private_1_3", yesterday(12, 0), "hit")  # who wrote from a group: 3 is that group
    assert [m["id"] for m in reader.get_messages("1")["messages"]] == [other]
    add("blueset.wechat 0a1b2c3d", yesterday(12, 0), "hit")
    with pytest.raises(ValueError, match="No chat ''"):
        reader.get_updates("昨天 00:00", [""])


def test_a_sender_can_be_given_by_name(reader, monkeypatch):
    t = yesterday(12, 0)
    minute = datetime.timedelta(minutes=1)
    people = (("10001", "Ann"), ("10002", "Annie (安妮)"), ("10003", "Bob"), ("10003", "Bobby"))
    merged = aggregate(
        QQ, [child(QQ, uid, name, "hit", t + n * minute, f"p{n}") for n, (uid, name) in enumerate(people)]
    )
    photo = add(QQ, t + 5 * minute, who="10002", file_id="photo")
    elsewhere = aggregate(UNLISTED, [child(UNLISTED, "10004", "Bob", "hit", t, "e")])
    mine = add(QQ, t + 6 * minute, "hit", who="__self__")

    def found(who, chat=QQ, reader=reader):
        ids = [m["id"] for m in reader.get_messages(chat, from_=who)["messages"]]
        assert [m["id"] for m in reader.search_messages(chat=chat, from_=who)["messages"]] == ids[::-1]
        return ids

    assert found("ann") == [f"{merged}#1"]  # exactly this name, so not Annie
    assert found("安妮") == [f"{merged}#2", photo]  # a part of the name, also for a message that has only the uid
    assert found("Bob") == [f"{merged}#3", f"{merged}#4"]  # one person under two names
    assert found("我") == [mine]
    with pytest.raises(ValueError, match=r"'Bo' fits several people.*: 10003 Bob\w*, 10004 Bob$"):
        reader.search_messages(from_="Bo")
    assert [m["id"] for m in Reader(chats=[UNLISTED]).search_messages(from_="Bo")["messages"]] == [f"{elsewhere}#1"]
    for nobody in ("Eve", "hit"):
        with pytest.raises(ValueError, match=f"Nobody called '{nobody}' was seen here in the last 30 days"):
            found(nobody)
    assert found("0a1b2c3d") == []  # as the uids in WeChat are

    # A member with no merged message there is known if ETM has them in memory.
    group = GroupChat(module_id="milkice.qq", uid="group_1", with_self=False)
    group.add_member(name="Zoe", uid="10005")
    manager = types.SimpleNamespace(cache={("milkice.qq", "group_1"): group})
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace(chat_manager=manager), raising=False)
    zoe = add(QQ, t + 7 * minute, who="10005", file_id="photo")
    assert found("Zoe") == [zoe] == [m["id"] for m in reader.search_messages(from_="Zoe")["messages"]]
    with pytest.raises(ValueError, match="Nobody"):
        found("Zoe", UNLISTED)
    with pytest.raises(ValueError, match="Nobody"):
        Reader(chats=[UNLISTED]).search_messages(from_="Zoe")


@pytest.mark.parametrize(
    ("chat", "uid"),
    [
        ("milkice.qq private_5", "private_5"),
        ("milkice.qq private_5_1", "private_5_1"),
        ("milkice.qq friend_5", "friend_5"),
        ("blueset.wechat weixin", "weixin"),
        ("blueset.wechat __invalid_1f-2e__", "__invalid_1f-2e__"),
        (QQ, "member_5"),
        (QQ, "anonymous_A/1==|匿名"),
    ],
)
def test_a_uid_is_not_looked_up_as_a_name(reader, chat, uid):
    """Of someone who has no name here: neither ETM's memory nor a merged message knows them."""
    hit = add(chat, yesterday(12, 0), "hit", who=uid)
    add(chat, yesterday(12, 1), "hit", who="__self__")
    assert reader.get_messages(chat)["messages"][0]["from"]["uid"] == uid
    for found in (
        reader.get_messages(chat, from_=uid),
        reader.search_messages(chat=chat, from_=uid),
        reader.search_messages(from_=uid),
    ):
        assert [m["id"] for m in found["messages"]] == [hit]


def test_an_id_from_another_chat_counts_as_its_time(reader):
    t = yesterday(12, 0)
    minute = datetime.timedelta(minutes=1)
    sent = [add(QQ, t + n * minute, f"hit {n}") for n in range(5)]
    other = aggregate(WX, [child(WX, "1", "老王", "hit", t + n * minute, f"w{n}") for n in (0, 2)])

    earlier = reader.get_messages(QQ, before=f"{other}#2")
    assert [m["id"] for m in earlier["messages"]] == sent[:2]
    assert earlier["note"].startswith(f"{other}#2 is a message of {WX}") and "T12:02:00" in earlier["note"]
    later = reader.get_messages(QQ, after=f"{other}#2", limit=1)
    assert [m["id"] for m in later["messages"]] == [sent[3]]
    rest = reader.get_messages(QQ, after=later["cursor"])
    assert [m["id"] for m in rest["messages"]] == sent[4:] and "note" not in rest
    found = reader.search_messages("hit", QQ, until=f"{other}#2")
    assert [m["id"] for m in found["messages"]] == sent[1::-1] and "note" in found
    with pytest.raises(ValueError, match="No message -1001.1 in milkice.qq group_1"):
        reader.get_messages(QQ, before="-1001.1")
    with pytest.raises(ValueError, match=f"No message {other}#2 in {QQ}"):
        Reader(chats=[QQ]).get_messages(QQ, before=f"{other}#2")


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


@pytest.fixture
def group(reader):
    """A topic group of QQ and UNLISTED; WX has its topic in another group."""
    for group, thread, chat in (("-1007", "11", QQ), ("-1007", "12", UNLISTED), ("-1008", "11", WX)):
        TopicAssoc.create(topic_chat_id=group, message_thread_id=thread, slave_uid=chat)
    return "-1007"


def test_topic_group_with_chat_sender_and_time_range(reader, group):
    t = yesterday(12, 0)
    hour = datetime.timedelta(hours=1)
    one = add(QQ, t, "hit one")
    two = add(UNLISTED, t + hour, "hit two", who="__self__")
    add(WX, t + 2 * hour, "hit in the other group")
    three = add(UNLISTED, t + 3 * hour, "hit three")
    four = add(QQ, t + 4 * hour, "hit four", who="__self__")
    after, before = ((t + n * hour).isoformat() + "Z" for n in (0.5, 3.5))

    def found(tool, *args, **kwargs):
        return sorted(
            (m["id"] for m in tool(*args, topic_group=group, **kwargs)["messages"]), key=[one, two, three, four].index
        )

    assert [m["id"] for m in reader.get_messages(topic_group=group)["messages"]] == [one, two, three, four]
    assert found(reader.get_messages, UNLISTED) == [two, three]
    assert found(reader.get_messages, from_="me") == [two, four]
    assert found(reader.get_messages, after=after, before=before) == [two, three]
    assert found(reader.get_messages, "https://t.me/c/7/12", after=after, before=before, from_="me") == [two]
    assert found(reader.search_messages, "HIT") == [one, two, three, four]
    assert found(reader.search_messages, "hit", "t.me/c/7/11", from_="me", since=after) == [four]
    assert found(reader.get_updates, after) == [two, three, four]
    assert found(reader.get_updates, after, chats=["t.me/c/7/12/345"]) == [two, three]

    hidden = Reader(chats=[QQ, WX])
    assert [m["id"] for m in hidden.get_messages(topic_group=group)["messages"]] == [one, four]
    assert [m["id"] for m in hidden.search_messages("hit", topic_group=group)["messages"]] == [four, one]
    assert [m["id"] for m in hidden.get_updates(after, topic_group=group)["messages"]] == [four]
    for wrong, why in (
        (lambda: hidden.get_messages("t.me/c/7/12"), "No chat has the topic"),
        (lambda: Reader(chats=[WX]).get_messages(topic_group=group), "No topic group"),
        (lambda: reader.get_messages(WX, topic_group=group), "no topic in"),
        (lambda: hidden.get_messages(topic_group=group, before=two), "No message"),
        (lambda: reader.get_messages(), "Give a chat"),
    ):
        with pytest.raises(ValueError, match=why):
            wrong()


@pytest.mark.parametrize("limit", [1, 2, 3, 50])
def test_paging_a_topic_group_gives_each_message_once(reader, group, monkeypatch, limit):
    monkeypatch.setattr(read, "BATCH", 2)  # rows of one second, and parts of one message, fall into different batches
    t = yesterday(12, 0)
    minute = datetime.timedelta(minutes=1)
    sent = [
        add(QQ, t - datetime.timedelta(days=45), "long ago"),
        add(UNLISTED, t - datetime.timedelta(days=9), "older"),
    ]
    for chat in (QQ, UNLISTED):
        parts = [child(chat, "10001", "张三", f"part {n}", t + n * minute, f"{chat}{n}") for n in range(3)]
        merged = aggregate(chat, parts)
        sent += [f"{merged}#{n}" for n in (1, 2, 3)]
        sent.append(add(chat, t, "the same second"))
    add(WX, t, "in the other group")
    sent += [add(chat, t + 5 * minute, "the end") for chat in (QQ, UNLISTED)]

    for step in ("before", "after"):
        cursor = None if step == "before" else (t - datetime.timedelta(days=46)).isoformat() + "Z"
        pages = []
        while True:
            page = reader.get_messages(topic_group=group, limit=limit, **{step: cursor})
            pages.append([m["id"] for m in page["messages"]])
            cursor = page["cursor"]
            if not page["has_more"]:
                break
        assert [m for page in (pages[::-1] if step == "before" else pages) for m in page] == sent


@pytest.mark.parametrize("limit", [1, 2, 3, 50])
def test_paging_from_a_time_gives_each_part_on_its_side_once(reader, group, monkeypatch, limit):
    """Merged messages go on over the time given and over both ends of the 30 days that one call reads."""
    monkeypatch.setattr(read, "BATCH", 2)
    border = yesterday(12, 0)
    month_ago = border + datetime.timedelta(hours=2, days=-30)
    minute = datetime.timedelta(minutes=1)
    received = {}

    def merged(chat, at, *minutes, row_time=None):
        parts = [child(chat, "10001", "张三", "hit", at + m * minute, f"{at}{m}") for m in minutes]
        message = aggregate(chat, parts, row_time and add(chat, row_time))
        received.update({f"{message}#{n}": part["received_time"] for n, part in enumerate(parts, 1)})
        return message

    def single(chat, at):
        received[add(chat, at, "hit")] = at

    merged(QQ, month_ago, -10, -5, 5, 10)
    single(QQ, border - 180 * minute)
    long = merged(QQ, border, -100, -90, -1, 1, 15)
    merged(UNLISTED, border, -30, 2)
    single(UNLISTED, border - 20 * minute)
    single(QQ, border - minute)
    # A photo that text was added to keeps the time it was saved, here after the first two parts had arrived.
    merged(QQ, border, -0.5, -0.2, 3, row_time=border + minute / 2)
    single(UNLISTED, border + 4 * minute)
    merged(QQ, border, 5, 6)

    def pages(tool, step, start, **kwargs):
        ids, cursor = [], start
        while True:
            page = tool(topic_group=group, limit=limit, **{step: cursor}, **kwargs)
            new = [m["id"] for m in page["messages"]]
            ids = new + ids if step == "before" else ids + new
            cursor = page["cursor"]
            if not page["has_more"]:
                return ids

    def text(time):
        return time.isoformat() + "Z"

    def between(low, high):
        return [message for message in received if low < received[message] < high]

    first, last = min(received.values()) - minute, now()
    assert pages(reader.get_messages, "before", None) == list(received)
    assert pages(reader.get_messages, "before", text(border)) == between(first, border)
    assert pages(reader.get_messages, "after", text(border)) == between(border, last)
    assert pages(reader.get_messages, "after", text(month_ago)) == between(month_ago, last)
    assert pages(reader.get_messages, "after", text(month_ago), before=text(border)) == between(month_ago, border)
    assert pages(reader.get_messages, "after", text(border), before=f"{long}#5") == [f"{long}#4"]

    # Turned round, the cursor of such a call leaves out nothing between its message and the time, as an id does not.
    page = reader.get_messages(topic_group=group, before=text(border), limit=4)
    rest = list(received)[list(received).index(page["messages"][0]["id"]) + 1 :]
    assert pages(reader.get_messages, "after", page["cursor"]) == rest

    search = functools.partial(reader.search_messages, "hit")
    early = border - 95 * minute
    assert pages(search, "until", None, since=text(border)) == between(border, last)[::-1]
    assert pages(search, "until", text(border), since=text(early)) == between(early, border)[::-1]

    def cut_short(**kwargs):
        return search(running=Short(1), **kwargs)

    assert pages(cut_short, "until", text(border), since=text(early)) == between(early, border)[::-1]


def assert_says_how_far(reader, page, words):
    """A page that is not full and not the last names the time its cursor goes on from."""
    place = page["cursor"].partition("@")[0]
    time = reader.row(place).time if read.MESSAGE_ID.fullmatch(place) else reader._utc(place)
    assert f"Only messages {words} {reader._out(time)} were searched" in page["incomplete"]


@pytest.mark.parametrize("step", ["before", "after"])
@pytest.mark.parametrize("where", [{"chat": QQ}, {"topic_group": "-1007"}])
def test_a_sender_who_seldom_writes_is_found_by_going_on_from_the_cursor(reader, group, step, where):
    day = datetime.timedelta(days=1)
    start = now() - 300 * day
    for n in range(60):
        add(QQ, start + n * 5 * day, "others write often")
    single = add(QQ, start + 100 * day, who="10009")
    parts = [child(QQ, uid, uid, "part", start + 180 * day, uid) for uid in ("10001", "10009")]
    theirs = [single, f"{aggregate(QQ, parts)}#2"]
    edge, words = (None, "back to") if step == "before" else ((start - day).isoformat() + "Z", "up to")

    def follow(sender, cursor):
        """The ids on all pages from the cursor on, and how many pages there were."""
        ids, pages, page = [], 0, {"has_more": True, "cursor": cursor}
        while page["has_more"]:
            page = reader.get_messages(**where, **{step: page["cursor"]}, from_=sender)
            new = [m["id"] for m in page["messages"]]
            ids, pages = new + ids if step == "before" else ids + new, pages + 1
            if page["has_more"]:
                assert_says_how_far(reader, page, words)
        assert page["cursor"] is None and "incomplete" not in page
        return ids, pages

    for sender, sent in (("10009", theirs), ("10008", [])):
        ids, pages = follow(sender, edge)
        assert ids == sent and pages >= 10  # 300 days, of which a call reads at most 30

    # When its time is up before the 30 days are read, a page says how far it got, and the next goes on from there.
    page = reader.get_messages(**where, **{step: edge}, from_="10009", running=Short(8))
    assert page["messages"] == [] and page["has_more"]
    assert_says_how_far(reader, page, words)
    assert follow("10009", page["cursor"])[0] == theirs
    page = reader.get_messages(**where, **{step: edge}, from_="10009", running=Short(0))
    assert page["messages"] == [] and page["has_more"] and "busy" in page["incomplete"]


def test_a_page_ended_by_the_30_days_or_the_rows_says_how_far_it_got(reader, monkeypatch):
    old = add(QQ, now() - datetime.timedelta(days=40), "old")
    page = reader.get_messages(QQ)
    assert page["messages"] == [] and page["has_more"]
    assert_says_how_far(reader, page, "back to")
    page = reader.get_messages(QQ, before=page["cursor"])
    assert [m["id"] for m in page["messages"]] == [old] and not page["has_more"] and "incomplete" not in page

    monkeypatch.setattr(read, "MAX_SCAN", 3)
    mine = [add(QQ, now() - datetime.timedelta(hours=n), "mine", who="__self__") for n in range(1, 5)]
    page = reader.get_messages(QQ, from_="others")
    assert page["messages"] == [] and page["cursor"] == mine[2]
    assert_says_how_far(reader, page, "back to")
    page = reader.get_messages(QQ, before=mine[2], from_="others")
    assert page["messages"] == [] and page["has_more"]
    assert_says_how_far(reader, page, "back to")
    page = reader.get_messages(QQ, before=page["cursor"], from_="others")
    assert [m["id"] for m in page["messages"]] == [old] and not page["has_more"]


def test_list_chats_with_topics_and_chats_without_a_name(reader, group, monkeypatch):
    asked = []

    def get_chat_info(chat_id):
        asked.append(chat_id)
        if chat_id == -1008:
            raise failure
        return types.SimpleNamespace(title="同学")

    bot_manager = types.SimpleNamespace(get_chat_info=get_chat_info)
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace(bot_manager=bot_manager), raising=False)
    only_logged = "blueset.wechat old_4"
    add(only_logged, now() - datetime.timedelta(days=400))
    add(QQ, now() - datetime.timedelta(hours=1))

    failure = TimedOut()
    chats = {c["chat"]: c for c in reader.list_chats()["chats"]}
    assert list(chats) == [QQ, UNLISTED, only_logged, WX]
    assert (chats[QQ]["name"], chats[QQ]["topic_id"]) == ("爬山群", "11")
    assert chats[QQ]["topic_group"] == {"id": "-1007", "title": "同学"}
    assert (chats[UNLISTED]["name"], chats[UNLISTED]["type"], chats[UNLISTED]["topic_id"]) == (None, None, "12")
    assert chats[WX]["topic_group"] == {"id": "-1008", "title": "-1008"}
    assert chats[only_logged]["topic_group"] is None and chats[only_logged]["topic_id"] is None

    failure = BadRequest("chat not found")
    for _ in range(2):
        reader.list_chats()
    assert sorted(asked) == [-1008, -1008, -1007]  # again after the time-out, not after the refusal

    assert [c["chat"] for c in reader.list_chats(topic_group=group)["chats"]] == [QQ, UNLISTED]
    assert [c["chat"] for c in reader.list_chats(query="GROUP_")["chats"]] == [QQ, UNLISTED]
    assert [c["chat"] for c in reader.list_chats(topic_group=group, active_since="昨天 00:00")["chats"]] == [QQ]
    assert [c["chat"] for c in Reader(chats=[QQ]).list_chats()["chats"]] == [QQ]
    assert [c["chat"] for c in Reader(chats=[QQ]).list_chats(topic_group=group)["chats"]] == [QQ]


def test_list_chats_does_not_wait_for_titles_that_do_not_come(reader, group, monkeypatch):
    answered = threading.Event()

    def get_chat_info(chat_id):
        if chat_id == -1008:
            answered.wait(20)
        return types.SimpleNamespace(title="同学")

    bot_manager = types.SimpleNamespace(get_chat_info=get_chat_info)
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace(bot_manager=bot_manager), raising=False)
    monkeypatch.setattr(read, "TITLES_WAIT", 0.5)

    def titles():
        return {c["chat"]: c["topic_group"]["title"] for c in reader.list_chats()["chats"] if c["topic_group"]}

    assert titles() == {QQ: "同学", UNLISTED: "同学", WX: "-1008"}
    answered.set()
    assert titles()[WX] == "同学"


SHARED = "0123456789abcdef01234567"  # the id of a post, which its key and the links to it have
KEY = f"20001_311_{SHARED}_"
WEB = "https://mobile.qzone.qq.com/l?"
CARD_LINK = f"{WEB}a=311&i={SHARED}&sharetag=1a2b&u=20001&sg=84&g=1502"
IN_APP = base64.b64encode(f"mqzone://arouse/detail?appid=311&cellid={SHARED}&oldlink=a%3Db&uin=20001".encode()).decode()


@pytest.mark.parametrize(
    "card, key",
    [
        (f"【QQ空间】\n\n看这个...\n\nhttps://example.com/p?a=4&i=1\n{CARD_LINK}&uin=20001", KEY),
        (f"[分享] 【QQ空间】\n\n看这个\n\n\nmqqapi://qzoneschema/?schema={IN_APP}", KEY),
        (json.dumps({"meta": {"news": {"jumpUrl": CARD_LINK, "tag": "QQ空间"}}}).replace("/", "\\/"), KEY),
        (f"看https://h5.qzone.qq.com/ugc/share/?subid=&res_uin=20001&cellid={SHARED}&appid=311，不错", KEY),
        (f"【QQ空间】小明 2026-12-16 21:30:05\n\n接着 {WEB}a=202&i=1700000000&u=20001\n\n{CARD_LINK}", KEY),
        (f"【QQ空间】\n\n小游戏\n\n{WEB}a=202&i=1700000000&u=20001", "20001_202_1700000000_"),
        (f"【QQ空间】\n\n日志\n\n{WEB}a=2&i=1700000000&u=20001", None),
        (f"【QQ空间相册】\n\n空间相册《春游》\n\n{WEB}a=4&albumid=V1a2&res_uin=20001", None),
        (f"【QQ空间说说】\n\n看这个\n\n{WEB}appid=311&uw=20001", None),  # some cards do not say which post
        ("mqqapi://qzoneschema/?schema=A", None),
        (f"{WEB}a=311&i=%00&u=20001", None),  # PostgreSQL takes no such character
    ],
)
def test_a_card_names_the_message_with_the_post_it_shares(reader, card, key):
    keys = (KEY, "20001_202_1700000000_", "20001_2_1700000000_")
    posts = {key: add(MIRROR, yesterday(9, 0), who="20001", slave_id=key) for key in keys}
    add(QQ, yesterday(10, 0), card)
    (message,) = reader.get_messages(QQ)["messages"]
    assert message.get("shared_post") == posts.get(key)
    assert qzone.shared(card) == (key and (MIRROR, key))


def test_every_answer_has_the_shared_post_once_it_is_sent(reader):
    at = yesterday(10, 0)
    texts = ("看这个", f"【QQ空间】\n\n看这个\n\n{CARD_LINK}")
    card = aggregate(QQ, [child(QQ, "10001", "张三", text, at, f"a{n}") for n, text in enumerate(texts)]) + "#2"

    def shared(reader):
        located = reader.locate(card)
        answers = [
            reader.get_messages(QQ)["messages"],
            reader.search_messages("看这个")["messages"],
            reader.get_updates("昨天 09:00", [QQ])["messages"],
            [located["message"], *located["before"]],
        ]
        assert [len(messages) for messages in answers] == [2] * 4
        return [{m["id"]: m["shared_post"] for m in messages if "shared_post" in m} for messages in answers]

    assert shared(reader) == [{}] * 4
    sent = add(MIRROR, yesterday(11, 0), who="20001", slave_id=KEY)
    assert shared(reader) == [{card: sent}] * 4
    assert shared(Reader(chats=[QQ])) == [{}] * 4


def test_only_an_answer_with_a_link_to_a_post_looks_for_it(reader, monkeypatch):
    lookups, rows = [], Running.rows
    monkeypatch.setattr(Running, "rows", lambda self, query, *time: lookups.append(1) or rows(self, query, *time))
    aggregate(QQ, [child(QQ, "10001", "张三", "https://user.qzone.qq.com/20001", yesterday(10, 0), "a1")])
    reader.get_messages(QQ)
    assert lookups == []
    aggregate(QQ, [child(QQ, "10001", "张三", CARD_LINK, yesterday(11, n), f"b{n}") for n in range(3)])
    reader.get_messages(QQ)
    assert lookups == [1]
