"""Sending against fake slave and master channels and ETM's own models on SQLite."""

import base64
import io
import pickle

import pytest
from efb_telegram_master import queued_log
from efb_telegram_master.db import MsgLog, database
from efb_telegram_master.message import ETMMsg
from ehforwarderbot import MsgType, coordinator
from ehforwarderbot.channel import MasterChannel, SlaveChannel
from ehforwarderbot.chat import GroupChat, PrivateChat, SelfChatMember
from peewee import SqliteDatabase
from PIL import Image

from efb_mcp_middleware import send
from efb_mcp_middleware.send import Sender, SendError

QQ = "milkice.qq group_1"
WECHAT = "blueset.wechat wxid_bob"


class FakeMaster(MasterChannel):
    channel_name, channel_emoji, channel_id = "Master", "M", "blueset.telegram"

    def __init__(self):
        self.got, self.fail = [], False

    def send_message(self, msg):
        if self.fail:
            raise RuntimeError("telegram down")
        self.got.append(msg)
        return msg

    poll = send_status = get_message_by_id = lambda *a, **k: None


class FakeSlave(SlaveChannel):
    def __init__(self, channel_id):
        self.supported_message_types = set(MsgType)
        self.channel_name, self.channel_emoji, self.channel_id = channel_id, "S", channel_id
        self.got, self.fail = [], False

    def send_message(self, msg):
        if self.fail:
            raise RuntimeError("slave offline")
        self.got.append((msg, msg.file.read() if msg.file else None))
        msg.uid = f"slave-{len(self.got)}"
        return msg

    def get_chat(self, chat_uid):
        cls = GroupChat if chat_uid.startswith("group") else PrivateChat
        return cls(channel=self, uid=chat_uid, name=chat_uid)

    get_chats = get_chat_picture = get_chat_member = get_message_by_id = lambda *a, **k: None
    poll = send_status = lambda *a, **k: None


@pytest.fixture
def world(monkeypatch, tmp_path):
    master, qq, wechat = FakeMaster(), FakeSlave("milkice.qq"), FakeSlave("blueset.wechat")
    monkeypatch.setattr(coordinator, "master", master, raising=False)
    monkeypatch.setattr(coordinator, "slaves", {"milkice.qq": qq, "blueset.wechat": wechat})
    monkeypatch.setattr(coordinator, "middlewares", [])
    database.initialize(SqliteDatabase(str(tmp_path / "tgdata.db")))
    database.create_tables([MsgLog])
    yield master, qq, wechat
    database.close()


def png_bytes():
    out = io.BytesIO()
    Image.new("RGB", (4, 4), (255, 0, 0)).save(out, "PNG")
    return out.getvalue()


def sender(**kw):
    return Sender(send_allowed_chats=["*"], **kw)


def test_refused_unless_listed(world):
    _, qq, _ = world
    with pytest.raises(SendError, match="not allowed"):
        Sender().send(QQ, text="hi")
    with pytest.raises(SendError, match="not allowed"):
        Sender(send_allowed_chats=[WECHAT]).send(QQ, text="hi")
    assert qq.got == []
    assert Sender(send_allowed_chats=[QQ]).send(QQ, text="hi")["id"] == "slave-1"


def test_rate_limit_per_chat_and_window(world, monkeypatch):
    s = sender(send_rate_per_minute=2)
    now = [1000.0]
    monkeypatch.setattr(send.time, "monotonic", lambda: now[0])
    s.send(QQ, text="1")
    s.send(QQ, text="2")
    with pytest.raises(SendError, match="rate limit"):
        s.send(QQ, text="3")
    s.send(WECHAT, text="other chat is not limited")
    now[0] += 61
    s.send(QQ, text="window passed")


def test_text_goes_to_slave_as_me(world):
    master, qq, _ = world
    result = sender().send(QQ, text="hello")
    message, _ = qq.got[0]
    assert (message.text, message.type, message.deliver_to) == ("hello", MsgType.Text, qq)
    assert isinstance(message.author, SelfChatMember) and message.chat.uid == "group_1"
    assert result == {"id": "slave-1", "chat": QQ, "echoed": False}
    assert master.got == []


def test_image_from_base64_and_path(world, tmp_path):
    _, qq, _ = world
    s = sender()
    s.send(QQ, text="caption", image=base64.b64encode(png_bytes()).decode())
    path = tmp_path / "pic.png"
    path.write_bytes(png_bytes())
    s.send(QQ, image=str(path))
    for (message, content), text in zip(qq.got, ["caption", ""]):
        assert (message.type, message.mime, message.text, content) == (MsgType.Image, "image/png", text, png_bytes())


@pytest.mark.parametrize("image", ["not base64 !!", base64.b64encode(b"plain text").decode()])
def test_bad_image_refused(world, image):
    with pytest.raises(SendError, match="image"):
        sender().send(QQ, image=image)
    assert world[1].got == []


def test_needs_text_or_image(world):
    with pytest.raises(SendError, match="text, an image"):
        sender().send(QQ)


def add_row(master_msg_id, origin=QQ, member="milkice.qq 555 group_1", misc=None, **extra):
    MsgLog.create(
        master_msg_id=master_msg_id,
        slave_message_id="q-77",
        text="the quoted words",
        slave_origin_uid=origin,
        slave_member_uid=member,
        msg_type="Text",
        sent_to="blueset.telegram",
        pickle=misc and pickle.dumps(misc),
        **extra,
    )


def test_reply_to_plain_row(world):
    _, qq, _ = world
    add_row("-100.1")
    add_row("-100.2", member="milkice.qq __self__ group_1", master_msg_id_alt="-100.20")
    sender().send(QQ, text="re", reply_to="-100.1")
    sender().send(QQ, text="re", reply_to="-100.20")
    first, second = qq.got[0][0].target, qq.got[1][0].target
    assert (first.uid, first.text, first.author.uid) == ("q-77", "the quoted words", "555")
    assert isinstance(second.author, SelfChatMember)


def test_reply_to_part_of_merged_message(world):
    _, qq, _ = world
    group = GroupChat(module_id="milkice.qq", uid="group_1", with_self=False)
    quoted = ETMMsg(uid="q-9", text="part two", chat=group, author=group, type=MsgType.Text)
    child = {
        "origin_uid": QQ,
        "source_id": "q-9",
        "author_uid": "milkice.qq 777 group_1",
        "author_name": "Carol",
        "status": "active",
        "snapshot": queued_log.encode(quoted, None),
    }
    removed = dict(child, source_id="q-8", status="removed")
    add_row("-100.3", misc={"aggregate": {"format_version": 1, "children": [removed, child]}})
    sender().send(QQ, text="re", reply_to="-100.3#2")  # numbered as message ids are: the removed part is #1
    target = qq.got[0][0].target
    assert (target.uid, target.text, target.author.uid, target.author.name) == ("q-9", "part two", "777", "Carol")
    for bad in ("-100.3", "-100.3#1", "-100.3#3"):
        with pytest.raises(SendError, match="merged message"):
            sender().send(QQ, text="re", reply_to=bad)


def test_reply_to_unknown_or_other_chat(world):
    add_row("-100.1", origin="milkice.qq group_2")
    for reply_to in ("-100.404", "-100.1", "q-77"):
        with pytest.raises(SendError, match="reply_to"):
            sender().send(QQ, text="re", reply_to=reply_to)
    assert world[1].got == []


def test_echo_only_for_listed_channels(world):
    master = world[0]
    s = sender(echo_channels=["blueset.wechat"], echo_prefix="BOT ")
    assert s.send(QQ, text="to qq")["echoed"] is False
    assert master.got == []
    result = s.send(WECHAT, text="to wechat", image=base64.b64encode(png_bytes()).decode())
    echo = master.got[0]
    assert result["echoed"] is True
    assert (echo.text, echo.uid, echo.type, echo.deliver_to) == ("BOT to wechat", "slave-1", MsgType.Image, master)
    assert isinstance(echo.author, SelfChatMember) and echo.chat.uid == "wxid_bob"
    assert echo.file.read() == png_bytes()


def test_echo_failure_is_reported_not_raised(world):
    master = world[0]
    master.fail = True
    result = sender(echo_channels=["blueset.wechat"]).send(WECHAT, text="hi")
    assert result["id"] == "slave-1" and result["echoed"] is False and "telegram down" in result["echo_error"]


def test_slave_failure_reported_and_not_echoed(world):
    master, qq, _ = world
    qq.fail = True
    with pytest.raises(SendError, match="slave offline"):
        sender(echo_channels=["milkice.qq"]).send(QQ, text="hi")
    assert master.got == []
    with pytest.raises(SendError, match="unknown chat"):
        sender().send("nobody.channel chat_1", text="hi")
