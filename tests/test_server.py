"""The MCP tools through the SDK's own client, against ETM's models on SQLite and a fake Telegram bot."""

import base64
import contextlib
import datetime
import functools
import hashlib
import io
import json
import logging
import os
import pickle
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import threading
import time
import tracemalloc
import types
from concurrent.futures import ThreadPoolExecutor
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote

import anyio
import httpx
import httpx2
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from efb_telegram_master import queued_log
from efb_telegram_master.aggregate import member_message
from efb_telegram_master.db import MsgLog, MsgLogMember, SlaveChatInfo, TopicAssoc, database
from efb_telegram_master.message import ETMMsg
from efb_telegram_master.msg_type import TGMsgType
from efb_telegram_master.outbound import RequiredSenderUnavailableError
from ehforwarderbot.chat import ChatMember, GroupChat
from ehforwarderbot.constants import MsgType
from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client
from peewee import SqliteDatabase
from PIL import ExifTags, Image
from playhouse.pool import PooledSqliteDatabase
from telegram.error import BadRequest

from efb_mcp_middleware import media, qzone, read
from efb_mcp_middleware.media import Media
from efb_mcp_middleware.read import Reader
from efb_mcp_middleware.send import Sender
from efb_mcp_middleware.server import CONCURRENT_CALLS, access_verifier, build, http_app, serve
from efb_mcp_middleware.tokens import Tokens

QQ = "milkice.qq group_1"
TOKEN = "s3cret-token"
TOOLS = {
    "list_chats",
    "get_chat",
    "get_messages",
    "search_messages",
    "locate",
    "get_updates",
    "get_media",
    "send_message",
}


def one_token():
    tokens = Tokens(Path("not-written"))
    tokens.listed = {1: {"sha256": hashlib.sha256(TOKEN.encode()).hexdigest(), "created": "2026-01-01"}}
    return tokens


class FakeBotManager:
    """Serves each file id from a local file, as a local Bot API server does, or from a URL, and fails for unknown ids
    or with the error given instead of a file."""

    def __init__(self, files):
        self.files, self.asked = files, []

    def get_file(self, file_id, *, sender_bot_id=None):
        self.asked.append((file_id, sender_bot_id))
        if file_id not in self.files:
            raise BadRequest("Wrong file_id or the file is temporarily unavailable")
        file = self.files[file_id]
        if isinstance(file, Exception):
            raise file
        size = file.stat().st_size if isinstance(file, Path) and file.exists() else None
        return types.SimpleNamespace(file_path=str(file), file_size=size)


def now():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def add(master_id, text, minutes_ago, media_type="Text", file_id=None, mime=None, misc=None, who="10001", kind=None):
    MsgLog.create(
        master_msg_id=master_id,
        slave_message_id=f"s{master_id}",
        text=text,
        slave_origin_uid=QQ,
        slave_member_uid=f"milkice.qq {who} group_1",
        media_type=media_type,
        mime=mime,
        file_id=file_id,
        msg_type=kind or ("Image" if file_id else "Text"),
        pickle=misc and pickle.dumps(misc),
        sent_to="blueset.telegram",
        time=now() - datetime.timedelta(minutes=minutes_ago),
    )


def member(source_id, kind="Text", tg_kind="Text", file_id=None, mime=None, bot_id=None, status="active", text=""):
    """A part of a merged message as ETM keeps it, with the file in Telegram if the part has kept its own."""
    group = GroupChat(module_id="milkice.qq", uid="group_1", with_self=False)
    author = ChatMember(group, uid="10001")
    message = ETMMsg(type=MsgType[kind], chat=group, author=author, uid=source_id, mime=mime, text=text)
    message.type_telegram, message.file_id, message.file_bot_id = TGMsgType(tg_kind), file_id, bot_id
    return {
        "origin_uid": QQ,
        "source_id": source_id,
        "author_uid": "milkice.qq 10001 group_1",
        "author_name": "Bob",
        "snapshot": queued_log.encode(message, None),
        "received_time": now(),
        "reply": None,
        "status": status,
    }


def merged(*children):
    """What ETM keeps of a merged message with these parts: also the text of those that are still in it, and where each
    is there."""
    visible, ranges, start = [], [], 0
    for child in children:
        if child["status"] == "active":
            visible.append(f"Bob: 06:31\n{member_message(child).text}")
            end = start + len(visible[-1])
            ranges.append({"origin_uid": QQ, "source_id": child["source_id"], "start": start, "end": end})
            start = end + 2
    return {"children": children, "confirmed_text": "\n\n".join(visible), "confirmed_ranges": ranges}


def picture(path, size, color, fmt="PNG", **save):
    Image.new("RGB", size, color).save(path, fmt, **save)
    return path


@pytest.fixture
def bot(tmp_path):
    database.initialize(SqliteDatabase(str(tmp_path / "tgdata.db")))
    database.create_tables([MsgLog, MsgLogMember, SlaveChatInfo, TopicAssoc])
    SlaveChatInfo.create(
        slave_channel_id="milkice.qq",
        slave_channel_emoji="Q",
        slave_chat_uid="group_1",
        slave_chat_name="爬山群",
        slave_chat_type="Group",
    )
    add("-1001.1", "hello world", 30)
    add("-1001.2", "a photo", 20, "Photo", "photo-id", "image/jpeg", {"file_bot_id": "777"})
    add("-1001.3", "", 10, "Document", "doc-id", "application/pdf", kind="File")
    pdf = tmp_path / "file_7.pdf"
    pdf.write_bytes(b"%PDF-1.7 " + bytes(range(256)) * 9)
    gif = tmp_path / "anim.gif"
    red, blue = Image.new("RGB", (40, 20), "red"), Image.new("RGB", (40, 20), "blue")
    red.save(gif, "GIF", save_all=True, append_images=[blue])
    add("-1001.4", "", 5, "Animation", "gif-id", "image/gif")
    add("-1001.5", "", 4, "Photo", "expired-id", "image/jpeg")
    big = picture(tmp_path / "big.png", (2000, 1000), "green")
    yield FakeBotManager({"photo-id": big, "gif-id": gif, "doc-id": pdf})
    database.close()


def server_for(bot_manager, backup=None):
    reader = Reader()
    return build(reader, Sender(), Media(reader, bot_manager, backup=backup))


@contextlib.contextmanager
def file_server(folder, asked=None, redirect=None, login=None, of_folders=200):
    """A web server of the files under ``folder``, as its address; each path asked for is added to ``asked``. With
    ``redirect`` it has no file and sends every request on to the same path there. ``login`` is the user:password it
    wants. ``of_folders`` is the status it gives for a folder, or None to hang up without one."""

    class Quiet(SimpleHTTPRequestHandler):
        def send_head(self):
            if asked is not None:
                asked.append(self.path)
            if login and self.headers["Authorization"] != f"Basic {base64.b64encode(login.encode()).decode()}":
                self.send_error(401)
                return None
            if redirect:
                self.send_response(302)
                self.send_header("Location", redirect + self.path)
                self.end_headers()
                return None
            if self.path.endswith("/") and of_folders != 200:
                if of_folders:
                    self.send_error(of_folders)
                return None
            return super().send_head()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Quiet, directory=str(folder)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


def keep(folder, base, content, md5=None):
    """Store ``content`` on the backup server with the address ``base``, which serves ``folder``, and give what the
    message log then keeps of the picture. ``md5`` is the original's if ``content`` is not the original."""
    md5 = md5 or hashlib.md5(content).hexdigest()
    path = Path(md5[:2], md5[2:4], md5)
    (folder / path).parent.mkdir(parents=True, exist_ok=True)
    (folder / path).write_bytes(content)
    return {"md5": md5, "url": f"{base}/{path}"}


def png(color, size=(40, 20)):
    out = io.BytesIO()
    Image.new("RGB", size, color).save(out, "PNG")
    return out.getvalue()


@pytest.fixture
def nas(tmp_path):
    """The backup server: its base address ``url``, ``keep(content, md5=None)``, and the paths ``asked`` of it."""
    asked = []
    with file_server(tmp_path / "nas", asked) as url:
        yield types.SimpleNamespace(url=url, asked=asked, keep=functools.partial(keep, tmp_path / "nas", url))


# The tables as the qqimg.fallback middleware makes them in its queue.sqlite.
SIGHTINGS = """CREATE TABLE image_sighting (
    id INTEGER PRIMARY KEY AUTOINCREMENT, md5 TEXT NOT NULL, appid TEXT NOT NULL DEFAULT '',
    fileid TEXT NOT NULL DEFAULT '', fileid_time INTEGER, chat_module_id TEXT NOT NULL DEFAULT '',
    chat_uid TEXT NOT NULL DEFAULT '', msg_uid TEXT NOT NULL DEFAULT '', seen_at REAL NOT NULL,
    UNIQUE(md5, fileid, chat_module_id, chat_uid, msg_uid));
CREATE INDEX idx_sighting_msg ON image_sighting(chat_module_id, chat_uid, msg_uid);
CREATE TABLE pending (
    id INTEGER PRIMARY KEY AUTOINCREMENT, hash TEXT NOT NULL, msg_uid TEXT NOT NULL, chat_module_id TEXT NOT NULL,
    chat_uid TEXT NOT NULL, next_try_at REAL NOT NULL, UNIQUE(chat_module_id, chat_uid, msg_uid));"""


def sighted(path, *rows):
    """Note pictures in the queue file at ``path``, made if it is not there: (message, MD5) or with a file id too."""
    new = not path.exists()
    with contextlib.closing(sqlite3.connect(path)) as queue, queue:
        if new:
            queue.executescript(SIGHTINGS)
        for message, md5, *fileid in rows:
            row = (md5, *(fileid or [""]), *QQ.split(" "), f"s{message}")
            queue.execute(
                "INSERT INTO image_sighting (md5, fileid, chat_module_id, chat_uid, msg_uid, seen_at)"
                " VALUES (?, ?, ?, ?, ?, 0)",
                row,
            )
    return path


def call(server, name, arguments):
    async def run():
        async with Client(server) as client:
            return await client.call_tool(name, arguments)

    return anyio.run(run)


def answer(result):
    assert not result.is_error, result.content
    text = result.content[-1].text
    assert "\n" not in text  # no indentation: JSON escapes the line breaks of a message
    return json.loads(text)


def test_each_tool_answers_in_its_shape(bot):
    server = server_for(bot)

    async def tool_names():
        async with Client(server) as client:
            return {tool.name for tool in (await client.list_tools()).tools}

    assert anyio.run(tool_names) == TOOLS
    chats = answer(call(server, "list_chats", {}))
    assert [c["chat"] for c in chats["chats"]] == [QQ] and chats["chats"][0]["messages_since"] == 5
    assert answer(call(server, "list_chats", {"source": "-milkice.qq"}))["chats"] == []
    assert [m["uid"] for m in answer(call(server, "get_chat", {"chat": QQ}))["members"]] == ["10001"]
    page = answer(call(server, "get_messages", {"chat": QQ, "from": "others", "limit": 2}))
    assert [m["id"] for m in page["messages"]] == ["-1001.4", "-1001.5"] and page["has_more"]
    assert answer(call(server, "get_messages", {"chat": QQ, "from": "me"}))["messages"] == []
    TopicAssoc.create(topic_chat_id="-1007", message_thread_id="11", slave_uid=QQ)
    for name, arguments in (
        ("list_chats", {}),
        ("get_messages", {}),
        ("search_messages", {"query": "o"}),
        ("get_updates", {"since": "昨天 00:00"}),
    ):
        assert not call(server, name, {**arguments, "topic_group": "-1007"}).is_error
        assert "No topic group" in call(server, name, {**arguments, "topic_group": "-1009"}).content[0].text
    found = answer(call(server, "search_messages", {"query": "WORLD"}))
    assert [m["id"] for m in found["messages"]] == ["-1001.1"]
    assert answer(call(server, "search_messages", {"query": "WORLD", "source": "-milkice.qq"}))["messages"] == []
    located = answer(call(server, "locate", {"ref": "t.me/c/1/2", "context": 1}))
    assert (located["message"]["id"], located["before"][0]["id"], located["after"][0]["id"]) == (
        "-1001.2",
        "-1001.1",
        "-1001.3",
    )
    since = (now() - datetime.timedelta(minutes=25)).isoformat() + "Z"
    updates = answer(call(server, "get_updates", {"since": since, "chats": [QQ]}))
    assert [m["id"] for m in updates["messages"]] == ["-1001.2", "-1001.3", "-1001.4", "-1001.5"]
    assert answer(call(server, "get_media", {"message": "-1001.3"})) == {
        "id": "-1001.3",
        "type": "Document",
        "mime": "application/pdf",
        "size": 2313,
        "url": "http://127.0.0.1:8766/media/-1001.3",
    }


def test_the_short_form_gives_each_message_as_a_row(bot):
    server = server_for(bot)
    add("-1001.6", "an answer\nin two lines", 3, misc={"target": "-1001.1"}, who="__self__")
    full = {m["id"]: m for m in answer(call(server, "get_messages", {"chat": QQ}))["messages"]}

    def short(name, **arguments):
        return answer(call(server, name, {**arguments, "short": True}))

    def row(n, *more):
        m = full[f"-1001.{n}"]
        return [m["time"], m["id"], m["from"]["name"], m["from"]["uid"], m["type"], m["text"], *more]

    columns = ["time", "id", "name", "uid", "type", "text"]
    rows = [row(1), *(row(n, {"media": True}) for n in (2, 3, 4, 5)), row(6, {"reply_to": "-1001.1", "me": True})]
    page = {"has_more": False, "cursor": None, "chat": QQ, "columns": columns, "messages": rows}
    assert short("get_messages", chat=QQ) == page
    found = short("search_messages", query="hello")
    assert (found["chat"], found["columns"], found["messages"], "since" in found) == (QQ, columns, rows[:1], True)
    located = {"chat": QQ, "columns": columns, "message": rows[1], "before": rows[:1], "after": rows[2:3]}
    assert short("locate", ref="-1001.2", context=1) == located
    assert short("locate", ref="unknown") == {"columns": columns, "candidates": []}
    assert "since was moved" in short("search_messages", query="x", since="2020-01-01")["note"]
    MsgLog.update(slave_origin_uid="milkice.qq group_2").where(MsgLog.master_msg_id == "-1001.5").execute()
    updates = short("get_updates", since=(now() - datetime.timedelta(minutes=7)).isoformat() + "Z")
    assert "chat" not in updates and updates["columns"] == ["time", "id", "chat", *columns[2:]]
    assert [r[1:3] for r in updates["messages"]] == [
        ["-1001.4", QQ],
        ["-1001.5", "milkice.qq group_2"],
        ["-1001.6", QQ],
    ]


def test_refusals_come_back_as_error_results(bot):
    server = server_for(bot)
    refused = call(server, "send_message", {"chat": QQ, "text": "hi"})
    assert refused.is_error and "not allowed" in refused.content[0].text
    wrong = call(server, "get_media", {"message": "not-an-id"})
    assert wrong.is_error and "Not a message id" in wrong.content[0].text
    unknown = call(server, "get_messages", {"chat": "12345"})
    assert unknown.is_error and "No chat '12345'" in unknown.content[0].text


def test_searches_that_read_much_take_turns_and_hold_up_no_other_call(bot, monkeypatch):
    monkeypatch.setattr(read, "SEARCH_TIME", 2)
    reader = Reader()
    search, running, go_on = reader.search_messages, threading.Event(), threading.Event()

    def search_messages(query, *args):
        if query == "first":
            running.set()
            go_on.wait(20)
        return search(query, *args)

    reader.search_messages = search_messages
    server = build(reader, Sender(), Media(reader, bot))
    waited = []

    async def run():
        async with Client(server) as client, anyio.create_task_group() as group:

            async def wait_for_a_turn(tool, arguments):
                waited.append(answer(await client.call_tool(tool, arguments)))

            group.start_soon(client.call_tool, "search_messages", {"query": "first"})
            await anyio.to_thread.run_sync(running.wait, 5)
            # More than there are calls at once. One for a sender reads much in one chat too.
            for tool, arguments in (
                ("search_messages", {"query": "hello"}),
                ("search_messages", {"type": "text"}),
                ("search_messages", {"from": "10001", "chat": QQ}),
                ("get_messages", {"from": "10001", "chat": QQ}),
            ):
                group.start_soon(wait_for_a_turn, tool, arguments)
            for arguments in ({}, {"from": "10001"}):
                found = answer(await client.call_tool("search_messages", {"query": "hello", "chat": QQ, **arguments}))
                assert [m["id"] for m in found["messages"]] == ["-1001.1"]
            for tool, arguments in (("list_chats", {}), ("get_messages", {"chat": QQ})):
                assert not (await client.call_tool(tool, arguments)).is_error
            assert not waited
            with anyio.fail_after(10):  # the time of a search runs while it waits
                while len(waited) < 4:
                    await anyio.sleep(0.05)
            go_on.set()

    anyio.run(run)
    assert all(a["messages"] == [] and a["has_more"] and "busy" in a["incomplete"] for a in waited)
    found = answer(call(server, "search_messages", {"query": "hello"}))
    assert [m["id"] for m in found["messages"]] == ["-1001.1"] and "incomplete" not in found


def test_a_search_ends_in_time_while_other_calls_hold_all_places(bot, monkeypatch):
    monkeypatch.setattr(read, "SEARCH_TIME", 2)
    reader = Reader()
    holding, go_on = threading.Semaphore(0), threading.Event()

    def list_chats(*args):
        holding.release()
        go_on.wait(10)
        return {}

    reader.list_chats = list_chats
    server = build(reader, Sender(), Media(reader, bot))
    everywhere, one_chat = {"query": "hello"}, {"query": "hello", "chat": QQ}
    refused = []

    async def run():
        async with Client(server) as client, anyio.create_task_group() as group:

            async def search(arguments):
                refused.append(await client.call_tool("search_messages", arguments))

            for _ in range(CONCURRENT_CALLS):
                group.start_soon(client.call_tool, "list_chats", {})
            for _ in range(CONCURRENT_CALLS):
                assert await anyio.to_thread.run_sync(holding.acquire, True, 5)
            with anyio.fail_after(5):  # one search over several chats also waits for the other's turn to end
                async with anyio.create_task_group() as searches:
                    for arguments in (everywhere, everywhere, one_chat):
                        searches.start_soon(search, arguments)
            go_on.set()

    anyio.run(run)
    assert all(result.is_error and "Nothing was searched" in result.content[0].text for result in refused)
    for arguments in (everywhere, one_chat):
        found = answer(call(server, "search_messages", arguments))
        assert [m["id"] for m in found["messages"]] == ["-1001.1"] and "incomplete" not in found


def test_get_media_shrinks_a_photo_fetched_by_its_owner_bot(bot):
    result = call(server_for(bot), "get_media", {"message": "-1001.2", "max_side": 512})
    image, about = result.content
    assert (image.type, image.mime_type) == ("image", "image/jpeg")
    shown = Image.open(io.BytesIO(base64.b64decode(image.data)))
    assert shown.size == (512, 256) and shown.getpixel((10, 10))[1] > 100  # green
    assert json.loads(about.text)["type"] == "Photo"
    assert bot.asked == [("photo-id", "777")]


def test_get_media_gives_an_animations_first_frame(bot):
    image = call(server_for(bot), "get_media", {"message": "-1001.4"}).content[0]
    red, _, blue = Image.open(io.BytesIO(base64.b64decode(image.data))).getpixel((20, 10))
    assert red > 200 and blue < 50


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="needs ffmpeg")
def test_get_media_takes_a_frame_of_an_animation_sent_as_video(bot, tmp_path):
    video = tmp_path / "anim.mp4"
    color = ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=c=blue:s=64x32:d=1", "-c:v", "mpeg4", str(video)]
    subprocess.run(color, check=True)
    bot.files["gif-id"] = video
    image = call(server_for(bot), "get_media", {"message": "-1001.4"}).content[0]
    red, _, blue = Image.open(io.BytesIO(base64.b64decode(image.data))).getpixel((32, 16))
    assert blue > 200 and red < 50


def test_an_unavailable_file_is_described_and_its_url_never_shown(bot, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    url = f"https://api.telegram.org/file/bot{TOKEN}/photos/file_1.jpg"
    bot.files["photo-id"] = url

    def fail(address, timeout):
        raise OSError(f"cannot reach {address}")

    monkeypatch.setattr(media.urllib.request, "urlopen", fail)
    server = server_for(bot)
    for message, reason in (("-1001.2", "try again later"), ("-1001.5", "may have expired")):
        result = call(server, "get_media", {"message": message})
        assert reason in answer(result)["error"]
        assert TOKEN not in result.content[0].text
    assert TOKEN not in caplog.text


@pytest.mark.parametrize(
    ("fmt", "mime", "kind"),
    [
        ("JPEG", "image/jpeg", "Image"),
        ("PNG", None, "Image"),
        ("GIF", "image/gif", "Animation"),
        ("PNG", "image/png", "File"),
    ],
)
def test_get_media_shows_a_picture_sent_as_a_file(bot, tmp_path, fmt, mime, kind):
    frames = {"save_all": True, "append_images": [Image.new("RGB", (600, 300), "red")]} if fmt == "GIF" else {}
    bot.files["file-id"] = picture(tmp_path / "file", (600, 300), "blue", fmt, **frames)
    add("-1001.6", "", 3, "Document", "file-id", mime, kind=kind)
    image, about = colors(call(server_for(bot), "get_media", {"message": "-1001.6", "max_side": 64}).content)
    assert image == "blue"
    assert (about["type"], about["size"]) == ("Document", bot.files["file-id"].stat().st_size)


@pytest.mark.parametrize(("fmt", "damaged", "size"), [("JPEG", False, (32, 64)), ("PNG", True, (64, 32))])
def test_get_media_turns_a_photo_file_upright_unless_its_exif_is_damaged(bot, tmp_path, fmt, damaged, size):
    exif = Image.Exif()
    exif[ExifTags.Base.Orientation] = 6  # the stored left edge is the top
    photo = Image.new("RGB", (600, 300), "blue")
    photo.paste("red", (0, 0, 300, 300))
    photo.save(tmp_path / "file", fmt, exif=b"Exif\0\0damaged" if damaged else exif)
    bot.files["file-id"] = tmp_path / "file"
    add("-1001.6", "", 3, "Document", "file-id", "image/jpeg")
    content = call(server_for(bot), "get_media", {"message": "-1001.6", "max_side": 64}).content
    assert colors(content)[0] == "red"
    assert Image.open(io.BytesIO(base64.b64decode(content[0].data))).size == size


def test_a_picture_file_that_cannot_be_shown_can_still_be_downloaded(bot, tmp_path):
    bot.files["file-id"] = tmp_path / "file"
    bot.files["file-id"].write_text("in a format nothing here reads")
    add("-1001.6", "", 3, "Document", "file-id", "image/heic", kind="File")
    about = answer(call(server_for(bot), "get_media", {"message": "-1001.6"}))
    assert "cannot be shown" in about["error"] and about["url"].endswith("/media/-1001.6")


def colors(content):
    """The answer with each picture as the color of its first pixel and each description as a dict."""
    names = {(True, False, False): "red", (False, True, False): "green", (False, False, True): "blue"}
    shown = []
    for item in content:
        if item.type == "image":
            pixel = Image.open(io.BytesIO(base64.b64decode(item.data))).getpixel((1, 1))
            shown.append(names[tuple(value > 100 for value in pixel)])
        else:
            shown.append(json.loads(item.text))
    return shown


def test_get_media_gives_the_stored_picture_of_a_message_without_one_in_telegram(bot, nas):
    content = png("blue", (600, 300))
    copy = nas.keep(content)
    add("-1001.6", "[Image download failed]", 3, misc={"images": {(QQ, "s-1001.6"): copy}})
    result = call(server_for(bot, nas.url), "get_media", {"message": "-1001.6", "max_side": 64})
    about = {"id": "-1001.6", "type": "Photo", "mime": None, "md5": copy["md5"], "size": len(content)}
    url = "http://127.0.0.1:8766/media/-1001.6"
    assert colors(result.content) == ["blue", {**about, "url": url, "copy": "original"}]
    assert Image.open(io.BytesIO(base64.b64decode(result.content[0].data))).size == (64, 32)
    assert bot.asked == []
    # With a file in Telegram too, the stored picture takes its place.
    add("-1001.7", "", 2, "Photo", "photo-id", "image/jpeg", {"images": {(QQ, "s-1001.7"): copy}})
    shown = colors(call(server_for(bot, nas.url), "get_media", {"message": "-1001.7"}).content)
    assert shown == ["blue", {**about, "id": "-1001.7", "url": url.replace(".6", ".7"), "copy": "original"}]


def test_get_media_calls_a_stored_video_a_video(bot, nas):
    contents = png("red"), b"\0\0\0\x18ftypmp42\0\0\0\0mp42isom", b"\0\0\0\x14ftypqt  \0\0\0\0qt  "
    images = {(QQ, f"s-1001.6_{n}"): nas.keep(content) for n, content in enumerate(contents, 1)}
    add("-1001.6", "an album upload", 3, misc={"images": images})
    shown = colors(call(server_for(bot, nas.url), "get_media", {"message": "-1001.6"}).content)
    assert [about["type"] for about in shown if about != "red"] == ["Photo", "Video", "Video"]


def test_get_media_gives_each_stored_picture_of_a_merged_message(bot, nas):
    red, blue = nas.keep(png("red")), nas.keep(png("blue"), md5="0f" * 16)  # blue: a re-encoded copy
    gone = {"md5": "ee" * 16, "url": f"{nas.url}/ee/ee/{'ee' * 16}"}
    children = [member(f"p{n}", status="removed" if n == 5 else "active") for n in range(1, 7)]
    images = {(QQ, "p2"): red, (QQ, "p3"): gone, (QQ, "p4"): {"md5": "never-kept"}, (QQ, "p5"): red, (QQ, "p6"): blue}
    add("-1001.7", "", 2, "Photo", "photo-id", "image/jpeg", {"aggregate": {"children": children}, "images": images})
    server = server_for(bot, nas.url)

    def get(message):
        return colors(call(server, "get_media", {"message": message}).content)

    url = "http://127.0.0.1:8766/media/-1001.7"

    def about(n, md5, **more):
        return {"id": f"-1001.7#{n}", "type": "Photo", "mime": None, "md5": md5, **more}

    def kept(n, record, color, copy):
        size = len(png(color))
        return about(n, record["md5"], size=size, url=f"{url}?part={n}", copy=copy)

    size = bot.files["photo-id"].stat().st_size
    photo = {"type": "Photo", "mime": "image/jpeg", "size": size, "url": url, "copy": "telegram"}
    not_stored = "not stored: the picture never reached Telegram and the backup server has no copy; "
    not_stored += "no further try is planned, so calling again is unlikely to help"
    failed, absent = about(3, gone["md5"], error=not_stored), about(4, "never-kept", error=not_stored)
    second, sixth = kept(2, red, "red", "original"), kept(6, blue, "blue", "re-encoded")
    every = ["green", {"id": "-1001.7", **photo}, "red", second, failed, absent, "blue", sixth]
    assert get("-1001.7") == every
    assert get("-1001.7#1") == ["green", {"id": "-1001.7#1", **photo}]
    assert get("-1001.7#6") == ["blue", sixth]
    assert get("-1001.7#4") == [absent]
    recalled = {"id": "-1001.7#5", "type": "Text", "mime": None, "note": "this part is no longer in the message"}
    assert get("-1001.7#5") == [recalled]


def test_a_picture_whose_download_failed_is_marked_and_get_media_says_what_became_of_it(bot, nas, bridge, tmp_path):
    bridge.media.backup = nas.url
    failed = "[Image download failed]"
    linked = (
        "[Image download failed locally, but receiving platform may still be able to load it]\nhttps://qq.example/1"
    )
    texts = {"words": f"「Bob：{failed}」 what was it?", "found": failed, "recorded": failed, "tried": linked}
    texts |= {"given up": failed, "unknown": failed, "several": failed, "came later": failed}
    text, ranges = "", []
    for id, body in texts.items():
        start, text = len(text), f"{text}Bob: 06:31\n{body}"
        ranges.append({"origin_uid": QQ, "source_id": f"s{id}", "start": start, "end": len(text)})
        text += "\n\n"
    children = [member(f"s{id}", text=body) for id, body in texts.items()]
    aggregate = {"children": children, "confirmed_text": text, "confirmed_ranges": ranges}
    copy, record = png("red"), nas.keep(png("blue"))
    add("-1001.7", text, 3, misc={"aggregate": aggregate, "images": {(QQ, "srecorded"): record}})
    add("-1001.8", "", 1, "Photo", "photo-id", "image/jpeg")
    MsgLog.update(slave_message_id="scame later.fill").where(MsgLog.master_msg_id == "-1001.8").execute()
    absent = {id: hashlib.md5(id.encode()).hexdigest() for id in ("tried", "given up", "several", "came later")}
    notes = [("found", nas.keep(copy)["md5"]), ("several", "ab" * 16), *absent.items()]
    bridge.media.sightings = queue = sighted(tmp_path / "queue.sqlite", *notes)
    next_try = datetime.datetime(2026, 12, 25, 13, 20, tzinfo=datetime.timezone.utc).timestamp()
    with contextlib.closing(sqlite3.connect(queue)) as notes, notes:
        row = ("hash", "stried", *QQ.split(" "), next_try)
        notes.execute(
            "INSERT INTO pending (hash, msg_uid, chat_module_id, chat_uid, next_try_at) VALUES (?,?,?,?,?)", row
        )

    listed = answer(call(bridge.server, "get_messages", {"chat": QQ}))["messages"]
    parts = {m["id"]: m for m in listed if m["id"].startswith("-1001.7#")}
    marks = [None, "failed", "backup", "failed", "failed", "failed", "failed", "failed"]
    assert [part.get("media_status") for part in parts.values()] == marks
    assert {(part["type"], part["media"]) for part in parts.values()} == {("text", False)}
    assert not any("media_status" in m for m in listed if m["id"] not in parts)

    def given(message):
        return colors(call(bridge.server, "get_media", {"message": message}).content)

    shown, about = given("-1001.7#2")
    assert (shown, about["copy"]) == ("red", "original") and "error" not in about
    assert bridge.get(about["url"].removeprefix(bridge.url)).content == copy
    assert given("-1001.7#3")[0] == "blue"
    none = "not stored: the picture never reached Telegram and the backup server has no copy; "
    unknown = "not found: the download of the picture failed and no copy of it is known; "
    over = "no further try is planned, so calling again is unlikely to help"

    def missing(n, error, **more):
        return {"id": f"-1001.7#{n}", "type": "Photo", "mime": None, "error": error, **more}

    without = [
        missing(
            4, f"{none}it is tried again, next at 2026-12-25T21:20:00+08:00: call again after that", md5=absent["tried"]
        ),
        missing(5, none + over, md5=absent["given up"]),
        missing(6, unknown + over),
        missing(7, unknown + over),
        missing(
            8,
            "not here: the picture came later, in the message sent_later_as",
            md5=absent["came later"],
            sent_later_as="-1001.8",
        ),
    ]
    for about in without:
        assert given(about["id"]) == [about]
    assert bridge.get("/media/-1001.7?part=5").status_code == bridge.get("/media/-1001.7?part=6").status_code == 404
    assert given("-1001.7")[4:] == without  # after the two with a copy
    with contextlib.closing(sqlite3.connect(queue, isolation_level=None)) as writer:
        writer.execute("BEGIN EXCLUSIVE")
        assert "try again later" in given("-1001.7#2")[0]["error"]


def test_get_media_tells_a_text_from_a_part_that_does_not_exist(bot):
    server = server_for(bot)
    note = "only text, no picture or file"
    for message in ("-1001.1", "-1001.1#1"):
        about = {"id": message, "type": "Text", "mime": None, "note": note}
        assert answer(call(server, "get_media", {"message": message})) == about
    for n in (0, 2, 99):
        result = call(server, "get_media", {"message": f"-1001.1#{n}"})
        assert result.is_error and f"No part #{n} in message -1001.1" in result.content[0].text


@pytest.mark.parametrize("merged", [False, True])
def test_pictures_of_an_album_upload_without_a_part_of_their_own_are_each_given_once(bot, nas, bridge, merged):
    bridge.media.backup = nas.url
    contents = {color: png(color, (30, 20)) for color in ("red", "green", "blue")}
    card = "s-1001.7"  # Its first picture is in Telegram; a recalled part keeps its number and is not given.
    children = [member("before"), member(card), member("gone", status="removed")] if merged else []
    images = {(QQ, card): nas.keep(contents["red"]), (QQ, f"{card}_2"): nas.keep(contents["green"])}
    images |= {(QQ, f"{card}_3"): nas.keep(contents["blue"])}
    if merged:
        images |= {(QQ, "gone"): {"md5": "ab" * 16}, (QQ, "gone_2"): {"md5": "cd" * 16}}
    misc = {"images": images} | ({"aggregate": {"children": children}} if merged else {})
    if merged:
        add("-1001.7", "", 2, misc=misc)
        numbers = ["#2", "#4", "#5"]
    else:
        add("-1001.7", "", 2, "Photo", "photo-id", "image/jpeg", misc)
        numbers = ["", "#2", "#3"]
    every = colors(call(bridge.server, "get_media", {"message": "-1001.7"}).content)
    assert every[::2] == ["red", "green", "blue"]
    assert [about["id"] for about in every[1::2]] == [f"-1001.7{number}" for number in numbers]
    for about, content in zip(every[1::2], contents.values(), strict=True):
        one = about["id"] if "#" in about["id"] else f"{about['id']}#1"  # The id without a number gives all of them.
        single = colors(call(bridge.server, "get_media", {"message": one}).content)
        assert single[1]["md5"] == about["md5"] and len(single) == 2 and about["copy"] == "original"
        assert bridge.get(single[1]["url"].removeprefix(bridge.url)).content == content


UPLOAD = "【群相册】\n\n群相册《样张》\n上传3张图片\n\nhttps://example.com/album"


def test_an_upload_names_its_pictures_by_the_ids_that_get_media_takes(bot, nas, bridge):
    bridge.media.backup = nas.url
    stored = nas.keep(png("blue"))
    photo = ("Image", "Photo", "photo-id", "image/jpeg")
    parts = [
        member("other", *photo),
        member("card", text=UPLOAD),
        member("card_1", *photo),
        member("card_2", *photo, status="removed"),
        member("second", *photo, text=UPLOAD),
        member("second_1", *photo),
    ]
    images = {(QQ, "card_3"): stored, (QQ, "other_2"): stored}
    add("-1001.7", "", 3, "Photo", "photo-id", "image/jpeg", {"aggregate": merged(*parts), "images": images})
    images = {(QQ, "s-1001.8"): stored, (QQ, "s-1001.8_2"): stored}
    add("-1001.8", UPLOAD, 2, "Photo", "photo-id", "image/jpeg", {"images": images})
    add("-1001.9", UPLOAD, 1, "Photo", "photo-id", "image/jpeg")

    messages = answer(call(bridge.server, "get_messages", {"chat": QQ}))["messages"]
    pictures = {m["id"]: m["pictures"] for m in messages if "pictures" in m}
    assert pictures == {
        "-1001.7#2": ["-1001.7#3", "-1001.7#7"],
        "-1001.7#5": ["-1001.7#5", "-1001.7#6"],
        "-1001.8": ["-1001.8#1", "-1001.8#2"],
        "-1001.9": ["-1001.9"],
    }
    for ids in pictures.values():
        files = answer(call(bridge.server, "get_media", {"message": ids}))["files"]
        assert [about["id"] for about in files if "url" in about] == ids


@pytest.fixture
def sent_again(bot, nas, bridge):
    """Message -1001.8: an upload with two pictures in Telegram and one on the backup server, and what get_media gives of
    it for an old id."""
    bridge.media.backup = nas.url
    photo = ("Image", "Photo", "photo-id", "image/jpeg")
    parts = [member("new", text=UPLOAD), member("new_1", *photo), member("new_2", *photo)]
    misc = {"aggregate": merged(*parts), "images": {(QQ, "new_3"): nas.keep(png("blue"))}}
    add("-1001.8", "", 2, "Photo", "photo-id", "image/jpeg", misc)
    return lambda old: [(f"-1001.8#{n}", old) for n in (2, 3, 4)]


def followed(server, old):
    """The ids and moved_from that locate, get_media and get_media with urls_only give for ``old``."""
    located = answer(call(server, "locate", {"ref": old}))
    shown = call(server, "get_media", {"message": old}).content
    files = answer(call(server, "get_media", {"message": old, "urls_only": True}))["files"]
    abouts = [json.loads(item.text) for item in shown if item.type == "text"]
    given = [[(about["id"], about.get("moved_from")) for about in some] for some in (abouts, files)]
    return (located["message"]["id"], located.get("moved_from")), *given


def test_the_id_of_a_part_that_was_sent_again_leads_to_the_new_message(bot, bridge, sent_again):
    old = member("old", status="redirected", text=UPLOAD) | {"replacement_master_msg_id": "-1001.8"}
    photo = member("photo", "Image", "Photo", "photo-id", "image/jpeg")
    add("-1001.6", "", 4, "Photo", "photo-id", "image/jpeg", {"aggregate": merged(old, member("a", text="words"))})
    for id in ("-1001.6", "-1001.6#1"):
        assert followed(bridge.server, id) == (("-1001.8#1", id), sent_again(id), sent_again(id))
    assert followed(bridge.server, "-1001.6#2") == (("-1001.6#2", None), *[[("-1001.6#2", None)]] * 2)
    # What else is in the message keeps its place: its id without a number gives the picture that it still has.
    add("-1001.7", "", 3, "Photo", "photo-id", "image/jpeg", {"aggregate": merged(photo, old)})
    assert followed(bridge.server, "-1001.7") == (("-1001.7#1", None), *[[("-1001.7#1", None)]] * 2)
    assert followed(bridge.server, "-1001.7#2") == (("-1001.8#1", "-1001.7#2"), *[sent_again("-1001.7#2")] * 2)


def test_an_old_id_in_the_list_of_messages_sent_again_leads_to_the_new_message(bot, bridge, sent_again):
    # The first is no longer in the log, the second still is, and the new message of the third is not.
    bridge.reader.moved = {"-1001.70": "-1001.8", "-1001.2": "-1001.8", "-1001.4": "-1001.99"}
    for id in ("-1001.70", "-1001.70#2", "-1001.2", "-1001.2#1"):
        assert followed(bridge.server, id) == (("-1001.8#1", id), sent_again(id), sent_again(id))
    assert followed(bridge.server, "-1001.4") == (("-1001.4", None), *[[("-1001.4", None)]] * 2)
    located = answer(call(bridge.server, "locate", {"ref": "-1001.70", "short": True}))
    assert located["moved_from"] == "-1001.70" and located["message"][-1]["pictures"][0] == "-1001.8#2"


def test_each_picture_of_a_merged_message_is_listed_and_given_by_its_own_id(bot, nas, bridge, tmp_path):
    bot.files |= {f"{color}-id": picture(tmp_path / color, (30, 20), color) for color in ("red", "blue")}
    children = [
        member("s-1001.7#1"),
        member("s-1001.7#2", "Image", "Photo", "red-id", "image/jpeg"),
        member("s-1001.7#3", "Image", "Photo", "photo-id", "image/jpeg", status="removed"),
        member("s-1001.7#4"),
        member("s-1001.7#5", "Animation", "Animation", "gif-id", "image/gif", "777"),
        member("s-1001.7#6", "Image", "Photo", "blue-id", "image/jpeg"),
    ]
    text = "Bob: 06:31\nwords before\nwords after"
    ranges = [
        {"origin_uid": QQ, "source_id": f"s-1001.7#{n}", "start": start, "end": end}
        for n, start, end in ((1, 0, 23), (2, 23, 23), (4, 23, 35), (5, 35, 35), (6, 35, 35))
    ]
    merged = {"children": children, "confirmed_text": text, "confirmed_ranges": ranges}
    add("-1001.7", text, 2, "Photo", "red-id", "image/jpeg", {"aggregate": merged})
    original = png("blue", (300, 200))
    bridge.media.backup = nas.url
    bridge.media.sightings = sighted(tmp_path / "queue.sqlite", ("-1001.7#6", nas.keep(original)["md5"]))

    def listed(message, tool="get_messages", **arguments):
        found = answer(call(bridge.server, tool, {"chat": QQ, **arguments}))["messages"]
        parts = [(m, m["id"].partition("#")) for m in found]
        return [(n, m["type"], m["text"], m.get("media", False)) for m, (id, _, n) in parts if id == message]

    words = ("4", "text", "words after", False)
    assert listed("-1001.7") == [
        ("1", "text", "words before", False),
        ("2", "image", "", True),
        words,
        ("5", "animation", "", True),
        ("6", "image", "", True),
    ]
    assert listed("-1001.7", "search_messages", query="WORDS after") == [words]
    # A photo to which text was added has its file only with the whole message: it is the first part's.
    photo = {"aggregate": merged | {"children": [member("s-1001.7#1"), member("s-1001.7#4")]}}
    add("-1001.8", text, 1, "Photo", "red-id", "image/jpeg", photo)
    assert listed("-1001.8") == [("1", "image", "words before", True), ("2", "text", "words after", False)]

    def given(message):
        shown, about = colors(call(bridge.server, "get_media", {"message": message}).content)
        got = bridge.get(about["url"].removeprefix(bridge.url))
        assert got.status_code == 200 and about["url"].endswith(f"?part={about['id'][-1]}")
        return shown, about["id"], about["type"], about["copy"], got.content

    red, gif = (bot.files[id].read_bytes() for id in ("red-id", "gif-id"))
    assert given("-1001.7#2") == given("-1001.7") == ("red", "-1001.7#2", "Photo", "telegram", red)
    assert given("-1001.7#5") == ("red", "-1001.7#5", "Animation", "telegram", gif)
    assert set(bot.asked) == {("red-id", None), ("gif-id", "777")}
    assert given("-1001.7#6") == ("blue", "-1001.7#6", "Photo", "original", original)
    for n in (1, 3):  # text, and a recalled picture
        assert answer(call(bridge.server, "get_media", {"message": f"-1001.7#{n}"}))["type"] == "Text"
        assert bridge.get(f"/media/-1001.7?part={n}").status_code == 404


@pytest.fixture
def many(bot, nas, bridge):
    """Message -1001.7: a text, a picture in Telegram whose original the backup server has, one that was never stored,
    one only in Telegram, one that has expired there, one that is only on the backup server, re-encoded, and a recalled
    one. It gives the content of the two on the backup server, by part number."""
    bridge.media.backup = nas.url
    kept = {2: png("red", (300, 200)), 6: png("blue", (50, 60))}
    images = {(QQ, "p2"): nas.keep(kept[2]), (QQ, "p3"): {"md5": "ab" * 16}, (QQ, "p6"): nas.keep(kept[6], "0f" * 16)}
    in_telegram = {2: "gif-id", 4: "photo-id", 5: "expired-id", 7: "photo-id"}
    children = [
        member(f"p{n}", "Image", "Photo", in_telegram[n], "image/jpeg", status="removed" if n == 7 else "active")
        if n in in_telegram
        else member(f"p{n}")
        for n in range(1, 8)
    ]
    misc = {"aggregate": {"children": children}, "images": images}
    add("-1001.7", "", 2, "Photo", "gif-id", "image/jpeg", misc)
    return kept


def test_urls_only_describes_each_file_of_a_message_without_its_picture(bot, bridge, many):
    result = call(bridge.server, "get_media", {"message": "-1001.7", "urls_only": True})
    described = answer(result)
    second, third, fourth, fifth, sixth = described["files"]
    assert len(result.content) == 1 and described["left"] == []

    def about(n, mime=None, **more):
        return {"id": f"-1001.7#{n}", "type": "Photo", "mime": mime, **more}

    def file(n, content, width, height, copy):
        size, url = len(content), f"{bridge.url}/media/-1001.7?part={n}"
        return {"size": size, "width": width, "height": height, "url": url, "copy": copy}

    telegrams = bot.files["photo-id"].read_bytes()
    md5 = hashlib.md5(many[2]).hexdigest()
    assert second == about(2, md5=md5, **file(2, many[2], 300, 200, "backup"))
    assert "not stored" in third.pop("error") and third == about(3, md5="ab" * 16)
    assert fourth == about(4, "image/jpeg", **file(4, telegrams, 2000, 1000, "telegram"))
    assert "may have expired" in fifth.pop("error") and fifth == about(5, "image/jpeg")
    assert sixth == about(6, md5="0f" * 16, **file(6, many[6], 50, 60, "backup"))
    for given, content in ((second, many[2]), (fourth, telegrams), (sixth, many[6])):
        assert bridge.get(given["url"].removeprefix(bridge.url)).content == content


def test_several_ids_are_described_in_order_and_a_wrong_one_fails_alone(bot, bridge, many):
    def described(message):
        return answer(call(bridge.server, "get_media", {"message": message, "urls_only": True}))["files"]

    merged = {about["id"]: about for about in described("-1001.7")}
    asked = ["-1001.7#6", "-1001.3", "nonsense", "-1001.99", "-1001.7#9", "-1001.1", "-1001.7#7", "-1001.7#2"]
    files = answer(call(bridge.server, "get_media", {"message": asked}))["files"]
    assert [about["id"] for about in files] == asked
    assert (files[0], files[7]) == (merged["-1001.7#6"], merged["-1001.7#2"])
    assert files[1] == answer(call(bridge.server, "get_media", {"message": "-1001.3"}))
    errors = ["Not a message id: 'nonsense'", "No message -1001.99", "No part #9 in message -1001.7"]
    assert [about["error"] for about in files[2:5]] == errors
    assert "only text" in files[5]["note"] and "no longer" in files[6]["note"]


def test_a_call_describes_a_limited_number_of_files_and_names_the_others(bridge, many, monkeypatch):
    def described(message):
        given = answer(call(bridge.server, "get_media", {"message": message}))
        return [about["id"] for about in given["files"]], given["left"]

    every = [*(f"-1001.7#{n}" for n in range(2, 7)), "-1001.2"]
    monkeypatch.setattr(media, "MAX_FILES", 3)
    assert described(["-1001.7", "-1001.2"]) == (every[:3], every[3:])
    assert described(every[3:]) == (every[3:], [])
    monkeypatch.setattr(media, "DESCRIBE_TIME", 0)
    assert described(["-1001.2", "-1001.3"]) == ([], ["-1001.2", "-1001.3"])


def test_search_by_type_looks_at_each_part_of_a_merged_message(bot):
    def merge(row, *kinds):
        """A merged message with a part of each kind. Its row has the kind of the first file."""
        children = [member(f"{row}#{n}", kind, kind if kind == "Animation" else "Photo", kind) for n, kind in kinds]
        ranges = [{"origin_uid": QQ, "source_id": c["source_id"], "start": 0, "end": 0} for c in children]
        merged = {"children": children, "confirmed_text": "", "confirmed_ranges": ranges}
        add(row, "", 2, "Photo", "red-id", "image/jpeg", {"aggregate": merged}, kind=kinds[0][1])

    merge("-1001.7", (1, "Image"), (2, "Animation"))
    merge("-1001.8", (1, "Animation"), (2, "Image"))
    add("-1001.9", "[Image download failed]", 1)
    server = server_for(bot)

    def found(**arguments):
        return [m["id"] for m in answer(call(server, "search_messages", arguments))["messages"]]

    assert found(type="animation") == ["-1001.8#1", "-1001.7#2"]
    assert found(type="image", limit=3) == ["-1001.9", "-1001.8#2", "-1001.7#1"]
    assert found(type="file") == ["-1001.3"] and found(type="voice") == []
    assert found(type="text", chat=QQ) == ["-1001.9", "-1001.1"]
    assert found(type="text", query="world", **{"from": "10001"}) == ["-1001.1"]
    for arguments, why in (({}, "Give a query"), ({"type": "picture"}, "album_upload")):
        refused = call(server, "search_messages", arguments)
        assert refused.is_error and why in refused.content[0].text


def test_a_picture_only_on_the_backup_server_has_a_url_that_gives_it_whole(bot, nas, bridge):
    bridge.media.backup = nas.url
    single, part = png("red", (300, 200)) + os.urandom(600_000), png("blue")
    unreadable = b"in a format nothing here reads"
    add("-1001.8", "[Image download failed]", 1, misc={"images": {(QQ, "s-1001.8"): nas.keep(unreadable)}})
    children = [member("p1"), member("p2")]
    images = {(QQ, "s-1001.6"): nas.keep(single)}
    add("-1001.6", "[Image download failed]", 3, misc={"images": images})
    merged = {"aggregate": {"children": children}, "images": {(QQ, "p2"): nas.keep(part)}}
    add("-1001.7", "", 2, misc=merged)
    assert "cannot be shown" in answer(call(bridge.server, "get_media", {"message": "-1001.8"}))["error"]
    for message, content in (("-1001.6", single), ("-1001.7#2", part), ("-1001.8", unreadable)):
        about = answer(call(bridge.server, "get_media", {"message": message}))
        got = bridge.get(about["url"].removeprefix(bridge.url))
        assert (got.status_code, hashlib.md5(got.content).hexdigest()) == (200, about["md5"])
        assert got.content == content and about["size"] == len(content)
        assert got.headers["content-length"] == str(len(content))
        assert got.headers["content-type"] == "application/octet-stream"
    for path in ("-1001.7", "-1001.7?part=1", "-1001.7?part=3", "-1001.7?part=0", "-1001.7?part=x", "-1001.6?part=2"):
        assert bridge.get(f"/media/{path}").status_code == 404, path


def test_the_backup_servers_copy_of_a_qq_picture_goes_before_telegrams(bot, nas, bridge, tmp_path):
    original, second, smaller = png("red", (300, 200)), png("blue"), png("blue", (30, 20))
    kept = {content: nas.keep(content)["md5"] for content in (original, second)}
    reencoded = nas.keep(smaller, md5="0f" * 16)["md5"]
    children = [member("s-1001.7"), member("p2")]
    merged = {"aggregate": {"children": children}, "images": {(QQ, "p2"): nas.keep(second)}}
    add("-1001.7", "", 2, "Photo", "photo-id", "image/jpeg", merged)
    add("-1001.8", "", 2, "Document", "photo-id", None)
    add("-1001.9", "", 2, "Photo", "photo-id", "image/jpeg")
    add("-1001.10", "", 2, "Photo", "photo-id", "image/jpeg")
    MsgLog.update(slave_origin_uid="blueset.wechat group_1").where(MsgLog.master_msg_id == "-1001.10").execute()
    bridge.media.backup = nas.url
    bridge.media.sightings = sighted(
        tmp_path / "queue #1.sqlite",
        ("-1001.2", kept[original]),
        ("-1001.2", kept[original], "file-id"),  # the same picture noted twice
        ("-1001.3", kept[original]),
        ("-1001.7", kept[original]),
        ("-1001.8", reencoded),
        ("-1001.9", kept[original]),
        ("-1001.9", kept[second]),
        ("-1001.10", kept[original]),
    )

    def downloads(message):
        """What get_media shows and says of a message, and the file from the url it gives."""
        shown, about = colors(call(bridge.server, "get_media", {"message": message}).content)
        got = bridge.get(about["url"].removeprefix(bridge.url))
        assert got.status_code == 200 and about["size"] == len(got.content) == int(got.headers["content-length"])
        return shown, about["copy"], got.content

    for message, color, content in (
        ("-1001.2", "red", original),
        ("-1001.7#1", "red", original),
        ("-1001.7#2", "blue", second),
    ):
        assert downloads(message) == (color, "original", content), message
    assert downloads("-1001.8") == ("blue", "re-encoded", smaller)
    assert bot.asked == []
    # Two pictures noted for one message: nothing tells which it is. And no other channel's pictures are looked up.
    telegrams = bot.files["photo-id"].read_bytes()
    assert downloads("-1001.9") == downloads("-1001.10") == ("green", "telegram", telegrams)
    assert bridge.get("/media/-1001.3").content == bot.files["doc-id"].read_bytes()  # not a picture


def test_telegrams_copy_is_given_when_the_original_cannot_be_had(bot, nas, bridge, tmp_path, monkeypatch):
    monkeypatch.setattr(media, "BACKUP_WAIT", 0.5)
    telegrams = bot.files["photo-id"].read_bytes()
    kept = nas.keep(png("red"))["md5"]
    bridge.media.sightings = queue = sighted(tmp_path / "queue.sqlite", ("-1001.2", kept))

    def given(copy="telegram"):
        started = time.monotonic()
        about = answer(call(bridge.server, "get_media", {"message": "-1001.2"}))
        got = bridge.get("/media/-1001.2")
        assert time.monotonic() - started < 4
        assert (got.status_code, got.content) == (200, telegrams)
        assert about["copy"] == copy and about["size"] == len(telegrams) and "error" not in about

    with socket.create_server(("127.0.0.1", 0)) as silent:  # takes the connection and never answers
        for base in (f"http://127.0.0.1:{silent.getsockname()[1]}", f"http://127.0.0.1:{free_port()}"):
            bridge.media.backup = base
            given()
    bridge.media.backup = nas.url
    assert answer(call(bridge.server, "get_media", {"message": "-1001.2"}))["copy"] == "original"
    asked = len(nas.asked)
    with contextlib.closing(sqlite3.connect(queue, isolation_level=None)) as writer:
        writer.execute("BEGIN EXCLUSIVE")
        given()
        writer.execute("ROLLBACK")
        writer.execute("DROP INDEX idx_sighting_msg")  # reading the whole table would hold up its writer
        given()
        writer.execute("DROP TABLE image_sighting")
        given()
    bridge.media.sightings = tmp_path / "absent.sqlite"
    given()
    assert not bridge.media.sightings.exists()
    bridge.media.sightings = sighted(tmp_path / "other.sqlite", ("-1001.1", kept))
    given()
    assert len(nas.asked) == asked
    sighted(bridge.media.sightings, ("-1001.2", hashlib.md5(telegrams).hexdigest()))  # not on the server
    given("original")
    assert len(nas.asked) == asked + 2


def test_only_the_backup_server_is_asked_for_a_picture_and_its_address_is_never_told(bot, nas, bridge, caplog):
    caplog.set_level(logging.DEBUG)
    elsewhere_asked = []
    content = png("red")
    absent = "Neither Telegram nor the backup server"

    def refused(message, address, status, reason):
        """get_media gives no url and /media says why, both without an address."""
        add(message, "", 3, misc={"images": {(QQ, f"s{message}"): {"md5": "ab" * 16, **address}}})
        result = call(bridge.server, "get_media", {"message": message})
        got = bridge.get(f"/media/{message}")
        assert (got.status_code, reason in got.text) == (status, True), (address, got.status_code, got.text)
        said = got.text + result.content[0].text
        assert "url" not in answer(result) and answer(result)["error"] and "127.0.0.1" not in said, said

    with file_server(nas.keep.args[0], elsewhere_asked) as elsewhere:
        bridge.media.backup = nas.url
        kept = nas.keep(content)["url"]
        name = kept.removeprefix(nas.url)
        outside = (
            kept.replace(nas.url, elsewhere),
            f"{nas.url}0{name}",
            f"{nas.url}/more{name}",
            f"{nas.url}/../{name.lstrip('/')}",
            f"{kept}?x=1",
            f"{kept[:-32]}{'g' * 32}",
            (nas.keep.args[0] / name.lstrip("/")).as_uri(),
        )
        for n, url in enumerate(outside):
            refused(f"-1001.{100 + n}", {"url": url}, 404, "not on the backup server")
        assert elsewhere_asked == [] == nas.asked
        refused("-1001.200", {}, 404, absent)
        with file_server(nas.keep.args[0], redirect=elsewhere) as redirecting:
            bridge.media.backup = redirecting
            refused("-1001.201", {"url": redirecting + name}, 503, "try again later")
        assert elsewhere_asked == []
        bridge.media.backup = nas.url
        refused("-1001.202", {"url": f"{nas.url}/ab/ab/{'ab' * 16}"}, 404, "not stored")
    bridge.media.backup = away = f"http://127.0.0.1:{free_port()}"
    refused("-1001.203", {"url": away + name}, 503, "try again later")
    bridge.media.backup = None
    refused("-1001.204", {"url": kept}, 404, "not on the backup server")
    assert "the backup server did not give a picture" in caplog.text
    assert not [address for address in (nas.url, elsewhere, redirecting, away) if address in caplog.text]


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def wait_started(running):
    for _ in range(100):
        if running.started:
            return
        time.sleep(0.05)


MIRROR_LOGIN = "reader:pass word"


def zone_post(message, folder=None, files=None, **raw):
    """A post that the QQ Zone mirror sent as ``message``, with ``files`` in its folder: their contents by the end of
    their names, <place>.<ending>."""
    add(message, "", 3)
    MsgLog.update(slave_origin_uid="qzone.mirror 20001").where(MsgLog.master_msg_id == message).execute()
    qzone.QzonePost.insert(key=f"s{message}", uin=20001, time=0, raw=json.dumps(raw)).execute()
    digest = hashlib.sha256(f"s{message}".encode()).hexdigest()
    for name, content in (files or {}).items():
        (folder / digest[:2]).mkdir(parents=True, exist_ok=True)
        (folder / digest[:2] / f"{digest}-{name}").write_bytes(content)


@pytest.fixture
def mirror(bot, bridge, tmp_path):
    """The mirror's tables, and its folder on a server that wants a login; ``asked`` has the paths asked of it."""
    database.create_tables([qzone.QzonePost, qzone.QzoneAuthor])
    folder, password, asked = tmp_path / "dav" / "zone", tmp_path / "login.env", []
    folder.mkdir(parents=True)
    password.write_text(f"QQIMG_WEBDAV_PASSWORD='{MIRROR_LOGIN.partition(':')[2]}'\n")
    with file_server(folder.parent, asked, login=MIRROR_LOGIN) as url:
        bridge.media.saved = qzone.Saved(f"{url}/zone", "reader", str(password))
        yield types.SimpleNamespace(folder=folder, url=url, asked=asked)


def zone_picture(size="1", **more):
    """A picture as QQ Zone's feed has it, or with ``videodata`` one that holds a video."""
    return {"photourl": {size: {"url": "https://qq.example/1"}}, **more}


FILM = {"videourl": "https://qq.example/2"}
MP4 = b"\0\0\0\x18ftypmp42\0\0\0\0mp42isom" + bytes(200_000)


def test_get_media_gives_each_picture_and_video_of_a_qq_zone_post(bridge, mirror):
    files = {"c0.jpg": png("red"), "p0.jpg": png("blue"), "p2.jpg": png("green"), "o0.jpg": png("blue", (30, 30))}
    files |= {"v0.mp4": MP4, "p1.mp4": MP4 + b"1", "p1.jpg": png("red"), "ov0.mp4": MP4 + b"2"}
    of_post = [zone_picture(), {"photourl": {}}, zone_picture(videodata=FILM), zone_picture("0", videodata=FILM)]
    original = {"cell_video": FILM, "cell_pic": {"picdata": [zone_picture()]}}
    card = {"picdata": zone_picture()}
    zone_post(
        "-1001.7", mirror.folder, files, cell_left_thumb=card, video=FILM, pic={"picdata": of_post}, original=original
    )
    in_order = ["c0.jpg", "v0.mp4", "p0.jpg", "p1.mp4", "p2.jpg", "ov0.mp4", "o0.jpg"]

    shown = colors(call(bridge.server, "get_media", {"message": "-1001.7"}).content)
    assert [color for color in shown if isinstance(color, str)] == ["red", "blue", "green", "blue"]
    listed = answer(call(bridge.server, "get_media", {"message": "-1001.7", "urls_only": True}))["files"]
    assert [about["id"] for about in listed] == [f"-1001.7#{n}" for n in range(1, 8)]
    assert [about for about in shown if isinstance(about, dict)] == [{**listed[0], "id": "-1001.7"}, *listed[1:]]
    for about, name in zip(listed, in_order, strict=True):
        content = files[name]
        kind = ("Video", "video/mp4") if name.endswith("mp4") else ("Photo", "image/png")
        assert (about["type"], about["mime"]) == kind, name
        assert (about["size"], about["copy"]) == (len(content), "mirror"), name
        assert bridge.get(about["url"].removeprefix(bridge.url)).content == content, name
    assert (listed[0]["width"], listed[0]["height"]) == (40, 20)
    assert answer(call(bridge.server, "get_media", {"message": "-1001.7#4"})) == listed[3]
    rest = bridge.get(listed[1]["url"].removeprefix(bridge.url), Range="bytes=150000-")
    assert (rest.status_code, rest.content) == (206, MP4[150_000:])


def test_a_file_of_a_qq_zone_post_that_cannot_be_had_is_said_to_be_missing_or_to_be_tried_later(
    bridge, mirror, tmp_path, caplog
):
    caplog.set_level(logging.DEBUG)
    zone_post(
        "-1001.7", mirror.folder, {"p0.jpg": png("red")}, pic={"picdata": [zone_picture(), zone_picture()]}, video=FILM
    )
    zone_post("-1001.8", summary={"summary": "words"})
    said = []

    def given(message, status):
        result = call(bridge.server, "get_media", {"message": message})
        got = bridge.get("/media/" + message.replace("#", "?part="))
        assert got.status_code == status
        said.extend([got.text, *(block.text for block in result.content if block.type == "text")])
        return colors(result.content)

    for message in ("-1001.8", "-1001.8#1"):
        (nothing,) = given(message, 404)
        assert nothing["note"] == "only text, no picture or file"
    assert mirror.asked == []
    film, red, _, second = given("-1001.7", 404)
    assert (red, film["type"], second["type"]) == ("red", "Video", "Photo")
    assert all(about["error"].startswith("not saved: ") and "url" not in about for about in (film, second))

    login = bridge.media.saved
    with file_server(tmp_path / "dav") as elsewhere, file_server(tmp_path, redirect=elsewhere) as redirecting:
        for wrong in (
            {"url": f"{mirror.url}/not-mounted"},
            {"url": f"http://127.0.0.1:{free_port()}/zone"},
            {"url": f"{redirecting}/zone"},
            {"user": "somebody"},
            {"password_file": str(tmp_path / "none")},
        ):
            bridge.media.saved = login._replace(**wrong)
            (about,) = given("-1001.7#2", 503)
            assert "try again later" in about["error"] and "url" not in about, wrong
    bridge.media.saved = None
    (about,) = given("-1001.7#2", 404)
    assert "no files of QQ Zone posts are saved here" in about["error"]
    said = "".join(said) + caplog.text
    assert not [secret for secret in (mirror.url, redirecting, "pass word", "login.env") if secret in said]


@pytest.mark.parametrize(
    ("of_folders", "error", "status"),
    [
        (200, "not saved: ", 404),
        (405, "not saved: ", 404),
        (404, "try again later", 503),
        (403, "try again later", 503),
        (500, "try again later", 503),
        (None, "try again later", 503),
    ],
)
def test_a_missing_file_of_a_qq_zone_post_is_not_saved_only_if_its_folder_is_there(
    bridge, mirror, of_folders, error, status
):
    zone_post("-1001.7", pic={"picdata": [zone_picture()]})
    with file_server(mirror.folder.parent, of_folders=of_folders) as url:
        bridge.media.saved = qzone.Saved(f"{url}/zone")
        about = answer(call(bridge.server, "get_media", {"message": "-1001.7"}))
        assert error in about["error"] and "url" not in about
        assert bridge.get("/media/-1001.7").status_code == status


def test_a_message_of_the_mirror_without_its_tables_has_only_text(bot, bridge):
    add("-1001.7", "", 3)
    MsgLog.update(slave_origin_uid="qzone.mirror 20001").where(MsgLog.master_msg_id == "-1001.7").execute()
    about = answer(call(bridge.server, "get_media", {"message": "-1001.7"}))
    assert about["note"] == "only text, no picture or file"


def test_http_needs_the_token_and_a_local_host(bot):
    port = free_port()
    running = serve(http_app(server_for(bot), one_token()), f"127.0.0.1:{port}")
    url = f"http://127.0.0.1:{port}/mcp"
    try:
        wait_started(running)
        hello = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        assert httpx.post(url, json=hello).status_code == 401
        assert httpx.post(url, json=hello, headers={"Authorization": "Bearer wrong"}).status_code == 401
        headers = {"Authorization": f"Bearer {TOKEN}", "Host": "evil.example"}
        assert httpx.post(url, json=hello, headers=headers).status_code == 421

        async def over_http():
            http = httpx2.AsyncClient(headers={"Authorization": f"Bearer {TOKEN}"})
            async with http, Client(streamable_http_client(url, http_client=http)) as client:
                return {tool.name for tool in (await client.list_tools()).tools}

        assert anyio.run(over_http) == TOOLS
    finally:
        running.should_exit = True


@pytest.fixture
def bridge(bot):
    """The running bridge: ``get`` a path of it, with the token unless told otherwise."""
    port = free_port()
    reader = Reader()
    media_of_bot = Media(reader, bot, f"http://127.0.0.1:{port}")
    server = build(reader, Sender(), media_of_bot)
    running = serve(http_app(server, one_token()), f"127.0.0.1:{port}")
    wait_started(running)

    def get(path, token=TOKEN, **headers):
        return httpx.get(f"{media_of_bot.url}{path}", headers={"Authorization": f"Bearer {token}", **headers})

    yield types.SimpleNamespace(get=get, url=media_of_bot.url, server=server, reader=reader, media=media_of_bot)
    running.should_exit = True


@pytest.fixture
def telegram_files(tmp_path):
    """Telegram's file server, with the bot's token in each URL, as it has it."""
    folder = tmp_path / "served" / f"bot{TOKEN}"
    folder.mkdir(parents=True)

    with file_server(folder.parent) as url:
        yield folder, f"{url}/bot{TOKEN}"


def test_a_file_is_downloaded_as_it_is_from_the_url_get_media_gives(bot, bridge, telegram_files, caplog):
    folder, address = telegram_files
    video = os.urandom(700_000)
    (folder / "video.mp4").write_bytes(video)
    bot.files["video-id"] = f"{address}/video.mp4"
    add("-1001.6", "", 3, "Video", "video-id", "video/mp4", kind="Video")
    with caplog.at_level(logging.DEBUG):
        for message, content in (("-1001.3", bot.files["doc-id"].read_bytes()), ("-1001.6", video)):
            about = answer(call(bridge.server, "get_media", {"message": message}))
            path = about["url"].removeprefix(bridge.url)
            got = bridge.get(path)
            assert (got.status_code, got.content) == (200, content)
            assert got.headers["content-length"] == str(len(content))
            assert got.headers["cache-control"] == "private, no-store"
            assert got.headers["content-type"] == "application/octet-stream"
            assert httpx.get(about["url"]).status_code == bridge.get(path, token="wrong").status_code == 401
            assert bridge.get(path, Host="evil.example").status_code == 421
            head = httpx.head(about["url"], headers={"Authorization": f"Bearer {TOKEN}"})
            assert (head.headers["content-length"], head.content) == (str(len(content)), b"")
    for secret in (TOKEN, str(bot.files["doc-id"])):
        assert secret not in "".join(r.getMessage() for r in caplog.records if r.name.startswith("efb_mcp"))


def test_a_file_sent_in_qq_has_its_name_and_a_type_by_its_ending(bot, bridge):
    unknown = "application/octet-stream"
    name = '摊位 "a"; 1.html'
    add("-1001.6", f"Sent a file\n{name}", 3, "Document", "doc-id", unknown, kind="File")
    add("-1001.7", "Sent a file\nmap.html", 3, "Document", "doc-id", "text/plain", kind="File")
    add("-1001.8", "Sent a file\nmap.svg.gz", 3, "Document", "doc-id", unknown, kind="File")
    add("-1001.9", "Sent a file\n..\\../etc/map.html", 3, "Document", "doc-id", None, kind="File")
    add("-1001.10", "a page.html", 3, "Document", "doc-id", unknown, kind="File")
    part = member("p2", "File", "Document", "doc-id", unknown, text="Sent a file\npart.html")
    add(
        "-1001.11", "", 3, "Document", "doc-id", unknown, {"aggregate": {"children": [member("p1"), part]}}, kind="File"
    )
    for message, mime, filename in (
        ("-1001.6", "text/html", name),
        ("-1001.7", "text/plain", "map.html"),
        ("-1001.8", unknown, "map.svg.gz"),
        ("-1001.9", "text/html", "map.html"),
        ("-1001.10", unknown, None),
        ("-1001.11#2", "text/html", "part.html"),
    ):
        about = answer(call(bridge.server, "get_media", {"message": message}))
        assert (about["mime"], about.get("filename")) == (mime, filename), message
        got = bridge.get(about["url"].removeprefix(bridge.url))
        assert got.content == bot.files["doc-id"].read_bytes()
        assert got.headers["content-type"] == unknown
        sent = got.headers.get("content-disposition", "")
        assert unquote(sent.partition("filename*=UTF-8''")[2]) == (filename or "")
        if message == "-1001.6":
            assert sent.startswith('attachment; filename="__ _a__ 1.html"; ')


def test_a_download_that_was_cut_goes_on_where_it_stopped(bot, bridge, nas, telegram_files, tmp_path):
    bridge.media.backup = nas.url
    folder, address = telegram_files
    content = os.urandom(3_000_000)
    size = len(content)
    for place in (tmp_path / "page.html", folder / "video.mp4"):
        place.write_bytes(content)
    bot.files |= {"page-id": tmp_path / "page.html", "video-id": f"{address}/video.mp4"}
    add("-1001.6", "", 3, "Document", "page-id", "text/html", kind="File")
    add("-1001.7", "", 3, "Video", "video-id", "video/mp4", kind="Video")
    add("-1001.8", "[Image download failed]", 3, misc={"images": {(QQ, "s-1001.8"): nas.keep(content)}})
    for path in ("/media/-1001.6", "/media/-1001.7", "/media/-1001.8"):  # on the disk, over HTTP, on the backup server
        with httpx.stream("GET", bridge.url + path, headers={"Authorization": f"Bearer {TOKEN}"}) as got:
            start = next(got.iter_bytes())
        rest = bridge.get(path, Range=f"bytes={len(start)}-")
        assert 0 < len(start) < size and rest.status_code == 206
        assert rest.headers["content-range"] == f"bytes {len(start)}-{size - 1}/{size}"
        assert rest.headers["content-length"] == str(size - len(start))
        assert hashlib.md5(start + rest.content).digest() == hashlib.md5(content).digest()
    for asked, first, end in (
        ("5-5", 5, 6),
        (f"9-{size + 5}", 9, size),
        ("-7", size - 7, size),
        (f"-{size + 1}", 0, size),
    ):
        got = bridge.get(path, Range=f"bytes={asked}")
        assert (got.status_code, got.content) == (206, content[first:end]), asked
        assert got.headers["content-range"] == f"bytes {first}-{end - 1}/{size}"
    for asked in (f"{size}-", "-0"):
        got = bridge.get(path, Range=f"bytes={asked}")
        assert (got.status_code, got.headers["content-range"]) == (416, f"bytes */{size}"), asked
    for headers in ({"Range": "bytes=0-1,5-6"}, {"Range": "bytes=6-5"}, {"Range": "bytes=-"}, {"Range": "lines=1-2"}):
        assert bridge.get(path, **headers).status_code == 200, headers
    got = bridge.get(path, **{"Range": "bytes=5-", "If-Range": '"another version"'})
    assert (got.status_code, got.content) == (200, content)


def test_a_picture_that_has_two_copies_is_never_put_together_from_both(bot, nas, bridge, tmp_path):
    original, telegrams = png("red", (300, 200)), bot.files["photo-id"].read_bytes()
    bridge.media.backup, bridge.media.sightings = nas.url, tmp_path / "queue.sqlite"
    sighted(bridge.media.sightings, ("-1001.2", nas.keep(original)["md5"]))

    def rest():
        got = bridge.get("/media/-1001.2", Range="bytes=5-")
        assert "accept-ranges" not in got.headers
        return got.status_code, got.content

    assert rest() == (200, original)
    bridge.media.sightings.write_bytes(b"cannot be read")
    assert rest() == (200, telegrams)
    bridge.media.sightings = None  # nothing is known of another copy
    assert bridge.get("/media/-1001.2", Range="bytes=5-").content == telegrams[5:]


def test_a_download_that_is_refused_says_why(bot, bridge):
    bridge.reader.chats = [QQ]
    add("-1002.1", "", 3, "Document", "doc-id", "application/pdf", kind="File")
    MsgLog.update(slave_origin_uid="milkice.qq private_2").where(MsgLog.master_msg_id == "-1002.1").execute()
    bot.files["gone-id"] = RequiredSenderUnavailableError("Saved media acquisition bot is unavailable.")
    bot.files["slow-id"] = TimeoutError(f"https://api.telegram.org/bot{TOKEN}/getFile")
    bot.files["lost-id"] = Path(__file__).parent / TOKEN  # deleted between Telegram's answer and the read
    for n, name in ((6, "gone-id"), (7, "slow-id"), (8, "lost-id")):
        add(f"-1001.{n}", "", 3, "Document", name, "application/pdf", kind="File")
    for message, status, reason in (
        ("-1001.3.jpg", 404, "Not a message id"),
        ("-1001.3%231", 404, "Not a message id"),
        ("-1001.3%20", 404, "Not a message id"),
        ("%2e%2e%2fmcp", 404, ""),
        ("-1001.999", 404, "No message"),
        ("-1002.1", 404, "No message"),
        ("-1001.1", 404, "has no file"),
        ("-1001.5", 410, "may have expired"),
        ("-1001.6", 410, "bot that holds the file is gone"),
        ("-1001.7", 503, "try again later"),
        ("-1001.8", 503, "try again later"),
    ):
        got = bridge.get(f"/media/{message}")
        assert (got.status_code, reason in got.text) == (status, True), (message, got.status_code, got.text)
        assert TOKEN not in got.text
        assert not reason or got.headers["cache-control"] == "private, no-store"


def test_a_large_file_is_sent_in_pieces_without_a_database_connection(bot, bridge, tmp_path):
    size = 64 * 1024 * 1024
    bot.files["doc-id"] = tmp_path / "large.bin"
    with bot.files["doc-id"].open("wb") as file:
        file.truncate(size)
    database.close()
    # One connection for everybody: a second user fails at once while a first one keeps it.
    database.initialize(PooledSqliteDatabase(str(tmp_path / "tgdata.db"), max_connections=1, check_same_thread=False))
    headers = {"Authorization": f"Bearer {TOKEN}"}
    tracemalloc.start()
    try:
        with httpx.stream("GET", f"{bridge.url}/media/-1001.3", headers=headers) as got:
            pieces = got.iter_bytes()
            received = len(next(pieces))
            chats = call(bridge.server, "list_chats", {})  # while the rest of the file waits
            assert not chats.is_error, chats.content
            received += sum(map(len, pieces))
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert received == size
    assert peak < 16 * 1024 * 1024


TEAM, AUD, PUBLIC = "team.example.com", "aud-tag", "efb.example.org"


@pytest.fixture
def access(monkeypatch):
    """Makes tokens as Cloudflare Access does; the team's JWKS is a stub that counts its fetches."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    fetched = []

    def jwks(self):
        fetched.append(self.uri)
        return {"keys": [{**json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key())), "kid": "k1"}]}

    monkeypatch.setattr(jwt.PyJWKClient, "fetch_data", jwks)

    def make(signing=key, **claims):
        claims = {"aud": [AUD], "iss": f"https://{TEAM}", "exp": time.time() + 60, **claims}
        return jwt.encode({k: v for k, v in claims.items() if v is not None}, signing, "RS256", {"kid": "k1"})

    make.fetched = fetched
    return make


def test_http_accepts_a_valid_access_token_besides_a_bearer_token(bot, access):
    port = free_port()
    app = http_app(server_for(bot), one_token(), PUBLIC, access_verifier(TEAM, AUD, []))
    running = serve(app, f"127.0.0.1:{port}")
    url = f"http://127.0.0.1:{port}/mcp"
    try:
        wait_started(running)

        hello = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "t", "version": "1"},
            },
        }

        def status(**headers):
            headers["Accept"] = "application/json, text/event-stream"
            return httpx.post(url, json=hello, headers=headers).status_code

        def sent(token):
            return {"Host": PUBLIC, "Cf-Access-Jwt-Assertion": token}

        assert status(**sent(access())) == 200
        assert status(**sent(access(aud=["other"]))) == 401
        assert status(**sent(access(iss="https://other.example.com"))) == 401
        assert status(**sent(access(exp=time.time() - 10))) == 401
        assert status(**sent(access(exp=None))) == 401
        forged = access(signing=rsa.generate_private_key(public_exponent=65537, key_size=2048))
        assert status(**sent(forged)) == 401
        assert status(**sent("not a token")) == 401
        assert status(Host=PUBLIC) == 401
        assert status(Authorization=f"Bearer {TOKEN}", Host=PUBLIC) != 401
        assert status(Authorization=f"Bearer {TOKEN}", **sent("not a token")) == 200
        assert status(Authorization=f"bearer {TOKEN}") == 200
        assert status(Authorization=f"Bearer {TOKEN}", Host="evil.example") == 421
        assert len(access.fetched) == 1  # the key set is cached, not fetched per request
    finally:
        running.should_exit = True


def test_a_client_let_in_by_an_access_token_gets_the_url_without_a_key(bot, access):
    port = free_port()
    running = serve(http_app(server_for(bot), one_token(), PUBLIC, access_verifier(TEAM, AUD, [])), f"127.0.0.1:{port}")

    async def get_media():
        http = httpx2.AsyncClient(headers={"Cf-Access-Jwt-Assertion": access()})
        async with http, Client(streamable_http_client(f"http://127.0.0.1:{port}/mcp", http_client=http)) as client:
            return await client.call_tool("get_media", {"message": "-1001.3"})

    try:
        wait_started(running)
        assert answer(anyio.run(get_media))["url"] == "http://127.0.0.1:8766/media/-1001.3"
    finally:
        running.should_exit = True


@pytest.fixture(autouse=True)
def access_log():
    log = logging.getLogger("efb_mcp_middleware.access")
    state = log.level, log.propagate, list(log.handlers)
    yield log
    log.setLevel(state[0])
    log.propagate = state[1]
    log.handlers[:] = state[2]


def post_one_access_and_one_bearer_request(bot, access):
    """Send one request with an Access token and one with the bearer; return the Access token."""
    port = free_port()
    running = serve(http_app(server_for(bot), one_token(), PUBLIC, access_verifier(TEAM, AUD, [])), f"127.0.0.1:{port}")
    try:
        wait_started(running)
        url = f"http://127.0.0.1:{port}/mcp"
        token = access(email="me@example.com")
        hello = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "t", "version": "1"},
            },
        }
        headers = {"Host": PUBLIC, "Accept": "application/json, text/event-stream"}
        httpx.post(url, json=hello, headers={**headers, "Cf-Access-Jwt-Assertion": token})
        httpx.post(url, json=hello, headers={**headers, "Authorization": f"Bearer {TOKEN}"})
        return token
    finally:
        running.should_exit = True


def test_a_request_admitted_by_an_access_token_is_logged_once_where_info_is_enabled(bot, access, access_log, caplog):
    with caplog.at_level(logging.INFO):
        token = post_one_access_and_one_bearer_request(bot, access)
    assert [r.getMessage() for r in caplog.records if r.name == "efb_mcp_middleware.access"] == [
        "Access user me@example.com: POST"
    ]
    assert token not in caplog.text
    assert not access_log.handlers


def test_that_line_reaches_stderr_under_efbs_default_logging(bot, access, access_log, capsys):
    # Root logging is at WARNING, as EFB leaves it without --verbose, so INFO would otherwise be dropped.
    token = post_one_access_and_one_bearer_request(bot, access)
    err = capsys.readouterr().err
    assert err.splitlines() == ["Access user me@example.com: POST"]
    assert token not in err


def test_access_tokens_are_ignored_unless_configured(bot, access):
    port = free_port()
    running = serve(http_app(server_for(bot), one_token()), f"127.0.0.1:{port}")
    try:
        wait_started(running)
        url = f"http://127.0.0.1:{port}/mcp"
        headers = {"Cf-Access-Jwt-Assertion": access()}
        assert httpx.post(url, json={"jsonrpc": "2.0", "id": 1, "method": "ping"}, headers=headers).status_code == 401
        assert not access.fetched
    finally:
        running.should_exit = True


def test_access_tokens_can_be_limited_to_listed_users(access):
    verify = access_verifier(TEAM, AUD, ["Me@Example.com"])
    assert verify(access(email="me@example.com"))
    assert not verify(access(email="other@example.com"))
    assert not verify(access())


def test_unix_socket_is_private_and_needs_the_token(bot, tmp_path):
    path = tmp_path / "mcp.sock"
    stale = socket.socket(socket.AF_UNIX)  # what a killed run leaves behind
    stale.bind(str(path))
    stale.close()
    running = serve(http_app(server_for(bot), one_token()), f"unix:{path}")
    try:
        wait_started(running)
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        url = "http://127.0.0.1:8766/mcp"  # what an `ssh -L 8766:<socket>` tunnel presents
        hello = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        with httpx.Client(transport=httpx.HTTPTransport(uds=str(path))) as http:
            assert http.post(url, json=hello).status_code == 401
            headers = {"Authorization": f"Bearer {TOKEN}", "Host": "evil.example"}
            assert http.post(url, json=hello, headers=headers).status_code == 421

        async def over_socket():
            http = httpx2.AsyncClient(
                transport=httpx2.AsyncHTTPTransport(uds=str(path)), headers={"Authorization": f"Bearer {TOKEN}"}
            )
            async with http, Client(streamable_http_client(url, http_client=http)) as client:
                tools = {tool.name for tool in (await client.list_tools()).tools}
                chats = await client.call_tool("list_chats", {})
                return tools, chats

        tools, chats = anyio.run(over_socket)
        assert tools == TOOLS
        assert not chats.is_error
    finally:
        running.should_exit = True


def test_unix_socket_does_not_replace_a_regular_file(bot, tmp_path, caplog):
    path = tmp_path / "mcp.sock"
    path.write_text("not a socket")
    assert serve(http_app(server_for(bot), one_token()), f"unix:{path}") is None
    assert path.read_text() == "not a socket"
    assert "cannot listen" in caplog.text


def relay_params(tmp_path, listen, token):
    """The relay as an agent's ssh session would start it: its settings come from the bridge's config file."""
    config = tmp_path / "data" / "profiles" / "default" / "mcp.bridge" / "config.yaml"
    config.parent.mkdir(parents=True)
    config.write_text(f"token: {token}\nlisten: {listen}\n")
    env = {**os.environ, "EFB_DATA_PATH": str(tmp_path / "data")}
    return StdioServerParameters(
        command=sys.executable,
        args=["-c", "from efb_mcp_middleware.relay import main; main()"],
        env=env,
        cwd=Path(__file__).parent.parent,
    )


def test_stdio_relay_reaches_the_bridge_on_its_unix_socket(bot, tmp_path):
    path = tmp_path / "mcp.sock"
    running = serve(http_app(server_for(bot), one_token()), f"unix:{path}")

    async def through_relay(params):
        async with Client(stdio_client(params)) as client:
            tools = {tool.name for tool in (await client.list_tools()).tools}
            return tools, await client.call_tool("list_chats", {})

    try:
        wait_started(running)
        tools, chats = anyio.run(through_relay, relay_params(tmp_path, f"unix:{path}", TOKEN))
        assert tools == TOOLS
        assert [chat["name"] for chat in json.loads(chats.content[-1].text)["chats"]] == ["爬山群"]
    finally:
        running.should_exit = True


def test_stdio_relay_waits_for_a_call_longer_than_five_seconds(bot, tmp_path):
    path = tmp_path / "mcp.sock"
    server = server_for(bot)

    def slow() -> str:
        """Answers after six seconds."""
        time.sleep(6)
        return "done"

    server.add_tool(slow, structured_output=False)
    running = serve(http_app(server, one_token()), f"unix:{path}")

    async def through_relay(params):
        async with Client(stdio_client(params)) as client:
            return await client.call_tool("slow", {})

    try:
        wait_started(running)
        result = anyio.run(through_relay, relay_params(tmp_path, f"unix:{path}", TOKEN))
        assert result.content[-1].text == "done"
    finally:
        running.should_exit = True


def test_stdio_relay_exits_when_stdin_closes(bot, tmp_path):
    path = tmp_path / "mcp.sock"
    running = serve(http_app(server_for(bot), one_token()), f"unix:{path}")
    try:
        wait_started(running)
        params = relay_params(tmp_path, f"unix:{path}", TOKEN)
        relay = subprocess.Popen(
            [params.command, *params.args],
            env=params.env,
            cwd=params.cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )
        relay.stdin.close()
        assert relay.wait(timeout=30) == 0
    finally:
        running.should_exit = True


def start_relay(params):
    """The relay with its stdin left open, as an agent that is still connected keeps it."""
    env = {**params.env, "PYTHONWARNINGS": "ignore:pkg_resources is deprecated"}  # ehforwarderbot's, on import
    pipes = {"stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
    return subprocess.Popen([params.command, *params.args], env=env, cwd=params.cwd, **pipes)


def send(relay, id, method, params=None):
    message = {
        "jsonrpc": "2.0",
        "method": method,
        **({"id": id} if id else {}),
        **({"params": params} if params else {}),
    }
    relay.stdin.write(json.dumps(message).encode() + b"\n")
    relay.stdin.flush()


HELLO = {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}


@pytest.mark.parametrize("way", ["cancel notice", "lost connection", "lost connection, protocol 2026-07-28"])
def test_a_search_is_stopped_when_its_client_gives_up(bridge, way):
    started, stopped = threading.Event(), threading.Event()

    def search_messages(*args):
        started.set()
        while not args[-1].stopped and args[-1].left() > 0:
            time.sleep(0.01)
        if args[-1].stopped:
            stopped.set()

    bridge.reader.search_messages = search_messages
    headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/json, text/event-stream"}
    search = {"name": "search_messages", "arguments": {"query": "x"}}
    with httpx.Client(headers=headers, timeout=20) as http, ThreadPoolExecutor() as threads:

        def post(method, params, **id):
            return http.post(f"{bridge.url}/mcp", json={"jsonrpc": "2.0", "method": method, "params": params, **id})

        if way.endswith("2026-07-28"):
            meta = {"protocolVersion": "2026-07-28", "clientInfo": HELLO["clientInfo"], "clientCapabilities": {}}
            search["_meta"] = {f"io.modelcontextprotocol/{key}": value for key, value in meta.items()}
            method = {"Mcp-Method": "tools/call", "Mcp-Name": "search_messages"}
            http.headers.update({"Mcp-Protocol-Version": "2026-07-28", **method})
        else:
            session = post("initialize", HELLO, id=1).headers["Mcp-Session-Id"]
            http.headers.update({"Mcp-Protocol-Version": HELLO["protocolVersion"], "Mcp-Session-Id": session})
            post("notifications/initialized", {})
        if way == "cancel notice":
            threads.submit(post, "tools/call", search, id=2)
            assert started.wait(5)
            post("notifications/cancelled", {"requestId": 2})
        else:
            http.timeout = 1
            with pytest.raises(httpx.ReadTimeout):
                post("tools/call", search, id=2)
        assert started.is_set() and stopped.wait(2)


def test_stdio_relay_says_why_and_exits_when_there_is_no_bridge(tmp_path):
    path = tmp_path / "mcp.sock"
    relay = start_relay(relay_params(tmp_path, f"unix:{path}", TOKEN))
    try:
        send(relay, 1, "initialize", HELLO)
        assert relay.wait(timeout=10) != 0
        error = relay.stderr.read().decode()
        assert error == f"efb-mcp-stdio: cannot reach the bridge at unix:{path}: [Errno 2] No such file or directory\n"
    finally:
        relay.kill()


def test_stdio_relay_exits_when_the_bridge_stops(bot, tmp_path):
    path = tmp_path / "mcp.sock"
    running = serve(http_app(server_for(bot), one_token()), f"unix:{path}")
    try:
        wait_started(running)
        relay = start_relay(relay_params(tmp_path, f"unix:{path}", TOKEN))
        send(relay, 1, "initialize", HELLO)
        assert json.loads(relay.stdout.readline())["id"] == 1
        send(relay, None, "notifications/initialized")
        send(relay, 2, "tools/call", {"name": "list_chats", "arguments": {}})
        assert json.loads(relay.stdout.readline())["id"] == 2
        running.should_exit = True
        for _ in range(100):
            with socket.socket(socket.AF_UNIX) as probe:
                if probe.connect_ex(str(path)) != 0:
                    break
            time.sleep(0.05)
        send(relay, 3, "tools/call", {"name": "list_chats", "arguments": {}})
        assert relay.wait(timeout=10) != 0
        assert relay.stderr.read().decode().startswith(f"efb-mcp-stdio: cannot reach the bridge at unix:{path}: ")
    finally:
        running.should_exit = True
        relay.kill()


def test_stdio_relay_exits_when_the_bridge_stops_and_the_next_message_is_a_notification(bot, tmp_path):
    path = tmp_path / "mcp.sock"
    running = serve(http_app(server_for(bot), one_token()), f"unix:{path}")
    try:
        wait_started(running)
        relay = start_relay(relay_params(tmp_path, f"unix:{path}", TOKEN))
        send(relay, 1, "initialize", HELLO)
        assert json.loads(relay.stdout.readline())["id"] == 1
        send(relay, None, "notifications/initialized")
        send(relay, 2, "tools/call", {"name": "list_chats", "arguments": {}})
        assert json.loads(relay.stdout.readline())["id"] == 2
        running.should_exit = True
        for _ in range(100):
            with socket.socket(socket.AF_UNIX) as probe:
                if probe.connect_ex(str(path)) != 0:
                    break
            time.sleep(0.05)
        send(relay, None, "notifications/cancelled", {"requestId": 1})
        assert relay.wait(timeout=10) != 0
        error = relay.stderr.read().decode()
        assert error.startswith(f"efb-mcp-stdio: cannot reach the bridge at unix:{path}: ")
        assert error.count("\n") == 1
    finally:
        running.should_exit = True
        relay.kill()
