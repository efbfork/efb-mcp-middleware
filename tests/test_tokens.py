"""/mcp in Telegram and the tokens it manages: PTB's own Application and Bot with only the network replaced, handlers in
the groups ETM uses, and the bridge as EFB starts it."""

import asyncio
import json
import logging
import os
import re
import stat
import types

import httpx
import pytest
import telegram
from ehforwarderbot import coordinator
from telegram.ext import Application, MessageHandler, TypeHandler, filters
from telegram.request import BaseRequest

import efb_mcp_middleware
from efb_mcp_middleware.tokens import Tokens

ADMIN, OTHER = 11, 22
PRIVATE = {"id": ADMIN, "type": "private"}
GROUP = {"id": -1007, "type": "supergroup"}
TOPIC = {"message_thread_id": 5, "is_topic_message": True}
SECRET = re.compile(r"<code>([\w-]{43})</code>")


class Network(BaseRequest):
    """Telegram's side: keeps what was sent. ``broken`` maps a chat id to the answer (status, body) it gets instead, in
    which TEXT stands for the message."""

    read_timeout = 5

    def __init__(self):
        self.sent, self.broken = [], {}

    async def initialize(self):
        pass

    async def shutdown(self):
        pass

    async def do_request(self, url, method, request_data=None, **timeouts):
        if url.endswith("/getMe"):
            return 200, b'{"ok": true, "result": {"id": 1, "is_bot": true, "first_name": "b", "username": "etmbot"}}'
        message = request_data.parameters
        if message["chat_id"] in self.broken:
            status, body = self.broken[message["chat_id"]]
            return status, body.replace("TEXT", message["text"]).encode()
        self.sent.append(message)
        chat = {"id": message["chat_id"], "type": "private"}
        result = {"message_id": 9, "date": 0, "chat": chat, "text": message["text"]}
        return 200, json.dumps({"ok": True, "result": result}).encode()


REFUSED = (403, '{"ok": false, "error_code": 403, "description": "Forbidden: bot was blocked by the user"}')


class Efb:
    """EFB with ETM's bot and the bridge, on a unix socket."""

    def __init__(self, path, monkeypatch):
        self.network, self.passed_on = Network(), []
        self.folder = path / "profiles" / "default" / "mcp.bridge"
        self.folder.mkdir(parents=True)
        self.file, self.socket = self.folder / "tokens.json", path / "mcp.sock"
        config = f"listen: unix:{self.socket}\ntoken: from-the-config-file\npublic_host: efb.example.org\n"
        (self.folder / "config.yaml").write_text(config)
        monkeypatch.setenv("EFB_DATA_PATH", str(path))
        bot = telegram.Bot("1:x", request=self.network, get_updates_request=Network())
        self.app = Application.builder().bot(bot).job_queue(None).build()
        self.app.add_handler(MessageHandler(~filters.User(user_id=[ADMIN]), self.note("ignored")))
        self.app.add_handler(MessageHandler(filters.TEXT, self.note("linked chat")))
        self.app.add_handler(TypeHandler(telegram.Update, self.note("-1")), group=-1)
        self.app.add_handler(TypeHandler(telegram.Update, self.note("-2")), group=-2)
        self.app.add_error_handler(self.note("error"))
        asyncio.run(self.app.initialize())
        master = types.SimpleNamespace(bot_manager=types.SimpleNamespace(dispatcher=self.app, admins=[ADMIN]))
        monkeypatch.setattr(coordinator, "master", master, raising=False)
        self.servers, serve = [], efb_mcp_middleware.serve
        monkeypatch.setattr(efb_mcp_middleware, "serve", lambda *args: self.servers.append(serve(*args)) or True)

    def note(self, name):
        async def handler(update, context):
            self.passed_on.append(name)

        return handler

    def start(self):
        efb_mcp_middleware.McpBridgeMiddleware()

    def say(self, text, user=ADMIN, chat=PRIVATE, **more):
        """Send ``text`` to the bot; returns what the bot sent in answer."""
        self.network.sent.clear()
        self.passed_on.clear()
        command = {"type": "bot_command", "offset": 0, "length": len(text.split()[0])}
        sender = {"id": user, "is_bot": False, "first_name": "u"}
        message = {"message_id": 3, "date": 0, "chat": chat, "from": sender, "text": text, "entities": [command]}
        update = telegram.Update.de_json({"update_id": 1, "message": {**message, **more}}, self.app.bot)
        asyncio.run(self.app.process_update(update))
        return list(self.network.sent)

    def token(self, text, **where):
        return SECRET.search(self.say(text, **where)[0]["text"]).group(1)

    def status(self, token=None):
        """The bridge's answer to an agent that opens a session with ``token``."""
        client = {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}
        hello = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": client}
        headers = {"Accept": "application/json, text/event-stream"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        with httpx.Client(transport=httpx.HTTPTransport(uds=str(self.socket))) as http:
            return http.post("http://127.0.0.1:8766/mcp", json=hello, headers=headers).status_code


@pytest.fixture
def efb(tmp_path, monkeypatch):
    efb = Efb(tmp_path, monkeypatch)
    yield efb
    for server in efb.servers:
        server.should_exit = True


@pytest.mark.parametrize(
    "content, moved",
    [
        (None, {}),
        ('{"-1001.7": "-1001.8"}', {"-1001.7": "-1001.8"}),
        ("{", {}),
        ('["-1001.7"]', {}),
        ('{"7": "8"}', {}),
    ],
)
def test_the_list_of_messages_sent_again_is_read_at_the_start_and_a_broken_one_only_logged(
    efb, monkeypatch, caplog, content, moved
):
    if content:
        (efb.folder / "moved.json").write_text(content)
    readers, build = [], efb_mcp_middleware.build
    monkeypatch.setattr(
        efb_mcp_middleware, "build", lambda reader, *more: readers.append(reader) or build(reader, *more)
    )
    efb.start()
    assert readers[0].moved == moved
    assert ("moved.json" in caplog.text) == (content is not None and not moved)


def test_tokens_work_side_by_side_and_change_without_a_restart(efb):
    efb.start()
    assert efb.status() == efb.status("from-the-config-file") == 401
    first, second = efb.token("/mcp new"), efb.token("/mcp new")
    assert efb.status(first) == efb.status(second) == 200
    replaced = efb.token("/mcp rotate 1")
    assert (efb.status(first), efb.status(replaced), efb.status(second)) == (401, 200, 200)
    efb.say("/mcp off 2")
    assert (efb.status(replaced), efb.status(second)) == (200, 401)
    assert stat.S_IMODE(efb.file.stat().st_mode) == 0o600
    assert replaced not in efb.file.read_text()
    after_a_restart = Tokens(efb.file)
    assert after_a_restart.holder(replaced.encode()) and not after_a_restart.holder(first.encode())
    efb.say("/mcp off 1")
    assert efb.status(replaced) == 401


@pytest.mark.parametrize("where", [{}, {"chat": GROUP}, {"chat": GROUP, **TOPIC}], ids=["private", "group", "topic"])
def test_a_token_goes_only_to_the_admins_private_chat(efb, where):
    efb.start()
    answer, *others = efb.say("/mcp@etmbot new", **where)
    token = SECRET.search(answer["text"]).group(1)
    assert answer["chat_id"] == ADMIN and "https://efb.example.org/mcp" in answer["text"]
    assert [(m["chat_id"], m.get("message_thread_id")) for m in others] == (
        [(GROUP["id"], where.get("message_thread_id"))] if where else []
    )
    assert all(token not in m["text"] for m in others)
    assert efb.passed_on == []


@pytest.mark.parametrize("chat", [{"id": OTHER, "type": "private"}, GROUP], ids=["private", "group"])
def test_nobody_else_can_use_the_command(efb, chat):
    efb.start()
    token = efb.token("/mcp new")
    for command in ("/mcp", "/mcp new", "/mcp rotate", "/mcp off 1"):
        assert efb.say(command, user=OTHER, chat=chat) == []
        assert efb.passed_on == ["-2", "-1", "ignored"]
    assert efb.status(token) == 200 and len(json.loads(efb.file.read_text())) == 1


def test_a_command_that_names_no_token_changes_nothing(efb):
    efb.start()
    assert "There is no token and no sign-in." in efb.say("/mcp rotate")[0]["text"]
    assert not efb.file.exists()
    efb.say("/mcp new")
    efb.say("/mcp new")
    before = efb.file.read_text()
    for command in ("", " rotate", " rotate 3", " rotate x", " off", " off 3", " new 1", " what"):
        text = efb.say("/mcp" + command)[0]["text"]
        assert "Token 1, created" in text and "Token 2, created" in text and not SECRET.search(text)
        assert efb.file.read_text() == before
    assert "Which one?" in efb.say("/mcp rotate")[0]["text"]


@pytest.mark.parametrize("command", ["new", "rotate", "off 1"])
@pytest.mark.parametrize("failure", ["private chat", "every chat", "file"])
def test_a_failure_changes_nothing_and_the_command_still_goes_no_further(efb, monkeypatch, command, failure):
    efb.start()
    token = efb.token("/mcp new")
    before = efb.file.read_text()
    if failure == "file":

        def full(*args):
            raise OSError("No space left on device")

        monkeypatch.setattr(os, "replace", full)
    else:
        efb.network.broken = {ADMIN: REFUSED, **({GROUP["id"]: REFUSED} if failure == "every chat" else {})}
    sent = efb.say(f"/mcp {command}", chat=GROUP)
    assert efb.passed_on == []
    assert efb.file.read_text() == before and efb.status(token) == 200
    if failure == "file" and command != "off 1":
        assert efb.status(SECRET.search(sent[0]["text"]).group(1)) == 401
    if failure != "every chat":
        assert sent[-1]["chat_id"] == GROUP["id"] and "changed nothing" in sent[-1]["text"]


def test_no_token_is_logged_at_debug_level(efb, caplog):
    caplog.set_level(logging.DEBUG)
    efb.start()
    tokens = [efb.token("/mcp new"), efb.token("/mcp rotate", chat=GROUP)]
    assert efb.status(tokens[0]) == 401 and efb.status(tokens[1]) == 200
    # An answer cut off on its way, which PTB logs as an error.
    efb.network.broken = {ADMIN: (200, '{"ok": true, "result": {"text": "TEXT')}
    efb.say("/mcp new")
    assert not re.search(r"<code>[\w-]{43}<", caplog.text)
    assert not any(token in caplog.text for token in tokens)
    efb.network.broken = {}
    caplog.clear()
    efb.say("/mcp")
    assert "Token 1, created" in caplog.text  # PTB does log what it sends


@pytest.mark.parametrize("content", ["{", "[1]", '{"1": "x"}', '{"one": {"sha256": "x", "created": "x"}}'])
def test_an_unreadable_token_file_means_no_tokens(efb, caplog, content):
    efb.file.write_text(content)
    efb.start()
    assert "no token is accepted" in caplog.text
    assert efb.status("x") == 401
    assert efb.status(efb.token("/mcp new")) == 200


def test_the_bridge_serves_its_tokens_when_the_command_cannot_be_added(efb, monkeypatch, caplog):
    efb.start()
    token = efb.token("/mcp new")
    efb.servers[0].should_exit = True
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace())
    efb.start()
    assert "no /mcp command" in caplog.text
    assert efb.status(token) == 200
