"""The link from get_media that opens one file without a header, over HTTP to the bridge as EFB starts it."""

import datetime
import json
import logging
import re
import stat
import time
import types

import anyio
import httpx
import httpx2
import pytest
from efb_telegram_master.db import database
from ehforwarderbot import coordinator
from mcp import Client as McpClient
from mcp.client.streamable_http import streamable_http_client
from test_oauth import HOST, URL, browser, restart
from test_oauth import Client as OAuthClient
from test_oauth import efb as efb  # noqa: PLC0414 - a fixture, as are the next two
from test_oauth import later as later  # noqa: PLC0414
from test_server import MIRROR_LOGIN, QQ, TOOLS, add, file_server, keep, member, png, sighted, zone_picture, zone_post
from test_server import bot as bot  # noqa: PLC0414

from efb_mcp_middleware import qzone, read, server

DOCUMENT, PHOTO = "-1001.3", "-1001.2"


@pytest.fixture(autouse=True)
def files(bot, efb, monkeypatch):
    """The bridge's bot gives out the files of the message log."""
    known = coordinator.master.bot_manager
    manager = types.SimpleNamespace(**vars(known), get_file=bot.get_file)
    monkeypatch.setattr(coordinator, "master", types.SimpleNamespace(bot_manager=manager))
    return bot.files


def call(efb, token, tool, **arguments):
    async def run():
        http = httpx2.AsyncClient(
            transport=httpx2.AsyncHTTPTransport(uds=str(efb.socket)), headers={"Authorization": f"Bearer {token}"}
        )
        async with http, McpClient(streamable_http_client(f"http://{HOST}/mcp", http_client=http)) as client:
            return await client.call_tool(tool, arguments)

    return anyio.run(run)


def link(efb, token, message=DOCUMENT):
    """The path and query of the URL that get_media gives, for #n of a merged message one that asks for that part."""
    url = json.loads(call(efb, token, "get_media", message=message).content[-1].text)["url"]
    path, _, n = message.partition("#")
    part = f"part={n}&" if n else ""
    assert re.fullmatch(re.escape(f"{URL}/media/{path}?{part}") + r"key=\d+\.\d+\.[0-9a-f]{64}", url)
    return url.removeprefix(URL)


def shared_session(efb, token):
    """A function that calls a tool in one session opened with ``token``, and gives the result."""
    http, session = browser(efb), {"Accept": "application/json, text/event-stream"}

    def post(token, method, **message):
        headers = {**session, "Authorization": f"Bearer {token}"}
        return http.post("/mcp", json={"jsonrpc": "2.0", "method": method, **message}, headers=headers)

    client = {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}
    session["Mcp-Session-Id"] = post(token, "initialize", id=1, params=client).headers["mcp-session-id"]
    post(token, "notifications/initialized")

    def use(token, tool, **arguments):
        got = post(token, "tools/call", id=2, params={"name": tool, "arguments": arguments})
        return json.loads(re.search(r"^data: (\{.*)$", got.text, re.MULTILINE)[1])["result"]

    return use


def link_in(session, token):
    """The path and query of the URL that get_media gives for the document in a shared_session."""
    answer = session(token, "get_media", message=DOCUMENT)
    return json.loads(answer["content"][0]["text"])["url"].removeprefix(URL)


def ask(efb, target, method="GET", **headers):
    """The answer to a request without a credential, its target sent as it is."""
    http = browser(efb)
    return http.send(httpx.Request(method, http.base_url, headers=headers, extensions={"target": target.encode()}))


def works(efb, target):
    status = ask(efb, target).status_code
    assert status in (200, 401)
    return status == 200


@pytest.mark.parametrize("signed_in", [False, True])
def test_a_link_gives_the_whole_file_without_a_header(efb, files, signed_in):
    token = OAuthClient(efb).sign_in().tokens["access_token"] if signed_in else efb.token("/mcp new")
    target, content = link(efb, token), files["doc-id"].read_bytes()
    head = ask(efb, target, "HEAD")
    assert (head.status_code, head.headers["content-length"], head.content) == (200, str(len(content)), b"")
    for _ in range(2):
        got = ask(efb, target)
        assert (got.status_code, got.content) == (200, content)
        assert got.headers["referrer-policy"] == "no-referrer"
        assert got.headers["cache-control"] == "private, no-store"
    rest = ask(efb, target, Range="bytes=9-")
    assert (rest.status_code, rest.content) == (206, content[9:])


def test_a_key_opens_nothing_but_its_file(efb):
    target = link(efb, efb.token("/mcp new"))
    other = link(efb, efb.token("/mcp new"), PHOTO)
    path, _, key = target.partition("?")
    number, expires, signature = key.removeprefix("key=").split(".")
    changed = "0" if signature[-1] != "0" else "1"
    for refused in (
        path,
        f"{path}?key=",
        f"{path}?key={number}.{expires}.{signature[:-1]}{changed}",
        f"{path}?key={number}.{expires}.{signature.upper()}",
        f"{path}?key=2.{expires}.{signature}",
        f"{path}?key=9.{expires}.{signature}",
        f"{path}?key=0{number}.{expires}.{signature}",
        f"{path}?key={number}.{int(expires) + 1}.{signature}",
        f"{path}?key={number}.0{expires}.{signature}",
        f"{path}?{key}&part=2",
        f"{path}?{key}&{key}",
        f"/media/{PHOTO}?{key}",
        f"{path}?{other.partition('?')[2]}",
        *(f"{spelling}?{key}" for spelling in ("/media/-1001%2E3", "/%6dedia/-1001.3", "//media/-1001.3", f"{path}/")),
        *(f"{spelling}?{key}" for spelling in ("/media/../media/-1001.3", f"{path}%231", f"{path};a", "/media/")),
        f"/mcp?{key}",
        f"/mcp/../media/{DOCUMENT}?{key}",
    ):
        assert ask(efb, refused).status_code == ask(efb, refused, Range="bytes=9-").status_code == 401, refused
    for method in ("POST", "PUT", "DELETE", "OPTIONS"):
        for refused in (target, f"/mcp?{key}"):
            assert ask(efb, refused, method).status_code == 401, (method, refused)
    assert ask(efb, target, Host="evil.example").status_code == 421
    assert ask(efb, target, Origin="https://evil.example").status_code == 403
    assert works(efb, target) and works(efb, other)


def test_a_picture_of_a_qq_zone_post_comes_from_the_folder_in_the_mirrors_config(efb, tmp_path):
    database.create_tables([qzone.QzonePost, qzone.QzoneAuthor])
    zone_post("-1001.7", tmp_path / "zone", {"p0.jpg": png("red")}, pic={"picdata": [zone_picture()]})
    user, password = MIRROR_LOGIN.split(":")
    (tmp_path / "password").write_text(f"{password}\n")
    with file_server(tmp_path / "zone", login=MIRROR_LOGIN) as base:
        config = tmp_path / "profiles" / "default" / "qzone.mirror" / "config.yaml"
        config.parent.mkdir()
        config.write_text(f"saved_url: {base}/\nsaved_user: {user}\nsaved_password_file: {tmp_path / 'password'}\n")
        restart(efb)
        assert ask(efb, link(efb, efb.token("/mcp new"), "-1001.7")).content == png("red")


def test_a_link_to_a_picture_on_the_backup_server_opens_only_its_part(efb, tmp_path):
    pictures = {n: png(color) for n, color in ((1, "red"), (2, "blue"))}
    with file_server(tmp_path / "nas") as base:
        # The address that the middleware that uploads the pictures has, which the bridge reads as EFB starts it.
        config = tmp_path / "profiles" / "default" / "qqimg.fallback" / "config.yaml"
        config.parent.mkdir(exist_ok=True)
        config.write_text(f'server_base_url: "{base}/"\n')
        restart(efb)
        images = {(QQ, f"p{n}"): keep(tmp_path / "nas", base, content) for n, content in pictures.items()}
        children = [member(f"p{n}") for n in pictures]
        add("-1001.7", "", 3, misc={"aggregate": {"children": children}, "images": images})
        # A photo in Telegram with a second picture that is not: the whole message has a url, the photo's.
        children = [member("p9"), member("p2")]
        misc = {"aggregate": {"children": children}, "images": images}
        add("-1001.8", "", 2, "Photo", "photo-id", "image/jpeg", misc)
        token = efb.token("/mcp new")
        links = {message: link(efb, token, message) for message in ("-1001.7#1", "-1001.7#2", "-1001.8#2")}
        first_part = call(efb, token, "get_media", message="-1001.8#1").content[-1].text
        whole = json.loads(first_part)["url"].removeprefix(URL)
        assert whole.startswith("/media/-1001.8?key=") and ask(efb, whole).status_code == 200
        listed = json.loads(call(efb, token, "get_media", message="-1001.7", urls_only=True).content[-1].text)["files"]
        assert [ask(efb, about["url"].removeprefix(URL)).content for about in listed] == list(pictures.values())
        for message, n in (("-1001.7#1", 1), ("-1001.7#2", 2), ("-1001.8#2", 2)):
            got = ask(efb, links[message])
            assert (got.status_code, got.content) == (200, pictures[n]), message
        first, second = (links[f"-1001.7#{n}"].partition("&")[2] for n in (1, 2))
        photo, part = whole.partition("?")[2], links["-1001.8#2"].partition("&")[2]
        for refused in (
            f"/media/-1001.7?part=2&{first}",
            f"/media/-1001.7?{first}",
            f"/media/-1001.7?part=1&{second}",
            f"/media/-1001.7?part=01&{first}",
            f"/media/-1001.7?{first}&part=1",
            f"/media/-1001.7?part=1&part=2&{first}",
            f"/media/-1001.8?part=2&{photo}",
            f"/media/-1001.8?part=1&{photo}",
            f"/media/-1001.8?{part}",
            f"/media/-1001.7?part=2&{part}",
        ):
            assert ask(efb, refused).status_code == 401, refused
        # The original of a photo in Telegram, by the MD5 that the same middleware noted.
        sighted(config.with_name("queue.sqlite"), (PHOTO, images[QQ, "p1"]["md5"]))
        assert ask(efb, link(efb, token, PHOTO)).content == pictures[1]


def test_a_link_lasts_an_hour(efb, later):
    target = link(efb, efb.token("/mcp new"))
    later(server.LINK_LIFE - 10)
    assert works(efb, target)
    later(server.LINK_LIFE + 1)
    assert not works(efb, target)


@pytest.mark.parametrize("signed_in", [False, True])
def test_a_link_and_a_download_go_on_after_a_restart(efb, files, later, signed_in):
    token = OAuthClient(efb).sign_in().tokens["access_token"] if signed_in else efb.token("/mcp new")
    target, content = link(efb, token), files["doc-id"].read_bytes()
    begun = ask(efb, target, Range="bytes=0-99").content
    restart(efb)
    rest = ask(efb, target, Range="bytes=100-")
    assert (rest.status_code, begun + rest.content) == (206, content)
    whole = ask(efb, target)
    assert (whole.status_code, whole.content) == (200, content)
    changed = target[:-1] + ("0" if target[-1] != "0" else "1")
    assert not works(efb, changed) and not works(efb, target.replace(DOCUMENT, PHOTO))
    later(server.LINK_LIFE + 1)
    assert not works(efb, target)


@pytest.mark.parametrize("content", [None, b"", b"cut off"])
def test_what_signs_the_links_is_made_anew_if_it_is_not_whole_and_only_its_owner_reads_it(efb, content):
    kept = efb.folder / "links.key"
    target, before = link(efb, efb.token("/mcp new")), kept.read_bytes()
    kept.unlink() if content is None else kept.write_bytes(content)
    restart(efb)
    assert not works(efb, target)
    assert len(kept.read_bytes()) == len(before) and kept.read_bytes() != before
    assert stat.S_IMODE(kept.stat().st_mode) == 0o600


def test_every_tool_answers_in_a_session_from_before_a_restart(efb, monkeypatch):
    token, now, now_utc = efb.token("/mcp new"), time.time(), read._now()
    monkeypatch.setattr(time, "time", lambda: now)  # some answers hold the time, and so do the links
    monkeypatch.setattr(read, "_now", lambda: now_utc)
    session = shared_session(efb, token)
    calls = {
        "list_chats": {},
        "get_chat": {"chat": QQ},
        "get_messages": {"chat": QQ},
        "search_messages": {"query": "hello"},
        "locate": {"ref": DOCUMENT},
        "get_updates": {"since": f"{now_utc - datetime.timedelta(days=2):%Y-%m-%d}"},
        "get_media": {"message": PHOTO},
        "send_message": {"chat": QQ, "text": "x"},
    }
    assert set(calls) == TOOLS
    before = {tool: session(token, tool, **arguments) for tool, arguments in calls.items()}
    assert [tool for tool in calls if before[tool]["isError"]] == ["send_message"]  # not allowed in this configuration
    restart(efb)
    assert {tool: session(token, tool, **arguments) for tool, arguments in calls.items()} == before


def test_a_link_ends_with_the_token_or_sign_in_it_came_from(efb):
    first, second = efb.token("/mcp new"), efb.token("/mcp new")
    client, leaving = OAuthClient(efb).sign_in(), OAuthClient(efb).sign_in()
    links = [link(efb, token) for token in (first, second)]
    links += [link(efb, signed_in.tokens["access_token"]) for signed_in in (client, leaving)]

    def working():
        return [works(efb, target) for target in links]

    client.refresh()
    assert working() == [True, True, True, True]
    renewed = efb.token("/mcp rotate 1")
    assert working() == [False, True, True, True]
    efb.say("/mcp off 2")
    assert working() == [False, False, True, True]
    assert leaving.post("/revoke", token=leaving.tokens["refresh_token"]).status_code == 200
    assert working() == [False, False, True, False]
    efb.say("/mcp off 3")
    assert working() == [False, False, False, False]
    restart(efb)
    assert working() == [False, False, False, False] and works(efb, link(efb, renewed))


def test_two_credentials_in_one_session_each_get_their_own_link(efb):
    tokens = [efb.token("/mcp new"), OAuthClient(efb).sign_in().tokens["access_token"]]
    session = shared_session(efb, tokens[0])
    links = [link_in(session, token) for token in tokens]
    assert [target.partition("?key=")[2].partition(".")[0] for target in links] == ["1", "2"]
    efb.say("/mcp off 1")
    assert [works(efb, target) for target in links] == [False, True]


def test_no_key_is_logged_even_if_an_agent_gives_the_link_to_a_tool(efb, caplog):
    caplog.set_level(logging.DEBUG)
    token = efb.token("/mcp new")
    # Here the answer is an event stream, whose library logs what it sends.
    target = link_in(shared_session(efb, token), token)
    signature = target.rpartition(".")[2]
    assert works(efb, target) and not works(efb, target.replace("key=1", "key=2"))
    assert ask(efb, target, Host="evil.example").status_code == 421
    for tool, name in (("get_media", "message"), ("locate", "ref"), ("get_messages", "before")):
        assert signature not in str(call(efb, token, tool, **{name: URL + target}).content)
    call(efb, token, "search_messages", query=URL + target)
    call(efb, token, URL + target)  # a tool by that name does not exist, which the SDK logs
    own = ("httpcore", "httpx", "mcp.client")  # the test's side
    lines = [record.getMessage() for record in caplog.records if not record.name.startswith(own)]
    signed_with = (efb.folder / "links.key").read_text()
    assert not [line for line in lines if signature in line or token in line or signed_with in line]
