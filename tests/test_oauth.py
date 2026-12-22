"""Sign-in by OAuth, over HTTP to the bridge as EFB starts it, with the code taken from the bot's answer to /mcp login."""

import base64
import hashlib
import html
import json
import logging
import os
import re
import secrets
import stat
import threading
import time
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from test_tokens import GROUP, OTHER, Efb

from efb_mcp_middleware import oauth

HOST = "efb.example.org"
URL = f"https://{HOST}"
LOOPBACK = "http://localhost:4321/callback"
CODE = re.compile(r"<code>(\w{5}-\w{5})</code>")
PATHS = [
    "/.well-known/oauth-protected-resource/mcp",
    "/.well-known/oauth-authorization-server",
    "/register",
    "/authorize",
    "/approve",
    "/token",
    "/revoke",
]


def browser(efb):
    # Plain http, as the tunnel forwards it. A new connection each time: uvicorn closes one after a 500.
    transport = httpx.HTTPTransport(uds=str(efb.socket), limits=httpx.Limits(max_keepalive_connections=0))
    return httpx.Client(transport=transport, base_url=f"http://{HOST}")


class Client:
    """A public client that knows only the bridge's URL, and the browser of the person who uses it."""

    def __init__(self, efb, **metadata):
        self.efb = efb
        self.http = browser(efb)
        self.registered = self.http.post("/register", json={"redirect_uris": [LOOPBACK], **metadata})
        self.id = self.registered.json().get("client_id")
        self.verifier = secrets.token_urlsafe(48)
        self.tokens = {}

    def authorize(self, **changed):
        challenge = base64.urlsafe_b64encode(hashlib.sha256(self.verifier.encode()).digest()).decode().rstrip("=")
        query = {
            "client_id": self.id,
            "response_type": "code",
            "redirect_uri": LOOPBACK,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "s t&te",
            "resource": f"{URL}/mcp",
            **changed,
        }
        return self.http.get("/authorize", params={k: v for k, v in query.items() if v is not None})

    def open_page(self, **changed):
        self.page = self.http.get(self.authorize(**changed).headers["location"])
        return self.page.text

    def type(self, code):
        """Type ``code`` into the page that is open; returns the answer to the form."""
        request = re.search(r'name="request" value="([^"]+)"', self.page.text).group(1)
        return self.http.post("/approve", data={"request": request, "code": code}, headers={"Origin": URL})

    def approved(self):
        """The authorization code, after the person has approved the client."""
        self.open_page()
        back = self.type(CODE.search(self.efb.say("/mcp login")[0]["text"]).group(1)).headers["location"]
        assert back.startswith(f"{LOOPBACK}?")
        answer = parse_qs(urlsplit(back).query)
        assert answer["state"] == ["s t&te"] and answer["iss"] == [URL]
        return answer["code"][0]

    def post(self, path, **form):
        return self.http.post(path, data={k: v for k, v in {"client_id": self.id, **form}.items() if v is not None})

    def exchange(self, code, **changed):
        form = {"code": code, "code_verifier": self.verifier, "redirect_uri": LOOPBACK, **changed}
        return self.keep(self.post("/token", grant_type="authorization_code", **form))

    def refresh(self, token=None):
        return self.keep(
            self.post("/token", grant_type="refresh_token", refresh_token=token or self.tokens["refresh_token"])
        )

    def keep(self, answer):
        if answer.status_code == 200:
            self.tokens = answer.json()
        return answer

    def sign_in(self):
        assert self.exchange(self.approved()).status_code == 200
        return self

    def status(self):
        return self.efb.status(self.tokens["access_token"])


@pytest.fixture
def efb(tmp_path, monkeypatch):
    efb = Efb(tmp_path, monkeypatch)
    efb.start()
    yield efb
    for server in efb.servers:
        server.should_exit = True


@pytest.fixture
def later(monkeypatch):
    """Move the clock on by some seconds."""
    now = time.time

    def move(seconds):
        monkeypatch.setattr(time, "time", lambda: now() + seconds)

    return move


def restart(efb):
    efb.servers[-1].should_exit = True
    del efb.app.handlers[-3]
    efb.start()


def refused(answer, error="invalid_grant"):
    return answer.status_code == 400 and answer.json()["error"] == error


def test_a_client_finds_the_sign_in_from_the_url_alone(efb):
    http = Client(efb).http
    denied = http.post("/mcp", json={})
    assert denied.status_code == 401
    metadata_url = re.search(r'resource_metadata="([^"]+)", scope="efb"', denied.headers["www-authenticate"]).group(1)
    resource = http.get(metadata_url.replace(URL, "")).json()
    assert resource["resource"] == f"{URL}/mcp" and resource["authorization_servers"] == [URL]
    server = http.get("/.well-known/oauth-authorization-server").json()
    assert server["issuer"] == URL and server["code_challenge_methods_supported"] == ["S256"]
    assert server["token_endpoint_auth_methods_supported"] == ["none"]
    assert server["authorization_response_iss_parameter_supported"] is True


def test_a_sign_in_lasts_over_refreshes_and_restarts_until_it_is_ended(efb):
    token = efb.token("/mcp new")
    client = Client(efb, client_name="Claude Code").sign_in()
    assert client.status() == 200
    first = client.tokens["access_token"]
    restart(efb)
    assert client.status() == 200
    assert client.refresh().status_code == 200
    assert client.status() == 200 and efb.status(first) == 401
    assert stat.S_IMODE((efb.folder / "oauth.json").stat().st_mode) == 0o600
    listed = efb.say("/mcp")[0]["text"]
    assert "Token 1, created" in listed and "Sign-in 2: Claude Code, for localhost:4321, since 2" in listed
    assert "/mcp off 2" in efb.say("/mcp rotate 2")[0]["text"] and client.status() == 200
    replaced = efb.token("/mcp rotate 1")
    assert client.status() == 200
    efb.say("/mcp off 2")
    assert client.status() == 401 and client.refresh().status_code == 401
    assert "Sign-in" not in efb.say("/mcp")[0]["text"]
    restart(efb)
    assert (client.status(), efb.status(token), efb.status(replaced)) == (401, 401, 200)


@pytest.mark.parametrize("kind", ["access_token", "refresh_token"])
def test_a_public_client_can_sign_out(efb, kind):
    client, other = Client(efb).sign_in(), Client(efb).sign_in()
    assert other.post("/revoke", token=client.tokens[kind]).status_code == 200
    assert client.status() == 200
    assert client.post("/revoke", token=client.tokens[kind], token_type_hint=kind).status_code == 200
    assert client.status() == 401 and client.refresh().status_code == 401
    assert other.status() == 200


def test_codes_and_refresh_tokens_work_once_and_a_second_use_ends_the_sign_in(efb):
    client, other = Client(efb), Client(efb).sign_in()
    code = client.approved()
    assert client.exchange(code).status_code == 200
    # Another client gets nothing for them, and does not end the sign-in either.
    old = client.tokens["refresh_token"]
    assert refused(other.exchange(code, code_verifier=client.verifier)) and refused(other.refresh(old))
    assert client.refresh().status_code == 200 and client.status() == 200
    assert client.refresh(old).status_code == 400
    assert client.status() == 401
    client = Client(efb)
    code = client.approved()
    client.exchange(code)
    restart(efb)
    assert refused(client.exchange(code))
    assert client.status() == 401 and other.status() == 200


def test_a_code_needs_its_client_its_verifier_and_its_address(efb):
    client, other = Client(efb), Client(efb)
    code = client.approved()
    assert refused(other.exchange(code, code_verifier=client.verifier))
    assert refused(client.exchange(code, code_verifier=secrets.token_urlsafe(48)))
    assert refused(client.exchange(code, code_verifier=None), "invalid_request")
    assert refused(client.exchange(code, redirect_uri="http://localhost:9/callback"), "invalid_request")
    assert refused(client.exchange("wrong"))
    assert client.exchange(code).status_code == 200


def test_what_expires(efb, later):
    client, late = Client(efb).sign_in(), Client(efb)
    code = late.approved()
    unused = Client(efb)
    late.open_page()
    bot_code = CODE.search(efb.say("/mcp login")[0]["text"]).group(1)
    later(oauth.CODE_LIFE + 1)
    assert refused(late.exchange(code)) and late.type(bot_code).status_code == 400
    later(oauth.ACCESS_LIFE + 1)
    assert client.status() == 401 and unused.authorize().status_code == 400
    assert client.refresh().status_code == 200 and client.status() == 200
    later(oauth.ACCESS_LIFE + oauth.REFRESH_LIFE + 2)
    assert client.refresh().status_code == 401 and "Sign-in" not in efb.say("/mcp")[0]["text"]


@pytest.mark.parametrize(
    "uri",
    [
        "https://evil.example/callback",
        "https://claude.ai/other",
        "https://claude.ai.evil.example/api/mcp/auth_callback",
        "http://localhost:1@evil.example/",
        "http://localhost.evil.example/",
        "https://localhost/callback",
        "javascript:alert(1)",
    ],
)
def test_no_client_can_be_sent_to_another_host(efb, uri):
    assert refused(Client(efb, redirect_uris=[LOOPBACK, uri]).registered, "invalid_redirect_uri")
    client = Client(efb)
    assert client.authorize(redirect_uri=uri).status_code == 400
    assert client.authorize(redirect_uri=LOOPBACK.replace("4321", "4322")).status_code == 400


def test_a_client_registers_at_most_five_addresses(efb):
    uris = [f"http://localhost:{port}/" for port in range(1, 7)]
    assert Client(efb, redirect_uris=uris[:5]).id
    assert refused(Client(efb, redirect_uris=uris).registered, "invalid_redirect_uri")


def test_mcp_names_the_address_the_sign_in_went_to(efb):
    client = Client(efb, redirect_uris=[LOOPBACK, oauth.CLAUDE_AI])
    client.open_page(redirect_uri=oauth.CLAUDE_AI)
    back = client.type(CODE.search(efb.say("/mcp login")[0]["text"]).group(1)).headers["location"]
    client.exchange(parse_qs(urlsplit(back).query)["code"][0], redirect_uri=oauth.CLAUDE_AI)
    assert "Sign-in 1: unnamed, for claude.ai, since" in efb.say("/mcp")[0]["text"]
    assert client.refresh().status_code == 200
    assert "Sign-in 1: unnamed, for claude.ai, since" in efb.say("/mcp")[0]["text"]


def test_claude_ai_and_configured_addresses_are_allowed(efb):
    config = efb.folder / "config.yaml"
    config.write_text(config.read_text() + "oauth_redirect_uris: ['https://agent.example/back']\n")
    assert Client(efb, redirect_uris=["https://agent.example/back"]).id is None
    restart(efb)
    assert Client(efb, redirect_uris=[oauth.CLAUDE_AI, "https://agent.example/back"]).id


@pytest.mark.parametrize(
    "changed",
    [{"resource": "https://other.example/mcp"}, {"code_challenge": None}, {"code_challenge_method": "plain"}],
)
def test_a_request_for_another_resource_or_without_pkce_gets_no_page(efb, changed):
    back = Client(efb).authorize(**changed).headers["location"]
    assert back.startswith(f"{LOOPBACK}?error=")


def test_only_a_code_from_the_bot_approves_and_it_does_so_once(efb):
    first, second = Client(efb), Client(efb)
    first.open_page()
    assert first.type("").status_code == 400 and first.type("AAAAA-AAAAA").status_code == 400
    assert efb.say("/mcp login", user=OTHER, chat=GROUP) == []
    private, group = efb.say("/mcp login", chat=GROUP)
    replaced = CODE.search(private["text"]).group(1)
    assert replaced not in group["text"]
    code = CODE.search(efb.say("/mcp login")[0]["text"]).group(1)
    assert first.type(replaced).status_code == 400
    assert first.type(code.lower().replace("-", " ")).status_code == 303
    second.open_page()
    assert second.type(code).status_code == 400


def test_five_wrong_codes_end_the_page_but_not_the_code(efb):
    client = Client(efb)
    client.open_page()
    code = CODE.search(efb.say("/mcp login")[0]["text"]).group(1)
    page = client.page
    for _ in range(5):
        answer = client.type("AAAAA-AAAAA")
    assert "is over" in answer.text and client.type(code).status_code == 400
    client.open_page()
    assert client.page.url != page.url and client.type(code).status_code == 303


def test_the_page_shows_who_asks_and_cannot_be_framed_or_scripted(efb):
    name = "<script>alert('x')</script>\u202e" + "n" * 100
    client = Client(efb, client_name=name)
    shown = html.escape(name.replace("\u202e", "")[:64])
    text = client.open_page()
    assert shown in text and "<script>" not in text and "localhost:4321 on this computer" in text
    policy = client.page.headers["content-security-policy"]
    assert "default-src 'none'" in policy and "frame-ancestors 'none'" in policy
    assert client.page.headers["cache-control"] == "no-store"
    client.sign_in()
    assert shown in efb.say("/mcp")[0]["text"]


@pytest.mark.parametrize(
    "path",
    [
        *[
            "/",
            "/mcp",
            "/mcp/",
            "/MCP",
            "//mcp",
            "/%6dcp",
            "/media/1",
            "/x",
            "/token/",
            "//token",
            "/Token",
            "/%74oken",
        ],
        *["/token;a", "/token%00", "/x/../token", "/token/..;/mcp", "/register/x", "/approve/", "/%61pprove"],
        *["/.well-known/oauth-protected-resource", "/.well-known/openid-configuration", "/.well-known/%6fauth"],
    ],
)
def test_every_other_path_still_needs_a_credential(efb, path):
    http = browser(efb)
    for method in ("GET", "POST", "OPTIONS"):
        as_it_is = httpx.Request(method, http.base_url, extensions={"target": path.encode()})
        assert http.send(as_it_is).status_code == 401


@pytest.mark.parametrize("path", PATHS)
def test_the_open_paths_check_host_origin_and_size(efb, path):
    http = browser(efb)
    assert http.get(path).status_code in (200, 400, 405)
    assert http.get(path, headers={"Host": "evil.example"}).status_code == 421
    for origin in ("https://evil.example", "null"):
        assert http.post(path, headers={"Origin": origin}).status_code == 403
    assert http.post(path, content=b"x" * (oauth.MAX_BODY + 1)).status_code == 413
    assert http.post(path, content=iter([b"x" * oauth.MAX_BODY, b"x"])).status_code == 413


def test_a_flood_of_registrations_ends_nothing(efb, monkeypatch):
    monkeypatch.setattr(oauth, "MAX_WAITING", 20)
    signed_in, waiting = Client(efb).sign_in(), Client(efb)
    waiting.open_page()
    before = (efb.folder / "oauth.json").read_bytes()
    stored = efb_oauth(efb)
    for _ in range(50):
        assert waiting.http.post("/register", json={"redirect_uris": [LOOPBACK], "contacts": ["c"]}).status_code == 201
    assert len(stored.waiting) == 20 and not any(entry.client.contacts for entry in stored.waiting.values())
    assert (efb.folder / "oauth.json").read_bytes() == before
    assert signed_in.refresh().status_code == 200 and signed_in.status() == 200
    code = CODE.search(efb.say("/mcp login")[0]["text"]).group(1)
    assert waiting.type(code).status_code == 303


def test_nothing_a_stranger_sends_is_kept_at_any_length(efb, caplog):
    client = Client(efb)
    assert client.authorize(state="s" * 4000, scope=" ".join(["efb"] * 2000)).headers["location"].startswith("/approve")
    kept = efb_oauth(efb).waiting[client.id]
    assert len(repr(kept)) < 6000
    for changed in ({"state": "s" * oauth.MAX_STATE}, {"code_challenge": "c" * oauth.MAX_STATE}):
        assert "error=invalid_request" in client.authorize(**changed).headers["location"]
    assert efb_oauth(efb).waiting[client.id] is kept
    for name, status in (("Host", 421), ("Origin", 403)):
        assert client.http.post("/token", headers={name: "x" * 10_000}).status_code == status
        assert f"Invalid {name} header: xxx" in caplog.messages[-1] and len(caplog.messages[-1]) == 200


def efb_oauth(efb):
    (handler,) = efb.app.handlers[-3]
    return handler.callback.oauth


def test_a_full_disk_changes_nothing(efb, monkeypatch):
    client = Client(efb).sign_in()
    before = (efb.folder / "oauth.json").read_bytes()

    def full(*args):
        raise OSError("No space left on device")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", full)
        assert "changed nothing" in efb.say("/mcp off 1")[-1]["text"]
        assert client.post("/revoke", token=client.tokens["access_token"]).status_code == 500
        assert client.refresh().status_code == 500
    assert (efb.folder / "oauth.json").read_bytes() == before
    assert client.status() == 200 and client.refresh().status_code == 200


def test_the_command_and_the_web_can_change_the_sign_ins_at_once(efb):
    clients = [Client(efb).sign_in() for _ in range(4)]
    ended, kept = clients[:2], clients[2:]
    refreshing = [threading.Thread(target=lambda c=c: [c.refresh() for _ in range(30)]) for c in clients]
    for thread in refreshing:
        thread.start()
    efb.say("/mcp off 1")
    efb.say("/mcp off 2")
    for thread in refreshing:
        thread.join()
    assert [c.status() for c in ended] == [401, 401] and [c.status() for c in kept] == [200, 200]
    assert sorted(json.loads((efb.folder / "oauth.json").read_bytes())) == ["3", "4"]


def test_no_secret_is_logged_or_stored_in_the_clear(efb, caplog):
    caplog.set_level(logging.DEBUG)
    client = Client(efb, token_endpoint_auth_method="client_secret_post")
    assert "client_secret" not in client.registered.json()
    client.open_page()
    bot_code = CODE.search(efb.say("/mcp login")[0]["text"]).group(1)
    code = parse_qs(urlsplit(client.type(bot_code).headers["location"]).query)["code"][0]
    client.exchange(code)
    secret = [bot_code, code, client.verifier, *(client.tokens[kind] for kind in ("access_token", "refresh_token"))]
    client.status()
    client.refresh()
    secret += [client.tokens["access_token"], client.tokens["refresh_token"]]
    client.refresh(secret[4])
    log = "\n".join(record.getMessage() for record in caplog.records if not record.name.startswith("httpcore"))
    stored = (efb.folder / "oauth.json").read_text()
    assert not [value for value in secret if value in log or value in stored]


@pytest.mark.parametrize("wrong", ["public_host: bad host", "public_host: efb.example.org?x", "oauth_redirect_uris: 5"])
def test_a_wrong_setting_stops_only_the_sign_in(tmp_path, monkeypatch, caplog, wrong):
    efb = Efb(tmp_path, monkeypatch)
    config = efb.folder / "config.yaml"
    config.write_text(config.read_text().replace("public_host: efb.example.org", wrong))
    efb.start()
    assert "clients cannot sign in by OAuth" in caplog.text
    assert efb.status(efb.token("/mcp new")) == 200
    efb.servers[0].should_exit = True


def test_an_empty_list_of_addresses_adds_none(efb):
    config = efb.folder / "config.yaml"
    config.write_text(config.read_text() + "oauth_redirect_uris:\n")
    restart(efb)
    assert Client(efb).sign_in().status() == 200


def test_an_unreadable_file_means_no_sign_ins(efb, caplog):
    client = Client(efb).sign_in()
    (efb.folder / "oauth.json").write_text(json.dumps({"1": {"access": client.tokens["access_token"]}}))
    restart(efb)
    assert "no client is signed in" in caplog.text and client.tokens["access_token"] not in caplog.text
    assert client.status() == 401
    assert Client(efb).sign_in().status() == 200
