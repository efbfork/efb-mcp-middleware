"""Sign-in by OAuth, for clients that take only the bridge's URL. The MCP SDK's authorization server speaks the protocol;
here are what it leaves open: who is signed in, the page on which the admin approves a client, and the limits."""

from __future__ import annotations

import base64
import contextlib
import datetime
import hashlib
import html
import itertools
import logging
import re
import secrets
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import cast, override
from urllib.parse import unquote

from mcp.server.auth.handlers.metadata import MetadataHandler
from mcp.server.auth.handlers.revoke import RevocationHandler
from mcp.server.auth.handlers.token import TokenHandler
from mcp.server.auth.middleware.client_auth import ClientAuthenticator
from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    AuthorizeError,
    OAuthAuthorizationServerProvider,
    RefreshToken,
    RegistrationError,
    TokenError,
    construct_redirect_uri,
)
from mcp.server.auth.routes import (
    build_metadata,
    build_resource_metadata_url,
    create_auth_routes,
    create_protected_resource_routes,
    validate_issuer_url,
)
from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions, RevocationOptions
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from pydantic import AnyUrl, BaseModel, TypeAdapter
from starlette.datastructures import FormData
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response
from starlette.routing import Route

from .tokens import Tokens, replace_file

log = logging.getLogger(__name__)

SCOPE = "efb"
# Not the scheme of an installed app: what runs a script, what opens local content, and what goes over the network.
NO_APP = {
    *("javascript", "vbscript", "data", "blob", "about", "view-source"),
    *("file", "filesystem", "content", "resource", "jar", "chrome", "intent"),
    *("https", "http", "ftp", "ws", "wss"),
}
CODE_LIFE = 5 * 60  # seconds, both for the bot's code and for the authorization code the client gets for it
ACCESS_LIFE = 60 * 60
REFRESH_LIFE = 30 * 24 * 60 * 60  # from the last refresh
WAITING_LIFE = 60 * 60
MAX_WAITING = 1000  # clients that are not signed in; anybody can register one
MAX_REDIRECTS = 50
MAX_TARGET = 260  # a DNS name with a port is shorter
MAX_NAME = 64
MAX_STATE = 4096
MAX_BODY = 16 * 1024
WRONG_CODES = 5
PAGE_HEADERS = {
    "Cache-Control": "no-store",
    # No form-action: Chromium applies it to the redirect back to the client too, and blocks that.
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'",
    # With no-referrer, browsers send the form with "Origin: null", which the bridge refuses.
    "Referrer-Policy": "same-origin",
}
PAGE = """<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sign in to the EFB bridge</title>
<style>body {{ font: 1rem/1.5 system-ui, sans-serif; max-width: 34rem; margin: 2rem auto; padding: 0 1rem;
overflow-wrap: anywhere }}</style>
<h1>Sign in to the EFB bridge</h1>
{}
"""
FORM = """<p>A client that calls itself <strong>{name}</strong> asks for access to every chat the bridge serves.</p>
<p>The sign-in goes to <strong>{target}</strong>, at this address:<br><code>{address}</code></p>
<p>Go on only if you have just added this client yourself. Send <code>/mcp login</code> to your EFB bot and type the code
it answers with.</p>
<p role="alert">{error}</p>
<form method="post" action="/approve">
<input type="hidden" name="request" value="{page}">
<label>Code <input name="code" autocomplete="off" required autofocus></label>
<button>Approve</button>
</form>"""


def digest(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8", "replace")).hexdigest()


def plain(code: str) -> str:
    """The bot's code without the dash, spaces and lower case it may be typed with."""
    return re.sub(r"[\W_]", "", code).upper()


def target(uri: AnyUrl) -> str:
    """The host and port a redirect goes to, or the scheme that opens an app."""
    web = re.match(r"https?://([^/?#]+)", str(uri))
    return web.group(1) if web else f"{uri.scheme}:"


def is_loopback(uri: AnyUrl) -> bool:
    return uri.scheme == "http" and uri.host in ("localhost", "127.0.0.1", "[::1]")


def is_app(uri: AnyUrl) -> bool:
    """Whether a redirect opens an installed app by a scheme of its own, as in RFC 8252, 7.1."""
    return uri.scheme not in NO_APP and str(uri).startswith(f"{uri.scheme}:/")


def is_allowed(uri: AnyUrl) -> bool:
    """Whether a client may register this address. A user name could pass for the host on the approval page."""
    if uri.username or uri.password or uri.fragment or len(target(uri)) > MAX_TARGET:
        return False
    return uri.scheme == "https" or is_loopback(uri) or is_app(uri)


class Client(OAuthClientInformationFull):
    """A registered client. Its secret, if it has one, is kept as SHA-256; see ClientRequest."""

    @override
    def validate_scope(self, requested_scope: str | None) -> list[str]:
        """There is one scope, and a client gets it whatever it asks for; the answer with the tokens says so."""
        return [SCOPE]


class SignIn(BaseModel):
    """An approved client. Its secrets are kept as SHA-256, which is enough for random ones. ``family`` is the part that
    its authorization code and all its refresh tokens have in common, so that a used one is recognized."""

    client: Client
    redirect_host: str  # where this sign-in went; the client may have registered other addresses too
    created: str
    family: str
    access: str
    access_expires: int
    refresh: str
    expires: int

    @override
    def __str__(self) -> str:
        """As /mcp lists it."""
        return f"{self.client.client_name}, for {self.redirect_host}, since {self.created}"


SIGN_INS = TypeAdapter(dict[int, SignIn])


@dataclass
class Waiting:
    """A client that is not signed in, or signs in once more: ``page`` is the id of its approval page, if it has one."""

    client: Client
    expires: float
    params: AuthorizationParams | None = None
    page: str | None = None
    wrong: int = 0


class Code(AuthorizationCode):
    client: Client


class ClientRequest(Request):
    """A request to /token or /revoke as the SDK's handlers can check it: with the client's id and secret in the form, also
    if they came in a Basic header or there is no secret; with the secret hashed, as it is stored; and without a scope."""

    # Starlette's form() can also be entered with async with; the SDK's handlers only await it.
    @override
    async def form(self, **limits: int) -> FormData:  # pyrefly: ignore[bad-override]
        fields = {name: value for name, value in (await super().form(**limits)).items() if name != "scope"}
        scheme, _, basic = self.headers.get("Authorization", "").partition(" ")
        if scheme.lower() == "basic":
            with contextlib.suppress(ValueError):  # not base64 or not text: as if it had not been sent
                client_id, _, secret = base64.b64decode(basic).decode().partition(":")
                fields |= {"client_id": unquote(client_id), "client_secret": unquote(secret)}
        return FormData({**fields, "client_secret": digest(str(fields.get("client_secret", "")))})


class OAuth(OAuthAuthorizationServerProvider[Code, RefreshToken, AccessToken]):
    """The sign-ins by number, in a 600 file, and in memory whatever is not approved yet. The HTTP server's thread and
    /mcp both change them, so every change holds ``lock``. ``listed`` is replaced whole, as in Tokens."""

    def __init__(self, path: Path, url: str, timezone: datetime.tzinfo, tokens: Tokens) -> None:
        self.path, self.url, self.timezone = path, url, timezone
        self.lock = threading.RLock()
        self.waiting: dict[str, Waiting] = {}
        self.codes: dict[str, Code] = {}
        self.login: tuple[str, float] | None = None  # the bot's code, hashed, and when it expires
        self.listed: dict[int, SignIn] = {}
        try:
            if path.exists():
                self.listed = SIGN_INS.validate_json(path.read_bytes())
        except Exception as error:  # noqa: BLE001 - whatever is wrong with the file, EFB has to start
            log.error("MCP bridge: cannot read %s, so no client is signed in: %s", path, type(error).__name__)
        # Shared by tokens and sign-ins, so that a number in /mcp names one thing.
        self.numbers = itertools.count(max([*tokens.listed, *self.listed], default=0) + 1)
        self.settings = AuthSettings(
            issuer_url=url,
            resource_server_url=f"{url}/mcp",
            required_scopes=[SCOPE],
            validate_token_resource=True,
            client_registration_options=ClientRegistrationOptions(enabled=True),
            revocation_options=RevocationOptions(enabled=True),
        )
        validate_issuer_url(self.settings.issuer_url)  # here, so that an address routes() would refuse fails at once
        assert self.settings.resource_server_url is not None  # set just above
        metadata_url = build_resource_metadata_url(self.settings.resource_server_url)
        self.challenge = f'Bearer resource_metadata="{metadata_url}", scope="{SCOPE}"'

    def routes(self) -> list[Route]:
        issuer, registration = self.settings.issuer_url, self.settings.client_registration_options
        revoking, resource = self.settings.revocation_options, self.settings.resource_server_url
        assert registration is not None and revoking is not None and resource is not None  # all set in __init__
        metadata = build_metadata(issuer, None, registration, revoking)
        metadata.scopes_supported = [SCOPE]
        methods = ["none", "client_secret_post", "client_secret_basic"]
        metadata.token_endpoint_auth_methods_supported = methods
        metadata.revocation_endpoint_auth_methods_supported = methods
        metadata.authorization_response_iss_parameter_supported = True
        authenticator = ClientAuthenticator(self)
        exchange, revocation = TokenHandler(self, authenticator), RevocationHandler(self, authenticator)

        async def token(request: Request) -> Response:
            return await exchange.handle(ClientRequest(request.scope, request.receive))

        async def revoke(request: Request) -> Response:
            return await revocation.handle(ClientRequest(request.scope, request.receive))

        return [
            # The first match counts: these three stand in for the SDK's.
            Route("/.well-known/oauth-authorization-server", MetadataHandler(metadata).handle),
            Route("/token", token, methods=["POST"]),
            Route("/revoke", revoke, methods=["POST"]),
            *create_auth_routes(self, issuer, None, registration, revoking),
            *create_protected_resource_routes(resource, [issuer], [SCOPE]),
            Route("/approve", self.approve, methods=["GET", "POST"]),
        ]

    # The sign-ins

    def current(self) -> dict[int, SignIn]:
        now = time.time()
        return {number: sign_in for number, sign_in in self.listed.items() if sign_in.expires > now}

    def identities(self) -> dict[int, str]:
        """What each number stands for now. A refresh does not change it."""
        return {number: sign_in.family for number, sign_in in self.current().items()}

    def holder(self, token: bytes) -> tuple[int, str] | None:
        """The number and identity of the sign-in that ``token`` is the access token of."""
        access, now = hashlib.sha256(token).hexdigest(), time.time()
        for number, sign_in in self.listed.items():
            if sign_in.access == access and sign_in.access_expires > now:
                return number, sign_in.family
        return None

    def save(self, listed: dict[int, SignIn]) -> None:
        """Have exactly these sign-ins from the next request on; if the file cannot be written, nothing changes."""
        replace_file(self.path, SIGN_INS.dump_json(listed, exclude_none=True).decode())
        self.listed = listed

    def end(self, number: int) -> None:
        with self.lock:
            self.save({n: sign_in for n, sign_in in self.current().items() if n != number})

    def issue(
        self, number: int, refresh: str, client: OAuthClientInformationFull, redirect_host: str, created: str
    ) -> OAuthToken:
        """A new access token for a sign-in, and this refresh token, in place of those it has."""
        access = secrets.token_urlsafe(32)
        now = int(time.time())
        sign_in = SignIn(
            client=client,
            redirect_host=redirect_host,
            created=created,
            family=digest(refresh.partition(".")[0]),
            access=digest(access),
            access_expires=now + ACCESS_LIFE,
            refresh=digest(refresh),
            expires=now + REFRESH_LIFE,
        )
        self.save({**self.current(), number: sign_in})
        return OAuthToken(access_token=access, refresh_token=refresh, expires_in=ACCESS_LIFE, scope=SCOPE)

    def number_of(self, client: OAuthClientInformationFull, secret: str) -> int | None:
        """The client's sign-in that this authorization code or refresh token, current or used, belongs to."""
        family = digest(secret.partition(".")[0])
        for number, sign_in in self.current().items():
            if sign_in.family == family and sign_in.client.client_id == client.client_id:
                return number
        return None

    # Approval

    def allow(self, code: str) -> None:
        """Let ``code`` approve one client in the next minutes, in place of an earlier code."""
        with self.lock:
            self.login = digest(plain(code)), time.time() + CODE_LIFE

    def approves(self, typed: object) -> bool:
        with self.lock:
            login = self.login
            if not (isinstance(typed, str) and login and login[0] == digest(plain(typed))) or login[1] < time.time():
                return False
            self.login = None
            return True

    def wait(self, waiting: Waiting) -> None:
        now = time.time()
        others = {i: w for i, w in self.waiting.items() if w.expires > now and i != waiting.client.client_id}
        if len(others) >= MAX_WAITING:
            # Rather one without a page: behind a login in front of /authorize, a stranger cannot get one.
            del others[next((i for i, w in others.items() if not w.page), next(iter(others)))]
        self.waiting = {**others, waiting.client.client_id: waiting}

    async def approve(self, request: Request) -> Response:
        """The page that says who asks, and approves it for the code from the bot."""
        sent = await request.form() if request.method == "POST" else request.query_params
        now = time.time()
        found = (w for w in self.waiting.values() if w.page and w.page == sent.get("request") and w.expires > now)
        waiting = next(found, None)
        ended = "<p>This sign-in is over. Start it again in the client.</p>"
        if waiting is None:
            return HTMLResponse(PAGE.format(ended), 400, headers=PAGE_HEADERS)
        client, params, error = waiting.client, waiting.params, ""
        assert params is not None  # authorize() gives a page only together with them
        if request.method == "POST":
            if self.approves(sent.get("code")):
                del self.waiting[client.client_id]
                code = Code(
                    code=f"{secrets.token_urlsafe(16)}.{secrets.token_urlsafe(32)}",
                    client=client,
                    client_id=client.client_id,
                    scopes=[SCOPE],
                    expires_at=now + CODE_LIFE,
                    code_challenge=params.code_challenge,
                    redirect_uri=params.redirect_uri,
                    redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,
                )
                self.codes = {**{c: old for c, old in self.codes.items() if old.expires_at > now}, code.code: code}
                issuer = str(self.settings.issuer_url)
                back = construct_redirect_uri(str(params.redirect_uri), code=code.code, state=params.state, iss=issuer)
                return RedirectResponse(back, 303, headers=PAGE_HEADERS)
            waiting.wrong += 1
            if waiting.wrong >= WRONG_CODES:
                waiting.page = None
                return HTMLResponse(PAGE.format(ended), 400, headers=PAGE_HEADERS)
            error = "That code is wrong or no longer valid."
        uri = params.redirect_uri
        where = " on this computer" if is_loopback(uri) else ", an app on this device" if is_app(uri) else ""
        form = FORM.format(
            name=html.escape(cast(str, client.client_name)),  # register_client names every client
            target=html.escape(target(uri) + where),
            address=html.escape(str(uri)),
            error=error,
            page=waiting.page,
        )
        return HTMLResponse(PAGE.format(form), 400 if error else 200, headers=PAGE_HEADERS)

    # What the SDK's handlers call

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        waiting = self.waiting.get(client_id)
        if waiting and waiting.expires > time.time():
            return waiting.client
        approved = itertools.chain(self.codes.values(), self.current().values())
        return next((entry.client for entry in approved if entry.client.client_id == client_id), None)

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        uris = client_info.redirect_uris or []
        if len(uris) > MAX_REDIRECTS or not all(is_allowed(uri) for uri in uris):
            allowed = "https, http on a loopback address and an app's own scheme"
            raise RegistrationError("invalid_redirect_uri", f"Only {allowed} are allowed, at most {MAX_REDIRECTS}")
        name = "".join(char for char in client_info.client_name or "" if char.isprintable())
        secret = client_info.client_secret  # from the SDK, for a client that did not ask for the method "none"
        # Everything else a stranger sent is dropped.
        kept = Client(
            client_id=client_info.client_id,
            client_name=name.strip()[:MAX_NAME] or "unnamed",
            redirect_uris=uris,
            # ClientRequest makes a Basic header look like this too.
            token_endpoint_auth_method="client_secret_post" if secret else "none",
            client_secret=digest(secret) if secret else None,
            scope=SCOPE,
        )
        # client_info is also the answer to the client, which needs the secret itself.
        told = {"client_secret", "client_secret_expires_at", "token_endpoint_auth_method"}
        for field in OAuthClientInformationFull.model_fields.keys() - told:
            setattr(client_info, field, getattr(kept, field))
        self.wait(Waiting(kept, time.time() + WAITING_LIFE))

    def is_own(self, resource: str) -> bool:
        """Whether a client means this bridge. If not, it would send its token to another server."""
        own = str(self.settings.issuer_url).rstrip("/")
        try:
            return str(AnyUrl(resource)).rstrip("/") in (own, f"{own}/mcp")
        except ValueError:
            return False

    async def authorize(self, client: OAuthClientInformationFull, params: AuthorizationParams) -> str:
        if params.resource is not None and not self.is_own(params.resource):
            raise AuthorizeError("invalid_target", "This server only gives access to its own /mcp")
        if len(params.state or "") + len(params.code_challenge) > MAX_STATE:
            raise AuthorizeError("invalid_request", "state is too long")
        params.resource = None  # checked, and the one other value of any length
        page = secrets.token_urlsafe(16)
        own = cast(Client, client)  # what get_client returned
        self.wait(Waiting(own, time.time() + WAITING_LIFE, params, page))
        return f"/approve?request={page}"

    async def load_authorization_code(self, client: OAuthClientInformationFull, authorization_code: str) -> Code | None:
        with self.lock:
            code = self.codes.get(authorization_code)
            if code is None and (number := self.number_of(client, authorization_code)) is not None:
                self.end(number)  # used before: one of the two who had it is not the client
            return code

    async def exchange_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: Code
    ) -> OAuthToken:
        with self.lock:
            del self.codes[authorization_code.code]
            refresh = f"{authorization_code.code.partition('.')[0]}.{secrets.token_urlsafe(32)}"
            today = f"{datetime.datetime.now(self.timezone):%Y-%m-%d}"
            return self.issue(next(self.numbers), refresh, client, target(authorization_code.redirect_uri), today)

    async def load_refresh_token(self, client: OAuthClientInformationFull, refresh_token: str) -> RefreshToken | None:
        with self.lock:
            number = self.number_of(client, refresh_token)
            if number is None:
                return None
            if self.listed[number].refresh != digest(refresh_token):
                self.end(number)  # replaced before: as with a used code
                return None
            return RefreshToken(token=refresh_token, client_id=client.client_id, scopes=[SCOPE])

    async def exchange_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: RefreshToken, scopes: list[str]
    ) -> OAuthToken:
        with self.lock:
            number = self.number_of(client, refresh_token.token)
            if number is None:  # ended by /mcp off since it was loaded
                raise TokenError("invalid_grant")
            refresh = refresh_token.token
            if not client.client_secret:  # then only a token that changes gives away that somebody copied it
                refresh = f"{refresh.partition('.')[0]}.{secrets.token_urlsafe(32)}"
            sign_in = self.listed[number]
            return self.issue(number, refresh, client, sign_in.redirect_host, sign_in.created)

    async def load_access_token(self, token: str) -> AccessToken | None:
        """Only /revoke asks this; ``holder`` is what lets a request in."""
        for sign_in in self.current().values():
            if sign_in.access == digest(token):
                client = sign_in.client.client_id
                return AccessToken(token=token, client_id=client, scopes=[SCOPE], expires_at=sign_in.access_expires)
        return None

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        with self.lock:
            for number, sign_in in self.current().items():
                if digest(token.token) in (sign_in.access, sign_in.refresh):
                    self.end(number)
