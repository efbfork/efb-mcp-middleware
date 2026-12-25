"""The MCP server: eight tools over Streamable HTTP, and the files of messages to download, on a local port or unix
socket, behind the bearer tokens managed with /mcp, the tokens of clients signed in by OAuth or, if configured, a
Cloudflare Access token."""

from __future__ import annotations

import functools
import hmac
import inspect
import logging
import os
import re
import secrets
import socket
import stat
import sys
import threading
import time
from typing import Annotated, BinaryIO, Literal
from urllib.parse import quote

import anyio
import anyio.to_thread
import jwt
import uvicorn
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import (
    RequestBodyLimitMiddleware,
    TransportSecurityMiddleware,
    TransportSecuritySettings,
)
from pydantic import Field
from pydantic_core import to_json
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response, StreamingResponse

from .media import Media, Unavailable
from .oauth import MAX_BODY, OAuth
from .read import Reader, Running
from .send import Sender, SendError
from .tokens import Tokens

log = logging.getLogger(__name__)
access_log = logging.getLogger(f"{__package__}.access")

# Requests must name this machine in Host (and Origin, if any), so that a web page cannot reach the port through a
# DNS name it controls. An SSH tunnel's local end is one of these too.
LOCAL = ["127.0.0.1:*", "localhost:*", "[::1]:*"]

Chat = Annotated[str, Field(description='A chat id as tools return it, e.g. "milkice.qq group_12345"')]
TopicOrChat = Annotated[
    str,
    Field(
        description="A chat id as tools return it, only the number in it (as of a QQ group), or the t.me/c link of the "
        "chat's topic in Telegram"
    ),
]
TopicGroup = Annotated[
    str | None, Field(description='A Telegram group with topics, by its id in list_chats, e.g. "-1001234567890"')
]
Time = Annotated[
    str,
    Field(description='ISO 8601, "2026-12-16 21:30", "昨天 21:30" or "21:30"; no offset means the server\'s time zone'),
]
Limit = Annotated[int, Field(ge=1, le=200, description="For more than 100 set short: clients cut off long answers")]
Short = Annotated[
    bool,
    Field(
        description="About half the size: each message is a row with the values named in columns, and after them, if "
        "any are set, an object with its other fields"
    ),
]
From = Annotated[
    str | None,
    Field(alias="from", description='"me", "others", a member uid, or a name or part of one that fits one member'),
]
Type = Annotated[
    Literal["text", "image", "animation", "sticker", "video", "voice", "file", "link", "album_upload", "announcement"]
    | None,
    Field(
        description="The type in results. image also finds the texts that stand for a picture whose download failed; "
        "album_upload finds the message about each upload to a QQ group album, but no comments; announcement finds QQ "
        "group announcements"
    ),
]
Source = Annotated[
    str | None,
    Field(
        description='Only chats of this channel, the first word of a chat id, e.g. "milkice.qq"; with - before it only '
        'those of the others: "-qzone.mirror" leaves out the QQ Zone posters'
    ),
]
# Tool calls running at once. Each holds one of ETM's database connections (8 by default) while it reads, and
# forwarding needs the rest.
CONCURRENT_CALLS = 3
CHUNK = 256 * 1024  # bytes of a download held at once
# On every answer about a file. A proxy that kept one would serve it without the token check.
FILE_HEADERS = {
    "Cache-Control": "private, no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",  # the URL may hold a key
}
RANGE = re.compile(r"bytes=([0-9]{0,18})-([0-9]{0,18})")
LINK_LIFE = 60 * 60  # seconds
KEY = re.compile(r"key=([0-9]{1,9})\.([0-9]{1,12})\.([0-9a-f]{64})")
QUERY = re.compile(rf"(?:part=([0-9]{{1,4}})&)?{KEY.pattern}")  # all that a URL with a key may ask


def shortened(record: logging.LogRecord) -> bool:
    """The SDK logs a Host or Origin it refuses in full, and on the paths of the sign-in anybody can send one."""
    record.msg = str(record.msg)[:200]
    return True


logging.getLogger(TransportSecurityMiddleware.__module__).addFilter(shortened)


def without_key(record: logging.LogRecord) -> bool:
    """Drops the lines with a key: at DEBUG, sse_starlette logs each answer and peewee each value an agent asks for.
    The SDK logs the name of a tool that does not exist. uvicorn's request log is off here, but another server in the
    EFB process can turn it on for both."""
    return not KEY.search(record.getMessage())


for name in ("sse_starlette.sse", "peewee", "uvicorn.access", "mcp.server.mcpserver.server"):
    logging.getLogger(name).addFilter(without_key)


class Links:
    """The keys with which the URL from get_media opens one file for an hour without a header. Each belongs to the token
    or sign-in that asked for it and ends with it."""

    def __init__(self, tokens: Tokens, oauth: OAuth | None):
        self.tokens, self.oauth = tokens, oauth
        self.secret = secrets.token_bytes(32)  # only in memory, so a restart ends every link

    def sign(self, target: str, number: int | str, expires: int | str, identity: str) -> str:
        return hmac.new(self.secret, f"{target}\n{number}\n{expires}\n{identity}".encode(), "sha256").hexdigest()

    def key(self, holder: tuple[int, str], target: str) -> str:
        """The key for ``target``: a path, with ?part=n if it asks for one part of a merged message."""
        number, identity = holder
        expires = int(time.time()) + LINK_LIFE
        return f"{number}.{expires}.{self.sign(target, number, expires, identity)}"

    def opens(self, scope) -> bool:
        """Whether the request has a key for exactly its path and part. What is signed is the text as it was sent, so no
        other spelling of the path or the numbers passes."""
        sent = QUERY.fullmatch(scope["query_string"].decode("latin-1"))
        if not sent or scope["method"] not in ("GET", "HEAD"):
            return False
        part, number, expires, signature = sent.groups()
        target = scope["raw_path"].decode("latin-1") + (f"?part={part}" if part else "")
        identity = {**self.tokens.identities(), **(self.oauth.identities() if self.oauth else {})}.get(int(number))
        if identity is None or int(expires) <= time.time():
            return False
        return hmac.compare_digest(signature, self.sign(target, number, expires, identity))


def asked_bytes(header: str, size: int) -> range | None:
    """The bytes that a Range header asks for of a file with ``size`` bytes: an empty range if it has none of them, None
    if the header is not one range of bytes and so does not count."""
    asked = RANGE.fullmatch(header)
    first, last = asked.groups() if asked else ("", "")
    if not first:
        return range(max(size - int(last), 0), size) if last else None
    if last and int(last) < int(first):
        return None
    return range(int(first), min(int(last) + 1, size) if last else size)


def skip(source: BinaryIO, count: int) -> None:
    """Go to byte ``count`` of a file just opened. One that comes over HTTP is read up to there."""
    if source.seekable():
        source.seek(count)
        return
    while count and (piece := source.read(min(CHUNK, count))):
        count -= len(piece)


def attachment(name: str) -> str:
    """The Content-Disposition for a file name: in full, and in ASCII for clients that read only that, as curl does."""
    plain = re.sub(r"[^\w .()+-]", "_", name, flags=re.ASCII)
    return f"attachment; filename=\"{plain}\"; filename*=UTF-8''{quote(name, safe='')}"


def as_table(answer: dict) -> dict:
    """The short form of an answer: each message as a list of the values of ``columns``, and after them, if any are set,
    a dict of its other fields. The chat is a column only if the messages are from several."""
    keys = ("message", "messages", "before", "after", "candidates")
    found = {key: value for key, value in answer.items() if key in keys}
    messages = [message for value in found.values() for message in (value if isinstance(value, list) else [value])]
    chats = {message["chat"] for message in messages}
    columns = ["time", "id", *(["chat"] if len(chats) > 1 else []), "name", "uid", "type", "text"]

    def row(message: dict) -> list:
        fields = {**message, **message["from"]}
        more = {key: value for key, value in fields.items() if value and key not in ("chat", "from", *columns)}
        return [*(fields[column] for column in columns), *([more] if more else [])]

    return {
        **{key: value for key, value in answer.items() if key not in keys},
        **({"chat": chats.pop()} if len(chats) == 1 else {}),
        "columns": columns,
        **{key: [row(m) for m in value] if isinstance(value, list) else row(value) for key, value in found.items()},
    }


def compact(result):
    """What a tool returns, with each dict as the JSON the SDK makes of it, but without its indentation."""
    if isinstance(result, list):
        return [compact(item) for item in result]
    return to_json(result, fallback=str).decode() if isinstance(result, dict) else result


async def unless_given_up(request: Request | None, stop, work):
    """What ``work`` returns. When the client gives up, ``work`` is cancelled and ``stop`` called: cancelling alone waits
    for the thread that runs a query. The SDK cancels a call for a cancel notice, but for a lost connection only from
    protocol 2026-07-28 on, so that is looked for here too."""
    result = error = None

    async def watch():
        try:
            while not (request and await request.is_disconnected()):
                await anyio.sleep(0.5)
            group.cancel_scope.cancel()
        finally:  # also when cancelled: by the SDK, or below, when there is nothing left to stop
            with anyio.CancelScope(shield=True):
                # A limiter of its own, so that it does not wait while other calls take up all threads.
                await anyio.to_thread.run_sync(stop, limiter=anyio.CapacityLimiter(1))

    async with anyio.create_task_group() as group:
        group.start_soon(watch)
        try:
            result = await work()
        except Exception as raised:  # noqa: BLE001 - raised again below, because the group would wrap it
            error = raised
        group.cancel_scope.cancel()
    if error:
        raise error
    return result


def build(reader: Reader, sender: Sender, media: Media) -> MCPServer:
    server = MCPServer(
        "efb",
        instructions="Chats bridged by EH Forwarder Bot (QQ, WeChat) into Telegram. Message ids are "
        "<telegram chat>.<telegram message>, with #n for one part of a merged message; pass ids and cursors "
        f"back as given. Times without an offset are read in {reader.tz.key}, the zone of the times in results. The "
        "description of get_messages explains the fields of a message.",
    )

    calls = threading.BoundedSemaphore(CONCURRENT_CALLS)
    wide_search = anyio.Lock()  # held by a call that reads much: each can keep a processor busy

    async def in_thread(call, wait=None):
        """What ``call`` returns, run in a worker thread as one of the calls, after at most ``wait`` seconds."""

        def run():
            if not calls.acquire(timeout=wait):
                raise ValueError("Nothing was searched: other calls are still running. Try again in a few minutes")
            try:
                return call()
            finally:
                calls.release()

        return await anyio.to_thread.run_sync(run)

    async def limited(context: Context, running: Running, work, wide: bool):
        """What ``work`` returns, which reads until the time of ``running`` is up, waiting included, or the client gives
        up. If it is ``wide``, no other such call runs meanwhile."""

        async def in_turn():
            if not wide:
                return await in_thread(work, max(1, running.left()))
            # The wait takes no place among the calls. If it uses up the time, the answer only says so.
            with anyio.move_on_after(running.left()) as waiting:
                await wide_search.acquire()
            try:
                return await in_thread(work, max(1, running.left()))
            finally:
                if not waiting.cancelled_caught:
                    wide_search.release()

        return await unless_given_up(context.request_context.request, running.stop, in_turn)

    def tool(fn):
        """Register ``fn``, which runs in a worker thread unless it is async. A refusal becomes an error result for the
        agent."""

        @functools.wraps(fn)
        async def run(**kwargs):
            if "from" in kwargs:  # a Python keyword, so the function takes it as from_
                kwargs["from_"] = kwargs.pop("from")
            call = functools.partial(fn, **kwargs)
            try:
                return compact(await (call() if inspect.iscoroutinefunction(fn) else in_thread(call)))
            except (ValueError, SendError) as error:
                # The SDK logs this text, and an agent may have given a link where a message id belongs.
                raise ToolError(KEY.sub("key=...", str(error))) from None

        server.add_tool(run, structured_output=False)

    @tool
    def list_chats(
        query: str | None = None,
        type: str | None = None,
        active_since: Time | None = None,
        limit: Annotated[
            int, Field(ge=1, le=500, description="With more than 250, clients can cut off the answer")
        ] = 50,
        topic_group: TopicGroup = None,
        source: Source = None,
    ) -> dict:
        """Chats, most recently active first, with the last message time and the number of messages since
        active_since (default: the last 7 days), and the Telegram topic each is bridged to. query matches name, alias
        or chat id; type is group or private. With active_since only chats active since then, with topic_group only
        the chats with a topic in it. Name and type are null for a chat known only by its messages or topic. A chat
        "qzone.mirror <QQ number>" has the QQ Zone posts of the person it is named after; its type is null."""
        return reader.list_chats(query, type, active_since, limit, topic_group, source)

    @tool
    def get_chat(chat: TopicOrChat) -> dict:
        """A chat and the members seen in its messages of the last 7 days."""
        return reader.get_chat(chat)

    @tool
    async def get_messages(
        context: Context,
        chat: TopicOrChat | None = None,
        before: str | None = None,
        after: str | None = None,
        from_: From = None,
        limit: Limit = 50,
        topic_group: TopicGroup = None,
        short: Short = False,
    ) -> dict:
        """Messages of a chat, or of all chats in a topic group, in time order: the newest, or those before/after a time
        or message id (one from another chat counts as its time). To follow chats, use get_updates; for a sender or a
        type in all chats, use search_messages. While has_more, pass cursor as before (or as after, if this call had
        after) for the next page; without it, there are no more. With from, a call looks as far back (or on) as the chat
        goes, unless that takes too long. If a page is not full but there may be more, incomplete says how far the call
        got. Here and in the other lists, a text with media_status stands for a QQ picture whose download failed: with
        backup, get_media has a copy; with failed, it looks for one and else says whether to ask again later.
        original_time, where set, is when a message that came late was sent, or when a QQ Zone post, in a chat
        "qzone.mirror <QQ number>", was published; time, by which all are listed and searched, is when a message reached
        Telegram. A card that shares a QQ Zone post has shared_post, the id of the message with that post, if it is in
        such a chat. reply_to is the id of the message that a reply answers; it is null if that one is not in the log,
        and for older replies in QQ, which only quote it at the start of their text. A card about a QQ group album has
        event (upload or comment) and batch_id, the number of the upload in its album; one about an upload also has
        album, declared_count if QQ states it, and pictures, the ids to give get_media."""
        running = Running()
        read = functools.partial(reader.get_messages, chat, before, after, from_, limit, topic_group, running)
        # Nearly every message fits others, so that reads no more than a call without from.
        answer = await limited(context, running, read, from_ != "others") if from_ else await in_thread(read)
        return as_table(answer) if short else answer

    @tool
    async def search_messages(
        context: Context,
        query: Annotated[
            str,
            Field(
                description="Words, separated by spaces, that must all be in a message, in any order, also inside "
                'longer words; a "phrase in quotes" counts as one word. No wildcards'
            ),
        ] = "",
        chat: TopicOrChat | None = None,
        from_: From = None,
        since: Time | None = None,
        until: Annotated[str | None, Field(description="A time, or the cursor of the last call")] = None,
        limit: Limit = 30,
        topic_group: TopicGroup = None,
        type: Type = None,
        source: Source = None,
        short: Short = False,
    ) -> dict:
        """Messages whose text has all words of query (case ignored), newest first, between since and until: by default
        the last 7 days. The sender's name is not searched; for that use from. Of a card of type link, the title,
        address and description that text shows are not searched either: list such cards with type and no query. Of a
        range of more than 30 days only the last 30 are searched, and note says so. Without chat and source, QQ Zone
        posts are left out, and note says so too: set source to "qzone.mirror" to search only those. With chat,
        topic_group, from or type, query can be left out. While has_more, call again with the same arguments, since as
        this call returned it, and cursor as until for the next page. A search that takes too long is stopped, and
        incomplete then says how far it got. Name the chat if you know it: searches over several chats, and those for a
        sender or type without a query, wait for each other."""
        running = Running()
        search = functools.partial(
            reader.search_messages, query, chat, from_, since, until, limit, topic_group, type, source, running
        )
        # In one chat too, a search for a sender or type reads the pickles of many merged messages, unless a word leaves
        # out most of them.
        wide = not chat or bool(from_ or type) and not query.strip()
        answer = await limited(context, running, search, wide)
        return as_table(answer) if short else answer

    @tool
    def locate(
        ref: Annotated[str, Field(description="A t.me/c link, a message id, a slave message id or a time")],
        chat: TopicOrChat | None = None,
        context: Annotated[int, Field(ge=0, le=50)] = 10,
        short: Short = False,
    ) -> dict:
        """Find one message and return it with context messages either side. Several matches come back as
        candidates to choose from. For the id of a message that was sent again as a new one, message is the new one
        and moved_from the id you gave."""
        answer = reader.locate(ref, chat, context)
        return as_table(answer) if short else answer

    @tool
    def get_updates(
        since: Annotated[str, Field(description="The cursor of the last call, or a time; at most 30 days ago")],
        chats: list[TopicOrChat] | None = None,
        topic_group: TopicGroup = None,
        short: Short = False,
    ) -> dict:
        """To follow chats, all or those given: the messages that arrived after since, including parts added later to a
        merged message, in arrival order, and the cursor to give as since next time. At most about 100 messages per
        call: while has_more, call again with the cursor. A message shows up here a minute after it arrives."""
        answer = reader.get_updates(since, chats, topic_group)
        return as_table(answer) if short else answer

    @tool
    def get_media(
        message: Annotated[
            str | list[str], Field(description="A message id, or a list of ids, which is answered as with urls_only")
        ],
        context: Context,
        max_side: Annotated[int, Field(ge=64, le=2048)] = 1024,
        urls_only: Annotated[
            bool,
            Field(description="No pictures, only descriptions: of a message without #n, one for each of its files"),
        ] = False,
    ) -> list | dict:
        """The picture of a photo, sticker, animation (its first frame) or picture file, shrunk to fit max_side; for
        other kinds only a description. The description of a file has its size and a url, to GET as it is, for example
        with curl, or to give to the user to open. With a key in it, the url needs no header and works for an hour; it
        is private, because it opens the file for anyone who has it. If it stops working, call again. A file sent in QQ
        also has its filename. A large file takes time, one of 200 MB a minute or more: set no short time limit, and use
        curl -f -C - -o <file>, which goes on where it stopped if run again, if need be with a new url.
        A QQ picture comes from a backup server if it is there, also one that never reached Telegram. If there is no
        copy of that one, error says so and whether to ask again later; sent_later_as is the message in which it came
        later. copy says what the url of a picture gives: the original, a re-encoded copy, or telegram: Telegram's copy,
        usually compressed or converted. A note instead of a file says why. In a merged message, or one for an
        album upload, each picture has its own id with #n; the id without it gives the first that Telegram has and all
        that never reached it. The id of a message that was sent again gives every file of the new one, with the id you
        gave as moved_from. A QQ Zone post, in a chat "qzone.mirror <QQ number>", is listed as text, but its id gives
        all its pictures and videos (QQ hands out only the first 9 pictures); copy is then mirror: the file as saved
        from QQ Zone.
        For many files, set urls_only or give a list of ids: files then has only descriptions, for a picture with width,
        height and md5 (that of the original in QQ) where known. The files are not read whole, so copy is backup for one
        from the backup server: it is the original if its MD5 is md5. A call gives at most 50 files; call again with the
        ids in left."""
        request = context.request_context.request
        key = request and request.scope.get("media_key")
        if urls_only or isinstance(message, list):
            return media.describe(message if isinstance(message, list) else [message], key)
        return media.get(message, max_side, key)

    @server.custom_route("/media/{message}", methods=["GET"])
    async def download(request: Request) -> Response:
        """The file of a message, or with ?part=n of one part of a merged message, read and sent piece by piece: all of
        it, or the one range of bytes asked for. Its type is not told here, so that a browser never opens what somebody
        sent."""

        def opened():
            part = request.query_params.get("part")
            number = None if part is None else int(part)  # not a number: a 404, as for a bad id
            with calls:  # not while the file is sent: that needs no database connection
                return media.open(request.path_params["message"], number)

        try:
            file = await anyio.to_thread.run_sync(opened)
        except ValueError as error:
            return PlainTextResponse(str(error), 404, headers=FILE_HEADERS)
        except Unavailable as error:
            return PlainTextResponse(str(error), error.status, headers=FILE_HEADERS)

        sent = range(sys.maxsize if file.size is None else file.size)  # the bytes of the file, here all of them
        status, headers = 200, {**FILE_HEADERS}
        if file.name:
            headers["Content-Disposition"] = attachment(file.name)
        if file.resumable and file.size is not None:
            headers["Accept-Ranges"] = "bytes"
            asked = None
            # With If-Range the range counts only for the version named there, and no answer from here names one.
            if request.method == "GET" and "if-range" not in request.headers:
                asked = asked_bytes(request.headers.get("range", ""), file.size)
            if asked:
                sent, status = asked, 206
                headers["Content-Range"] = f"bytes {asked.start}-{asked.stop - 1}/{file.size}"
            elif asked is not None:
                file.source.close()
                headers["Content-Range"] = f"bytes */{file.size}"
                return PlainTextResponse(f"The file has only {file.size} bytes", 416, headers=headers)
        if file.size is not None:
            headers["Content-Length"] = str(len(sent))

        async def pieces():
            with file.source:
                if sent.start:
                    await anyio.to_thread.run_sync(skip, file.source, sent.start)
                left = 0 if request.method == "HEAD" else len(sent)
                while left and (piece := await anyio.to_thread.run_sync(file.source.read, min(CHUNK, left))):
                    left -= len(piece)
                    yield piece

        return StreamingResponse(pieces(), status, headers=headers, media_type="application/octet-stream")

    @tool
    def send_message(
        chat: Chat,
        text: str | None = None,
        image: Annotated[str | None, Field(description="base64, or a file path on the EFB host")] = None,
        reply_to: Annotated[str | None, Field(description="A message id of the same chat")] = None,
    ) -> dict:
        """Send text, an image or both to a chat as yourself, only where the configuration allows it."""
        return sender.send(chat, text, image, reply_to)

    return server


def access_verifier(team: str, aud: str, emails: list[str]):
    """A function telling whether a ``Cf-Access-Jwt-Assertion`` is a current Cloudflare Access token for the app ``aud``
    of the team domain ``team`` (and, if ``emails`` is not empty, for one of those users). The signing keys come from
    the team's JWKS, which PyJWT caches for five minutes; it fetches with blocking I/O, so call it in a thread. It
    returns the token's claims if it is, else None."""
    issuer = f"https://{team}"
    keys = jwt.PyJWKClient(f"{issuer}/cdn-cgi/access/certs")
    allowed = {email.lower() for email in emails}

    def verify(assertion: str) -> dict | None:
        try:
            key = keys.get_signing_key_from_jwt(assertion)
            claims = jwt.decode(
                assertion, key, algorithms=["RS256"], audience=aud, issuer=issuer, options={"require": ["exp"]}
            )
        except jwt.PyJWTError:
            return None
        return claims if not allowed or str(claims.get("email", "")).lower() in allowed else None

    return verify


def http_app(
    server: MCPServer, tokens: Tokens, public_host: str | None = None, verify_access=None, oauth: OAuth | None = None
):
    """The server's ASGI app, with /mcp and /media/<message id>; every HTTP request must carry
    ``Authorization: Bearer <token>`` with a token that is one of ``tokens`` at that moment, or, if ``verify_access`` is
    given, a ``Cf-Access-Jwt-Assertion`` it accepts, or, for one file, the key from get_media. ``public_host`` is a
    further Host (and, over https, Origin) to allow, the name a reverse proxy or tunnel forwards. With ``oauth``, the
    token of a client signed in there is accepted too, and its own paths, spelled exactly so, are open to everybody."""
    hosts = [*LOCAL, public_host] if public_host else LOCAL
    origins = [f"http://{host}" for host in LOCAL] + ([f"https://{public_host}"] if public_host else [])
    security = TransportSecuritySettings(allowed_hosts=hosts, allowed_origins=origins)
    app = server.streamable_http_app(transport_security=security)
    routes = oauth.routes() if oauth else []
    app.router.routes.extend(routes)
    open_paths = {route.path.encode() for route in routes}
    open_app = RequestBodyLimitMiddleware(app, MAX_BODY)
    challenge = {"WWW-Authenticate": oauth.challenge if oauth else "Bearer"}
    hosts_check = TransportSecurityMiddleware(security)  # the SDK applies it to /mcp only
    links = Links(tokens, oauth)
    if verify_access and not access_log.isEnabledFor(logging.INFO):
        # EFB's default logging drops INFO: write the "Access user" line to stderr ourselves, only then, so that
        # under --verbose or a logging config that enables it the line is not written twice.
        access_log.setLevel(logging.INFO)
        access_log.propagate = False
        access_log.addHandler(logging.StreamHandler())

    async def guarded(scope, receive, send):
        if scope["type"] == "http" and scope["raw_path"] in open_paths:
            answer = await hosts_check.validate_request(Request(scope)) or open_app
            return await answer(scope, receive, send)
        if scope["type"] == "http":
            headers = dict(scope["headers"])
            assertion = headers.get(b"cf-access-jwt-assertion", b"").decode("latin-1")
            scheme, _, token = headers.get(b"authorization", b"").partition(b" ")
            bearer = scheme.lower() == b"bearer"
            holder = (tokens.holder(token) or (oauth and oauth.holder(token))) if bearer else None
            if holder:
                scope["media_key"] = functools.partial(links.key, holder)  # for get_media
            allowed = holder or links.opens(scope)
            claims = None
            if not allowed and verify_access and assertion:
                claims = await anyio.to_thread.run_sync(verify_access, assertion)
                allowed = bool(claims)
            if not allowed:
                deny = PlainTextResponse("Unauthorized", 401, headers=challenge)
                return await deny(scope, receive, send)
            if claims:
                access_log.info("Access user %s: %s", claims.get("email"), scope["method"])
            if refusal := await hosts_check.validate_request(Request(scope)):
                return await refusal(scope, receive, send)
        await app(scope, receive, send)

    return guarded


def bind_unix(path: str) -> socket.socket:
    """A listening unix socket at ``path`` that only its owner can connect to. A socket file left by an earlier run is
    removed first; any other file there is an error."""
    try:
        if stat.S_ISSOCK(os.lstat(path).st_mode):
            os.unlink(path)
    except FileNotFoundError:
        pass
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    previous = os.umask(0o177)  # the file is never visible with wider permissions
    try:
        sock.bind(path)
        os.chmod(path, 0o600)
        sock.listen()
    except OSError:
        sock.close()
        raise
    finally:
        os.umask(previous)
    return sock


def serve(app, listen: str) -> uvicorn.Server | None:
    """Run ``app`` in a daemon thread, off EFB's main thread (uvicorn then installs no signal handlers), on
    ``host:port`` or ``unix:<path>``. If the address is taken, the error is logged and the thread ends (or, for a
    socket that cannot be created, nothing starts); EFB keeps running."""
    # log_config=None: leave EFB's logging as it is.
    if listen.startswith("unix:"):
        config = uvicorn.Config(app, log_config=None, access_log=False)
        try:
            sockets = [bind_unix(listen[len("unix:") :])]
        except OSError as error:
            log.error("MCP bridge: cannot listen on %s: %s", listen, error)
            return None
    else:
        host, _, port = listen.rpartition(":")
        config = uvicorn.Config(app, host=host.strip("[]"), port=int(port), log_config=None, access_log=False)
        sockets = None
    server = uvicorn.Server(config)
    threading.Thread(target=server.run, args=(sockets,), name="mcp bridge", daemon=True).start()
    return server
