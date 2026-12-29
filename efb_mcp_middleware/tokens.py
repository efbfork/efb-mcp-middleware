"""The bearer tokens the bridge accepts, and the Telegram command ``/mcp`` with which ETM's admins manage them and the
clients signed in by OAuth."""

from __future__ import annotations

import datetime
import hashlib
import html
import json
import logging
import os
import secrets
from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, cast

from telegram.constants import ChatType, ParseMode
from telegram.ext import ApplicationHandlerStop, CommandHandler, filters

if TYPE_CHECKING:
    from efb_telegram_master.bot_manager import TelegramBotManager
    from telegram import Update, User
    from telegram.ext import ContextTypes

    from .oauth import OAuth

log = logging.getLogger(__name__)

USAGE = (
    "/mcp new adds a token, /mcp rotate <n> replaces token n, /mcp login gives a code to sign in a client that has only "
    "the URL, /mcp off <n> revokes token n or ends sign-in n."
)
# Without the characters that are easily taken for another one.
ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
# ETM handles updates in the groups -2, -1 and 0. In an earlier one, /mcp never gets as far as a linked chat.
HANDLER_GROUP = -3
# PTB logs each API call and its result at DEBUG, and an answer it cannot parse at ERROR. An ExtBot is what PTB makes when
# it builds the bot itself.
PTB_LOGGERS = ("telegram.Bot", "telegram.ext.ExtBot", "telegram.request.BaseRequest")


def replace_file(path: Path, content: str) -> None:
    """Write ``path``, readable only by its owner, whole or not at all."""
    temporary = path.with_suffix(".tmp")
    with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as file:
        file.write(content)
    os.replace(temporary, path)


class Tokens:
    """The accepted tokens by number, each as its SHA-256 and creation date, kept in a 600 file. ``listed`` is replaced
    whole and never edited, so the HTTP server's thread can read it at any time."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.listed: dict[int, dict[str, str]] = {}
        try:
            if path.exists():
                self.listed = {
                    int(number): {"sha256": str(token["sha256"]), "created": str(token["created"])}
                    for number, token in json.loads(path.read_text()).items()
                }
        except Exception as error:  # noqa: BLE001 - whatever is wrong with the file, EFB has to start
            log.error("MCP bridge: cannot read %s, so no token is accepted: %s", path, type(error).__name__)

    def identities(self) -> dict[int, str]:
        """What each number stands for now: /mcp rotate changes it."""
        return {number: token["sha256"] for number, token in self.listed.items()}

    def holder(self, token: bytes) -> tuple[int, str] | None:
        """The number and identity of ``token`` if it is accepted."""
        # A plain hash is enough for 256 random bits.
        digest = hashlib.sha256(token).hexdigest()
        return next((held for held in self.identities().items() if held[1] == digest), None)

    def save(self, listed: dict[int, dict[str, str]]) -> None:
        """Accept exactly ``listed`` from the next request on; if the file cannot be written, nothing changes."""
        replace_file(self.path, json.dumps(listed))
        self.listed = listed


@contextmanager
def unlogged(token: str | None):
    """Keep ``token`` out of PTB's log while it is sent."""

    def without_token(record: logging.LogRecord) -> bool:
        return token is None or token not in record.getMessage()

    loggers = [logging.getLogger(name) for name in PTB_LOGGERS]
    for logger in loggers:
        logger.addFilter(without_token)
    try:
        yield
    finally:
        for logger in loggers:
            logger.removeFilter(without_token)


class Command:
    """``/mcp`` in any chat of the bot. The answer goes to the admin's private chat; a group only hears that it did."""

    def __init__(self, tokens: Tokens, oauth: OAuth, timezone: datetime.tzinfo, public_host: str | None) -> None:
        self.tokens, self.oauth, self.timezone, self.public_host = tokens, oauth, timezone, public_host

    def overview(self, first: str = "") -> str:
        listed = [f"Token {number}, created {token['created']}" for number, token in self.tokens.listed.items()]
        listed += [f"Sign-in {number}: {sign_in}" for number, sign_in in self.oauth.current().items()]
        return html.escape(
            "\n".join([*filter(None, [first]), *(listed or ["There is no token and no sign-in."]), "", USAGE])
        )

    def plan(self, args: list[str]) -> tuple[str, str | None, Callable[[], None] | None]:
        """The answer to the command (HTML), the new token or code in it, and what makes the change, if there is one."""
        listed = self.tokens.listed
        if args == ["login"]:
            return self.login()
        if args == ["new"]:
            number = next(self.oauth.numbers)
        elif args == ["rotate"] and len(listed) == 1:
            (number,) = listed
        elif args == ["rotate"] and listed:
            return self.overview("Which one? Send /mcp rotate <n>."), None, None
        elif len(args) == 2 and args[0] in ("rotate", "off"):
            number = int(args[1]) if args[1].isdecimal() else None
            if number in self.oauth.current():
                if args[0] == "off":
                    return f"Sign-in {number} is ended.", None, lambda: self.oauth.end(number)
                return f"Sign-in {number} renews its own tokens. /mcp off {number} ends it.", None, None
            if number not in listed:
                return self.overview("There is no such token or sign-in."), None, None
            if args[0] == "off":
                left = {n: t for n, t in listed.items() if n != number}
                return f"Token {number} is revoked.", None, lambda: self.tokens.save(left)
        else:
            return self.overview(), None, None
        token = secrets.token_urlsafe(32)
        lines = [f"Token {number}, shown only now:", f"<code>{token}</code>"]
        if number in listed:
            lines[0] = f"Token {number} has a new value, shown only now; the old one is revoked:"
        if self.public_host:
            lines.append(f"<code>https://{html.escape(self.public_host)}/mcp</code>")
        lines.append("It opens every chat the bridge serves. Delete this message when you have stored it.")
        entry = {
            "sha256": hashlib.sha256(token.encode()).hexdigest(),
            "created": f"{datetime.datetime.now(self.timezone):%Y-%m-%d}",
        }
        return "\n\n".join(lines), token, lambda: self.tokens.save({**listed, number: entry})

    def login(self) -> tuple[str, str, Callable[[], None]]:
        letters = "".join(secrets.choice(ALPHABET) for _ in range(10))  # 49 random bits
        code = f"{letters[:5]}-{letters[5:]}"
        answer = (
            f"Code to sign in one client, valid for 5 minutes:\n\n<code>{code}</code>\n\n"
            "Use it only if you have just added the client yourself. Type it only into the page the client opened, at "
            f"<code>{html.escape(self.oauth.url)}/approve</code>. It gives that client every chat the bridge serves."
        )
        return answer, code, lambda: self.oauth.allow(code)

    async def __call__(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        message = update.message
        assert message is not None  # add_command asks only for messages
        notice = None if message.chat.type == ChatType.PRIVATE else "The answer is in your private chat with me."
        try:
            answer, secret, change = self.plan(cast("list[str]", context.args))  # a CommandHandler sets them
            # Sent before it counts: if Telegram refuses the message, everything stays as it is.
            with unlogged(secret):
                admin = cast("User", update.effective_user)  # the filter lets only an admin's message here
                await context.bot.send_message(admin.id, answer, parse_mode=ParseMode.HTML)
            if change:
                change()
        except Exception as error:  # noqa: BLE001 - only its type is logged, which cannot hold the token
            log.error("MCP bridge: /mcp failed and changed nothing: %s", type(error).__name__)
            notice = (
                "That failed and changed nothing: every token and sign-in is as it was. "
                "If you have no private chat with me yet, open one and try again."
            )
        if notice:
            try:
                await message.reply_text(notice)
            except Exception as error:  # noqa: BLE001 - as above
                log.error("MCP bridge: could not reply to /mcp: %s", type(error).__name__)
        # After any other end ETM would handle the message too, and send it on to a linked chat.
        raise ApplicationHandlerStop


def add_command(bot_manager: TelegramBotManager, command: Command) -> None:
    """Have ETM's bot answer ``/mcp`` from ETM's admins. Everyone else's goes to ETM, which ignores them."""
    allowed = filters.User(user_id=bot_manager.admins) & filters.UpdateType.MESSAGE
    bot_manager.dispatcher.add_handler(CommandHandler("mcp", command, filters=allowed), group=HANDLER_GROUP)
