"""EFB middleware that lets an AI agent read bridged chats and send messages over MCP.

It passes every message and status through unchanged. It starts an MCP server inside the EFB process, which reads
ETM's message log and sends through EFB's coordinator, and answers the admins' /mcp command on ETM's bot, which manages
who gets in: tokens, and clients signed in by OAuth. See docs/DESIGN.md.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from ehforwarderbot import coordinator, utils
from ehforwarderbot.middleware import Middleware
from ehforwarderbot.types import InstanceID, ModuleID
from ruamel.yaml import YAML

from .media import Media
from .oauth import OAuth
from .qzone import Saved
from .read import Reader, parse_message_id
from .send import Sender
from .server import LOCAL, access_verifier, build, http_app, serve
from .tokens import Command, Tokens, add_command

__version__ = "0.1.0"

log = logging.getLogger(__name__)

DEFAULTS = {
    "listen": "127.0.0.1:8766",
    "token": None,
    "timezone": "Asia/Shanghai",
    "chats": ["*"],
    "send_allowed_chats": [],
    "send_rate_per_minute": 5,
    "echo_channels": [],
    "echo_prefix": "🤖 ",
    "public_host": None,
    "access_team": None,
    "access_aud": None,
    "access_emails": [],
}


def load_config() -> tuple[dict, str | None]:
    """The bridge's settings over DEFAULTS, and the token ``efb-mcp-stdio`` presents (from the file or EFB_MCP_TOKEN,
    else None). The bridge accepts it only while it is one of its Tokens."""
    path = utils.get_config_path(McpBridgeMiddleware.middleware_id)
    config = {**DEFAULTS, **((YAML(typ="safe").load(path) if path.exists() else None) or {})}
    return config, config["token"] or os.environ.get("EFB_MCP_TOKEN")


def backup_server() -> str | None:
    """The base address of the backup server's pictures: ``server_base_url`` of the qqimg.fallback middleware, which
    uploads them there. None without it, and then none is fetched."""
    profile = utils.get_config_path(McpBridgeMiddleware.middleware_id).parent.parent
    try:
        return YAML(typ="safe").load(profile / "qqimg.fallback" / "config.yaml")["server_base_url"].rstrip("/") or None
    except Exception as error:  # noqa: BLE001 - another plugin's file; everything else works without it
        log.warning(
            "MCP bridge: no server_base_url of qqimg.fallback (%s), so no picture is fetched from the backup server",
            type(error).__name__,
        )
        return None


def saved_posts() -> Saved | None:
    """The folder with the files of QQ Zone posts, from the config of the qzone.mirror middleware. None without it."""
    profile = utils.get_config_path(McpBridgeMiddleware.middleware_id).parent.parent
    try:
        config = YAML(typ="safe").load(profile / "qzone.mirror" / "config.yaml")
        return Saved(config["saved_url"].rstrip("/"), config.get("saved_user"), config.get("saved_password_file"))
    except FileNotFoundError:
        return None
    except Exception as error:  # noqa: BLE001 - another plugin's file; everything else works without it
        log.warning(
            "MCP bridge: no saved_url of qzone.mirror (%s), so no pictures of QQ Zone posts are given",
            type(error).__name__,
        )
        return None


def moved_messages(path: Path) -> dict[str, str]:
    """The ids of messages that were sent again, each with that of the new message, from the JSON object in ``path``; {}
    without the file."""
    try:
        moved = json.loads(path.read_text()) if path.exists() else {}
        return {parse_message_id(old)[0]: parse_message_id(new)[0] for old, new in moved.items()}
    except Exception as error:  # noqa: BLE001 - EFB has to start; everything else works without it
        log.error("MCP bridge: cannot read %s, so old ids in it are not found: %s", path, type(error).__name__)
        return {}


class McpBridgeMiddleware(Middleware):
    middleware_id = ModuleID("mcp.bridge")
    middleware_name = "MCP bridge"
    __version__ = __version__

    def __init__(self, instance_id: InstanceID | None = None):
        super().__init__(instance_id)
        config, _ = load_config()
        moved = moved_messages(utils.get_data_path(self.middleware_id) / "moved.json")
        reader = Reader(config["timezone"], config["chats"], moved)
        sender = Sender(
            config["send_allowed_chats"], config["send_rate_per_minute"], config["echo_channels"], config["echo_prefix"]
        )
        listen = str(config["listen"])
        team, aud = config["access_team"], config["access_aud"]
        if bool(team) != bool(aud):
            log.error("MCP bridge: access_team and access_aud must both be set; Cloudflare Access tokens are not used")
        verify = access_verifier(team, aud, config["access_emails"]) if team and aud else None
        tokens = Tokens(utils.get_data_path(self.middleware_id) / "tokens.json")
        # The address the bridge is called by. A unix socket has none of its own: this is the one it gets through curl or
        # an ssh forward. Listening on every interface, the bridge still answers only to a loopback name.
        host, _, port = listen.rpartition(":")
        local = listen if f"{host}:*" in LOCAL else f"127.0.0.1:{port if port.isdecimal() else 8766}"
        url = f"https://{config['public_host']}" if config["public_host"] else f"http://{local}"
        path = tokens.path.with_name("oauth.json")
        try:
            oauth = OAuth(path, url, reader.tz, tokens)
        except ValueError as error:  # EFB has to start, and the tokens to work
            log.error(
                "MCP bridge: clients cannot sign in by OAuth, because public_host or the port in listen is not valid: "
                "%s",
                type(error).__name__,
            )
            oauth = OAuth(path, "http://127.0.0.1:8766", reader.tz, tokens)
        try:
            add_command(coordinator.master.bot_manager, Command(tokens, oauth, reader.tz, config["public_host"]))
        except Exception as error:  # noqa: BLE001 - ETM's internals; without them the bridge still serves the tokens it has
            log.error("MCP bridge: no /mcp command in Telegram: %s: %s", type(error).__name__, error)
        sightings = tokens.path.parent.with_name("qqimg.fallback") / "queue.sqlite"
        media = Media(reader, url=url, backup=backup_server(), sightings=sightings, saved=saved_posts())
        server = build(reader, sender, media)
        app = http_app(server, tokens, config["public_host"], verify, oauth)
        if serve(app, listen):
            log.info("MCP bridge: starting on %s", listen if listen.startswith("unix:") else f"http://{listen}/mcp")
