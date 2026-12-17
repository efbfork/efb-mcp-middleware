"""EFB middleware that lets an AI agent read bridged chats and send messages over MCP.

It passes every message and status through unchanged; it only starts an MCP server inside the EFB process, which
reads ETM's message log and sends through EFB's coordinator. See docs/DESIGN.md.
"""

from __future__ import annotations

import logging
import os

from ehforwarderbot import utils
from ehforwarderbot.middleware import Middleware
from ehforwarderbot.types import InstanceID, ModuleID
from ruamel.yaml import YAML

from .media import Media
from .read import Reader
from .send import Sender
from .server import access_verifier, build, http_app, serve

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
    """The bridge's settings over DEFAULTS, and the token (from the file or EFB_MCP_TOKEN, else None)."""
    path = utils.get_config_path(McpBridgeMiddleware.middleware_id)
    config = {**DEFAULTS, **((YAML(typ="safe").load(path) if path.exists() else None) or {})}
    return config, config["token"] or os.environ.get("EFB_MCP_TOKEN")


class McpBridgeMiddleware(Middleware):
    middleware_id = ModuleID("mcp.bridge")
    middleware_name = "MCP bridge"
    __version__ = __version__

    def __init__(self, instance_id: InstanceID | None = None):
        super().__init__(instance_id)
        config, token = load_config()
        if not token:
            log.error("MCP bridge: no token in the config file and no EFB_MCP_TOKEN; not serving")
            return
        reader = Reader(config["timezone"], config["chats"])
        sender = Sender(
            config["send_allowed_chats"], config["send_rate_per_minute"], config["echo_channels"], config["echo_prefix"]
        )
        listen = str(config["listen"])
        team, aud = config["access_team"], config["access_aud"]
        if bool(team) != bool(aud):
            log.error("MCP bridge: access_team and access_aud must both be set; Cloudflare Access tokens are not used")
        verify = access_verifier(team, aud, config["access_emails"]) if team and aud else None
        app = http_app(build(reader, sender, Media(reader)), str(token), config["public_host"], verify)
        if serve(app, listen):
            log.info("MCP bridge: starting on %s", listen if listen.startswith("unix:") else f"http://{listen}/mcp")
