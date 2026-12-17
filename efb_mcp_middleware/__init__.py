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
from .server import build, http_app, serve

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
}


class McpBridgeMiddleware(Middleware):
    middleware_id = ModuleID("mcp.bridge")
    middleware_name = "MCP bridge"
    __version__ = __version__

    def __init__(self, instance_id: InstanceID | None = None):
        super().__init__(instance_id)
        path = utils.get_config_path(self.middleware_id)
        config = {**DEFAULTS, **((YAML(typ="safe").load(path) if path.exists() else None) or {})}
        token = config["token"] or os.environ.get("EFB_MCP_TOKEN")
        if not token:
            log.error("MCP bridge: no token in %s and no EFB_MCP_TOKEN; not serving", path)
            return
        reader = Reader(config["timezone"], config["chats"])
        sender = Sender(
            config["send_allowed_chats"], config["send_rate_per_minute"], config["echo_channels"], config["echo_prefix"]
        )
        listen = str(config["listen"])
        if serve(http_app(build(reader, sender, Media(reader)), str(token)), listen):
            log.info("MCP bridge: starting on %s", listen if listen.startswith("unix:") else f"http://{listen}/mcp")
