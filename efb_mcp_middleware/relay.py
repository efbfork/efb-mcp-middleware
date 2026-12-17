"""``efb-mcp-stdio``: MCP over stdin and stdout, relayed to the bridge running in EFB on this host.

An agent starts it with ``ssh <host> <venv>/bin/efb-mcp-stdio``; the token and the address come from the bridge's own
config, so the agent's machine holds no token and needs no port or forwarding.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

import anyio
import httpx2
from ehforwarderbot import coordinator
from mcp.client.streamable_http import streamable_http_client
from mcp.server.stdio import stdio_server

from . import load_config

# The bridge accepts only a loopback Host that carries a port; on a unix socket this just names the request.
SOCKET_URL = "http://127.0.0.1:8766/mcp"


async def pump(source, sink, scope: anyio.CancelScope) -> None:
    """Pass messages on until ``source`` ends, then close ``sink`` and stop the relay. Something that is not a message
    (a bad line, a transport error) is reported on stderr."""
    async with sink:
        async for message in source:
            if isinstance(message, Exception):
                print(f"efb-mcp-stdio: {message}", file=sys.stderr)
            else:
                await sink.send(message)
    scope.cancel()


async def relay(listen: str, token: str) -> None:
    if listen.startswith("unix:"):
        url, transport = SOCKET_URL, httpx2.AsyncHTTPTransport(uds=listen[len("unix:") :])
    else:
        url, transport = f"http://{listen}/mcp", None
    # The SDK sets these timeouts only on a client it makes itself; httpx2's own default would end any call over 5 s.
    http = httpx2.AsyncClient(
        transport=transport, headers={"Authorization": f"Bearer {token}"}, timeout=httpx2.Timeout(30.0, read=300.0)
    )
    asyncio.get_running_loop().set_exception_handler(quiet_shutdown_race)
    async with http, stdio_server() as (agent_read, agent_write):
        try:
            async with (
                streamable_http_client(url, http_client=http) as (bridge_read, bridge_write),
                anyio.create_task_group() as group,
            ):
                group.start_soon(pump, agent_read, bridge_write, group.cancel_scope)
                group.start_soon(pump, bridge_read, agent_write, group.cancel_scope)
        except Exception as error:
            unreachable = error.split(httpx2.TransportError)[0] if hasattr(error, "split") else None
            if unreachable is None:
                raise
            while hasattr(unreachable, "exceptions"):
                unreachable = unreachable.exceptions[0]
            print(f"efb-mcp-stdio: cannot reach the bridge at {listen}: {unreachable}", file=sys.stderr, flush=True)
            # Leaving stdio_server would wait for the agent's next line: stdin is read in a thread that cannot be
            # cancelled. Every message so far has been written and flushed.
            os._exit(1)


def quiet_shutdown_race(loop: asyncio.AbstractEventLoop, context: dict) -> None:
    """Drop the one error anyio can leave at shutdown: a socket wait cancelled in the same loop pass in which the
    socket turned readable, so asyncio's reader callback finds the future done. Pass everything else on."""
    if isinstance(context.get("exception"), asyncio.InvalidStateError) and context.get("message", "").startswith(
        "Exception in callback Future.set_result("
    ):
        return
    loop.default_exception_handler(context)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--profile", default="default", help="EFB profile whose mcp.bridge config to read")
    coordinator.profile = parser.parse_args().profile
    config, token = load_config()
    if not token:
        sys.exit("efb-mcp-stdio: no token in the mcp.bridge config and no EFB_MCP_TOKEN")
    anyio.run(relay, str(config["listen"]), str(token))
