# efb-mcp-middleware

EFB middleware that lets an AI agent read your bridged chats and, where you allow it, send messages, over the Model
Context Protocol (MCP). It runs an MCP server inside the EFB process, on `127.0.0.1` or a private unix socket, behind
one bearer token.

- Reads the messages that [EFB Telegram Master](https://github.com/Ovler-Young/efb-telegram-master) (ETM) has
  already logged, through ETM's own database connection. It keeps no copy and creates no tables.
- Eight tools: `list_chats`, `get_chat`, `get_messages`, `search_messages`, `locate` (by Telegram link, message id,
  slave message id or time), `get_updates`, `get_media` (photos, stickers and the first frame of animations, as
  images) and `send_message`.
- Sending is off until you list chats in `send_allowed_chats`, and is limited per chat and minute.
- Every message passes through the middleware unchanged.

The reasons behind each rule are in [docs/DESIGN.md](docs/DESIGN.md).

## Requirements

- Python 3.10 or newer, ehforwarderbot 2.1.1 or newer.
- ETM from the Ovler-Young fork, installed in the same environment. The plugin imports its message log models and
  its `bot_manager`, so it does not work with the ETM release on PyPI. It does not list ETM as a dependency, so
  installing the plugin never replaces the ETM you run.
- `ffmpeg` on the `PATH`, for the frame of an animation that Telegram stores as a video.

## Install

Install into the Python environment that runs EFB. The `mcp` package pulls in a newer `cryptography`, which would
upgrade `cffi` under an installed `cairocffi`; a constraint keeps the installed `cffi`. Look at the dry run first: it
should only add packages, with no line starting with `-`.

```bash
EFB_PYTHON=/path/to/efb-venv/bin/python
uv pip freeze --python "$EFB_PYTHON" | grep '^cffi==' > /tmp/efb-mcp-constraints.txt
PACKAGE="efb-mcp-middleware @ git+https://github.com/efbfork/efb-mcp-middleware@<commit>"
uv pip install --python "$EFB_PYTHON" -c /tmp/efb-mcp-constraints.txt --dry-run "$PACKAGE"
uv pip install --python "$EFB_PYTHON" -c /tmp/efb-mcp-constraints.txt "$PACKAGE"
```

## Configure

The settings live in `<EFB data dir>/profiles/<profile>/mcp.bridge/config.yaml` (usually
`~/.ehforwarderbot/profiles/default/mcp.bridge/config.yaml`). Create it with a new random token, without the token
appearing on screen or in your shell history:

```bash
cd ~/.ehforwarderbot/profiles/default && mkdir -p mcp.bridge && umask 077
python3 -c 'import secrets; print("token:", secrets.token_urlsafe(32))' > mcp.bridge/config.yaml
```

Every other setting is optional; these are the defaults:

```yaml
listen: 127.0.0.1:8766     # loopback only; or unix:/path/to/efb-mcp.sock (an absolute path, file mode 600)
timezone: Asia/Shanghai    # times are read and returned in this zone
chats: ["*"]               # chats the agent may read, as chat ids ("<channel id> <chat uid>"); "*" is all
send_allowed_chats: []     # chats the agent may send to; empty is none, ["*"] is all
send_rate_per_minute: 5    # per chat
echo_channels: []          # slave channels whose sent messages this plugin also posts to Telegram
echo_prefix: "🤖 "         # put before the text of such a copy
```

Instead of `token` in the file you can set `EFB_MCP_TOKEN` in EFB's environment. Without a token the plugin logs an
error and serves nothing.

The agent can read everything in `chats`, private chats included; narrow it to the chats you mean. A slave that
reports your own sent messages back (QQ through go-cqhttp does) already shows them in Telegram: leave its channel out
of `echo_channels`, or each message shows up twice.

## Enable

Add `mcp.bridge` to `middlewares` in the profile's `config.yaml` and restart EFB:

```yaml
middlewares:
  - mcp.bridge
```

At INFO level the EFB log then shows `MCP bridge: starting on http://127.0.0.1:8766/mcp` (or `starting on
unix:<path>`); at a higher level, check that the port is listening instead (`ss -ltn | grep 8766`, or `ls -l` on the
socket). If the port is taken, uvicorn logs `address already in use` and EFB keeps running without the server. A
socket file left by an earlier run is replaced at start; any other file at that path is left alone and logged as an
error.

## Connect an agent

`efb-mcp-stdio` is installed with the plugin. It speaks MCP on stdin and stdout and relays it to the running bridge,
taking the address and the token from the bridge's `config.yaml` on the EFB host. The agent starts it through plain
`ssh`, so your computer holds no token and needs no open port or forwarding. For Claude Code, put this `.mcp.json` in
the project you start it from (use the path of the `efb-mcp-stdio` in the environment that runs EFB):

```json
{
  "mcpServers": {
    "efb": {
      "command": "ssh",
      "args": ["efb-host", "/path/to/efb-venv/bin/efb-mcp-stdio"]
    }
  }
}
```

- `ssh` has to log in without a prompt (a key), as the account that runs EFB: the config file holds the token and
  the unix socket has file mode 600.
- Nothing but the protocol may reach stdout, so a login script that prints for non-interactive sessions breaks it.
- The relay reads the `default` profile (under `EFB_DATA_PATH` if that is set); `efb-mcp-stdio --profile <name>`
  reads another. It connects to the unix socket or to the TCP port, whichever `listen` names, so both work. It
  exits when stdin closes.
- Where sshd refuses TCP forwarding (`AllowTcpForwarding no`, which also blocks forwards to a unix socket), this is the
  route that works, with `listen: unix:/path/to/efb-mcp.sock`.

Any other MCP client that can start a stdio server command connects the same way. If you prefer a network
connection and sshd allows forwarding, the bridge also serves Streamable HTTP: run `ssh -N -L 8766:127.0.0.1:8766
efb-host` (or `-L 8766:/path/to/efb-mcp.sock` for a unix socket) and point the client at `http://127.0.0.1:8766/mcp`
with the header `Authorization: Bearer <token>`. Requests without the token get 401; requests whose `Host` is not
`127.0.0.1`, `localhost` or `[::1]` with a port get 421.

## Disable and undo

1. Remove `mcp.bridge` from `middlewares` and restart EFB. The server is gone; nothing else changed.
2. To remove the plugin as well: `uv pip uninstall --python "$EFB_PYTHON" efb-mcp-middleware`, and delete the
   `mcp.bridge` folder in the profile. The packages it pulled in (`mcp` and its dependencies) stay; they are unused.
3. On your computer, delete the `efb` entry from `.mcp.json`.

## Tests

```bash
uv pip install -e '.[tests]'   # in an environment that also has the ETM fork
pytest
```
