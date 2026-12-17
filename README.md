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

Open an SSH tunnel from your computer to the EFB host, and give the agent the token in its environment only, read over
SSH, so that it is never written to your computer's disk. For Claude Code, put this `.mcp.json` in the project you
start it from (Claude Code fills in `${EFB_MCP_TOKEN}` when it connects):

```json
{
  "mcpServers": {
    "efb": {
      "type": "http",
      "url": "http://127.0.0.1:8766/mcp",
      "headers": {"Authorization": "Bearer ${EFB_MCP_TOKEN}"}
    }
  }
}
```

```bash
ssh -N -L 8766:/path/to/efb-mcp.sock efb-host &
EFB_MCP_TOKEN="$(ssh efb-host "sed -n 's/^token: *//p' ~/.ehforwarderbot/profiles/default/mcp.bridge/config.yaml")" claude
```

That tunnel needs `listen: unix:/path/to/efb-mcp.sock` in the config and an sshd that allows stream-local
forwarding (`AllowStreamLocalForwarding`, on by default). The socket has file mode 600, so ssh has to log in as the
account that runs EFB. The token and the `Host` check apply as on TCP. Where sshd allows TCP forwarding
(`AllowTcpForwarding`), the default `listen: 127.0.0.1:8766` works too, with `ssh -N -L 8766:127.0.0.1:8766 efb-host`.

Any MCP client that speaks Streamable HTTP and can send an `Authorization` header connects the same way. Requests
without the token get 401; requests whose `Host` is not `127.0.0.1`, `localhost` or `[::1]` get 421.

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
