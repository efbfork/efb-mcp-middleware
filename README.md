# efb-mcp-middleware

EFB middleware that lets an AI agent read your bridged chats and, where you allow it, send messages, over the Model
Context Protocol (MCP). It runs an MCP server inside the EFB process, on `127.0.0.1` or a private unix socket, behind
one bearer token. It listens only locally; the optional [Cloudflare Access section](#public-https-with-oauth-cloudflare-access)
puts it on a public HTTPS name behind a login.

- Reads the messages that [EFB Telegram Master](https://github.com/Ovler-Young/efb-telegram-master) (ETM) has
  already logged, through ETM's own database connection. It keeps no copy and creates no tables.
- Eight tools: `list_chats`, `get_chat`, `get_messages`, `search_messages`, `locate` (by Telegram link, message id,
  slave message id or time), `get_updates`, `get_media` (photos, stickers and the first frame of animations, as
  images) and `send_message`.
- `list_chats` shows every chat in the log with the Telegram topic it is bridged to, and lists one topic group. With
  `topic_group`, `get_messages`, `search_messages` and `get_updates` read all chats of the group at once. A chat can
  also be given as the `t.me/c` link of its topic.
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
public_host: null          # a public name the bridge also accepts in Host, see "Public HTTPS" below
access_team: null          # Cloudflare Access team domain and app AUD tag: both set turns that login on
access_aud: null
access_emails: []          # if not empty, only these Access users are let in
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
`127.0.0.1`, `localhost` or `[::1]` with a port (or `public_host`) get 421.

## Public HTTPS with OAuth (Cloudflare Access)

Off by default. It lets a client that only takes a URL (a claude.ai custom connector, `claude mcp add --transport http`)
sign in with OAuth. Cloudflare Access is the OAuth server and your identity provider does the login; the bridge adds no
OAuth server, token store or consent page of its own. It only checks the signed `Cf-Access-Jwt-Assertion` header that
Access adds to each request it lets through: RS256 signature against the team's keys (`https://<team>/cdn-cgi/access/certs`,
cached for five minutes, fetched off the event loop), `iss`, `aud` and `exp`. A request without a valid one still has to
carry the static bearer token, so the ssh relay keeps working unchanged. The bridge logs one INFO line per request it
admits this way (the token's `email` and the HTTP method; never the token), so you can see who is calling. EFB's
default logging drops INFO, so the bridge writes this one line to stderr itself (the journal under systemd); where INFO
is already enabled (`--verbose`, or a logging config) EFB's own log carries it instead.

1. In Cloudflare Zero Trust, add a self-hosted Access application for the public host (for example
   `efb-mcp.example.com`) with a policy that admits only you, and turn on Managed OAuth for it. Keep its redirect
   allow-list to `https://claude.ai/api/mcp/auth_callback` and, for Claude Code, localhost. Do not enable it on an
   application that covers other hosts: one token would then be valid for all of them. Note the application's AUD tag.
2. Add a tunnel route for that host to the bridge (`service: unix:<path of the socket>`, or `http://127.0.0.1:8766`),
   and the DNS record for it. Create the Access application first, so the host is never reachable without it.
3. In the bridge's `config.yaml` set `public_host`, `access_team` (for example `yourteam.cloudflareaccess.com`) and
   `access_aud`, optionally `access_emails`, and restart EFB. Without `public_host` the bridge answers 421 to the
   tunnel's `Host`; there is no need for `httpHostHeader` in the tunnel.
4. Give the client `https://<public host>/mcp`.

The static bearer token does not work on the public URL: Access stops any request without its own token before it
reaches the bridge. To undo, delete the tunnel route, the DNS record and the Access application, and remove the four
settings.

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
