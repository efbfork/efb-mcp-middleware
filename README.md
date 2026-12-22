# efb-mcp-middleware

EFB middleware that lets an AI agent read your bridged chats and, where you allow it, send messages, over the Model
Context Protocol (MCP). It runs an MCP server inside the EFB process, on `127.0.0.1` or a private unix socket, behind
bearer tokens that you make and revoke with the `/mcp` command in Telegram. It listens only locally; the optional
[Cloudflare section](#public-https-cloudflare-access) puts it on a public HTTPS name, called with a token or behind a
login.

- Reads the messages that [EFB Telegram Master](https://github.com/Ovler-Young/efb-telegram-master) (ETM) has
  already logged, through ETM's own database connection. It keeps no copy and creates no tables.
- Eight tools: `list_chats`, `get_chat`, `get_messages`, `search_messages`, `locate` (by Telegram link, message id,
  slave message id or time), `get_updates`, `get_media` (photos, stickers, pictures sent as files and the first frame of
  animations, as images) and `send_message`.
- Any file of a message (document, video, audio, voice, original picture) can be [downloaded](#download-files) over HTTP.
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
`~/.ehforwarderbot/profiles/default/mcp.bridge/config.yaml`). The file and every setting in it are optional; these are
the defaults:

```yaml
listen: 127.0.0.1:8766     # loopback only; or unix:/path/to/efb-mcp.sock (an absolute path, file mode 600)
token: null                # only what efb-mcp-stdio presents, see "Through ssh"; not what the bridge accepts
timezone: Asia/Shanghai    # times are read and returned in this zone
chats: ["*"]               # chats the agent may read, as chat ids ("<channel id> <chat uid>"); "*" is all
send_allowed_chats: []     # chats the agent may send to; empty is none, ["*"] is all
send_rate_per_minute: 5    # per chat
echo_channels: []          # slave channels whose sent messages this plugin also posts to Telegram
echo_prefix: "🤖 "         # put before the text of such a copy
public_host: null          # a public name the bridge also accepts in Host, see "Public HTTPS"
access_team: null          # Cloudflare Access team domain and app AUD tag: both set turns that login on
access_aud: null
access_emails: []          # if not empty, only these Access users are let in
```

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

## Tokens

The bridge accepts the tokens you make with `/mcp` and no others; until you make one, every request with a token gets
401. Send the command to ETM's bot, in any chat. Only ETM's `admins` can use it, and it is not forwarded to a linked chat.

| Command | Does |
|---|---|
| `/mcp` | lists the number and creation date of each token |
| `/mcp new` | adds a token; the others stay valid |
| `/mcp rotate <n>` | gives token n a new value and revokes the old one; with only one token, `/mcp rotate` is enough |
| `/mcp off <n>` | revokes token n |

- The answer always goes to your private chat with the bot, so open that chat once before you use the command in a group.
- A token is shown once, in the answer to `new` or `rotate`. It opens every chat in `chats`, and the message stays in
  your Telegram history until you delete it. If you lose a token, rotate it.
- The bridge keeps a token out of the log while it sends it. If EFB runs with `--verbose`, do not reply to or forward the
  message that holds the token to the bot: Telegram then sends its text back, and it is logged.
- Changes apply from the next request on, without a restart. A call or event stream that is already running goes on
  until it ends.
- `mcp.bridge/tokens.json` (mode 600) holds only the SHA-256 and date of each token. If it cannot be read, EFB starts
  as usual, the bridge logs an error and accepts no token, and the next `/mcp new` replaces the file.

## Connect an agent

Make a token for each agent or computer with `/mcp new`, so that you can revoke one without the others. An agent
connects either over HTTP with its token, or through `ssh` without holding one.

### Over HTTP

The bridge serves Streamable HTTP at `/mcp`: at `http://127.0.0.1:8766/mcp` on the EFB host, or at
`https://<public host>/mcp` if you [made that path public](#public-https-cloudflare-access). From another computer, if
sshd allows forwarding, you can also run `ssh -N -L 8766:127.0.0.1:8766 efb-host` (or `-L 8766:/path/to/efb-mcp.sock`
for a unix socket) and use the first address. The client sends the header `Authorization: Bearer <token>`.

For Claude Code, keep the token in a file only you can read and let a command build the header from it. The first lines
ask for the token without showing it:

```bash
mkdir -p ~/.config/efb-mcp
read -rsp 'token: ' t && (umask 077; printf '%s\n' "$t" > ~/.config/efb-mcp/token); unset t
claude mcp add-json -s user efb "$(cat <<'EOF'
{"type": "http", "url": "https://<public host>/mcp",
 "headersHelper": "printf '{\"Authorization\":\"Bearer %s\"}' \"$(cat ~/.config/efb-mcp/token)\""}
EOF
)"
```

Claude Code runs that command on every connection, so after a rotation you only replace the file and reconnect.

Requests without a valid token get 401; requests whose `Host` is not `127.0.0.1`, `localhost` or `[::1]` with a port (or
`public_host`) get 421.

### Through ssh

`efb-mcp-stdio` is installed with the plugin. It speaks MCP on stdin and stdout and relays it to the running bridge,
taking the address and the token from the bridge's `config.yaml` on the EFB host. The agent starts it through plain
`ssh`, so your computer holds no token and needs no open port or forwarding.

Put a token made with `/mcp new` into that file as `token`. This asks for it without showing it; if the file already
has a `token` line, remove that line first:

```bash
cd ~/.ehforwarderbot/profiles/default/mcp.bridge && umask 077
python3 -c 'import getpass; print("\ntoken:", getpass.getpass("token: "))' >> config.yaml && chmod 600 config.yaml
```

The relay reads the file each time it starts, so EFB needs no restart. `EFB_MCP_TOKEN` in the relay's environment works
too. After you rotate this token, change it here as well.

For Claude Code, put this `.mcp.json` in the project you start it from (use the path of the `efb-mcp-stdio` in the
environment that runs EFB):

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

Any other MCP client that can start a stdio server command connects the same way.

### Download files

For a message with a file, `get_media` also gives the file's type, its size in bytes and a `url`,
`/media/<message id>` on the bridge. A GET there returns the original file, behind the same check as `/mcp`:

```bash
printf 'header = "Authorization: Bearer %s"\n' "$(cat ~/.config/efb-mcp/token)" |
  curl -K - --fail-with-body -o file 'https://<public host>/media/<message id>'
```

- The `url` starts with `https://<public_host>` if that is set, else with the address in `listen`. For a unix socket it is
  `http://127.0.0.1:8766`: use `curl --unix-socket /path/to/efb-mcp.sock` on the EFB host, or the forward shown above.
- The download needs the header, so a client that cannot send it, such as claude.ai, sees only the pictures.
- The answer is 404 for a wrong id, a chat outside `chats` or a message without a file, 410 if the file has expired or the
  bot that holds it is gone, and 503 if it can work later. The text says which. With a local Bot API server, the first
  request for a large file may get 503 while that server is still fetching it.
- The type is always `application/octet-stream`; `get_media` tells the real one. Nothing is kept on the EFB host by the
  bridge. Without a local Bot API server, Telegram gives bots only files up to 20 MB.

## Public HTTPS (Cloudflare Access)

Off by default. A Cloudflare tunnel gives the bridge a public HTTPS name, with a Cloudflare Access application in front
of it. There are two ways in:

- **OAuth**, for a client that only takes a URL (a claude.ai custom connector, `claude mcp add --transport http`). The
  path stays behind Access.
- **A token**, for a client that can send a header. The path is made public in Access, and the bridge's own token check
  is then the only protection there.

Each path is one or the other. On a public path Access no longer signs requests, so OAuth does not work there.

For OAuth, Cloudflare Access is the OAuth server and your identity provider does the login; the bridge adds no OAuth
server or consent page of its own. It only checks the signed `Cf-Access-Jwt-Assertion` header that Access adds to each
request it lets through: RS256 signature against the team's keys (`https://<team>/cdn-cgi/access/certs`, cached for five
minutes, fetched off the event loop), `iss`, `aud` and `exp`. A request without a valid one still has to carry a bearer
token, so the ssh relay keeps working unchanged. The bridge logs one INFO line per request it admits this way (the
token's `email` and the HTTP method; never the token), so you can see who is calling. EFB's default logging drops INFO,
so the bridge writes this one line to stderr itself (the journal under systemd); where INFO is already enabled
(`--verbose`, or a logging config) EFB's own log carries it instead.

1. In Cloudflare Zero Trust, add a self-hosted Access application for the public host (for example
   `efb-mcp.example.com`) with a policy that admits only you, and turn on Managed OAuth for it. Keep its redirect
   allow-list to `https://claude.ai/api/mcp/auth_callback` and, for Claude Code, localhost. Do not enable it on an
   application that covers other hosts: one token would then be valid for all of them. Note the application's AUD tag.
2. Add a tunnel route for that host to the bridge (`service: unix:<path of the socket>`, or `http://127.0.0.1:8766`),
   and the DNS record for it. Create the Access application first, so the host is never reachable without it.
3. In the bridge's `config.yaml` set `public_host`, `access_team` (for example `yourteam.cloudflareaccess.com`) and
   `access_aud`, optionally `access_emails`, and restart EFB. Without `public_host` the bridge answers 421 to the
   tunnel's `Host`; there is no need for `httpHostHeader` in the tunnel.
4. Give an OAuth client `https://<public host>/mcp`. For calls with a token, go on with the next step.
5. First check on the EFB host that the bridge answers 401 to a request without a token. Then edit the application and
   add the path patterns `/mcp` and, for [downloads](#download-files), `/media/*` under Destinations > Public path
   overrides > Manage public paths. They cover exactly `/mcp` and everything below `/media/`, with every HTTP method; all
   other paths stay behind the login. Do not use a Bypass policy instead: it opens the whole host. From outside, a
   request to either without a token now gets the bridge's plain `Unauthorized` and no longer Access's own answer.

If a client on a public `/mcp` offers a sign-in, its token is missing or wrong; the sign-in cannot work there.

To put a path back behind the login, remove its override. To undo everything, delete the tunnel route, the DNS record and
the Access application, and remove the four settings.

## Disable and undo

1. Remove `mcp.bridge` from `middlewares` and restart EFB. The server is gone; nothing else changed.
2. To remove the plugin as well: `uv pip uninstall --python "$EFB_PYTHON" efb-mcp-middleware`, and delete the
   `mcp.bridge` folder in the profile. The packages it pulled in (`mcp` and its dependencies) stay; they are unused.
3. On your computer, delete the `efb` entry from `.mcp.json`, or, if you connected over HTTP, run
   `claude mcp remove -s user efb` and delete `~/.config/efb-mcp`.

## Tests

```bash
uv pip install -e '.[tests]'   # in an environment that also has the ETM fork
pytest
```
