# efb-mcp-middleware

EFB middleware that lets an AI agent read your bridged chats and, where you allow it, send messages, over the Model
Context Protocol (MCP). It runs an MCP server inside the EFB process, on `127.0.0.1` or a private unix socket, behind
bearer tokens that you make and revoke with the `/mcp` command in Telegram. A client that takes only a URL, such as a
claude.ai connector, signs in by OAuth, and you approve it with a code from the same command. The bridge listens only
locally; the optional [Cloudflare section](#public-https-cloudflare-access) puts it on a public HTTPS name.

- Reads the messages that [EFB Telegram Master](https://github.com/Ovler-Young/efb-telegram-master) (ETM) has
  already logged, through ETM's own database connection. It keeps no copy and creates no tables.
- Eight tools: `list_chats`, `get_chat`, `get_messages`, `search_messages`, `locate` (by Telegram link, message id,
  slave message id or time), `get_updates`, `get_media` (photos, stickers, pictures sent as files and the first frame of
  animations, as images, or the [links to many files](#many-files-at-once) in one call) and `send_message`.
- Any file of a message (document, video, audio, voice, picture) can be [downloaded](#download-files) over HTTP. A QQ
  picture comes from a [backup server](#original-qq-pictures) if that has it, usually as the original, even if the
  picture never reached Telegram.
- `list_chats` shows every chat in the log with the Telegram topic it is bridged to, and lists one topic group. With
  `topic_group`, `get_messages`, `search_messages` and `get_updates` read all chats of the group at once. The tools that
  read also take a chat as the `t.me/c` link of its topic, or as only the number in its id, such as that of a QQ group;
  `send_message` needs the whole id. A chat that does not exist is an error, not an empty answer. `source` keeps the
  chats of one channel, such as `milkice.qq`, or with a `-` before it leaves them out.
- `get_updates` is for following all chats, or those you name. It returns the messages that arrived after `since`, with
  parts that were added later to a merged message, and a `cursor` to give as `since` next time. A call returns about 100
  messages at most; while `has_more` is true, call again with the cursor. A message shows up a minute after it arrives.
  `since` can be at most 30 days ago; for older messages use `get_messages`.
- `search_messages` finds messages whose text contains all words of a query, in any order and also inside longer words;
  a phrase in quotes counts as one word. It does not search the title, address and description of a link card, though
  answers show them in its text; to find one, list the cards with `type` set to `link` and no query. With `from` or
  `type` it also lists what one person wrote in all chats, or only pictures, files, uploads to QQ group albums or group
  announcements, without a query. It covers the last 7 days unless you give times. A call covers at most 30 days: of a
  longer range it searches the last 30, and `note` says so. A search that takes more than 10 seconds is stopped, and
  `incomplete` says how far it got. `source` works as in `list_chats`.
- `from` takes the name of a member, or of the poster of a QQ Zone post, too. If it fits several people, the error lists
  them with their uids. `get_messages` with `from` looks back to the first message of the chat if it has to, for up to
  10 seconds. If a page is not full but there may be more messages, `incomplete` says how far the call got.
- Messages about QQ group albums have the [album, the upload and its pictures](#qq-group-albums) as fields, and an old
  id of a message that was sent again [leads to the new one](#messages-that-were-sent-again).
- `reply_to` is the id of the message that a reply answers. For replies in QQ this needs ETM and the QQ plugin of
  2026-12-25 or later; replies logged before that only quote the message in their text.
- Where [efb-qzone-middleware](https://github.com/efbfork/efb-qzone-middleware) mirrors QQ Zone posts to Telegram, they
  are read like messages, with the poster's name and, as `original_time`, the time each was published. The chats of the
  posters are `qzone.mirror <QQ number>`; `list_chats` with `source` set to `-qzone.mirror` leaves them out.
  Without `chat` and `source`, `search_messages` leaves posts out, because it is slow to look through thousands of them,
  and `note` says so. With `source` set to `qzone.mirror` it searches only posts.
  `get_media` gives their [pictures and videos](#pictures-of-qq-zone-posts).
  A card that shares such a post in another chat has `shared_post`, the id of the mirror's message, as soon as the post
  is in Telegram. Cards about albums and blogs never have it, nor do those few whose link does not say which post it is.
- With `short`, `get_messages`, `search_messages`, `locate` and `get_updates` give each message as a row instead of an
  object, in about half the size. 200 messages then normally fit into one answer: Claude Code puts an answer of more
  than 50,000 characters into a file and shows the agent only its start.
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

The agent can read everything in `chats`, private chats included; narrow it to the chats you mean.

A message from the agent shows up in Telegram only if you list the chat's channel in `echo_channels`, or if the slave
reports back the messages that EFB sent. WeChat does not, so list `blueset.wechat`. The QQ plugin does so only in older
versions with `handle_own_messages` on. To find out, let the agent send to a QQ chat while `milkice.qq` is not listed.
If nothing shows up in Telegram, list it. If the message shows up, leave it out, or messages can appear twice. Check
again after you update the QQ plugin.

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

## Tokens and sign-ins

The bridge accepts the tokens you make with `/mcp` and the clients you [signed in](#with-only-the-url-oauth). Send the
command to ETM's bot, in any chat. Only ETM's `admins` can use it, and it is not forwarded to a linked chat.

| Command | Does |
|---|---|
| `/mcp` | lists the tokens and the signed-in clients, each with its number and date |
| `/mcp new` | adds a token; the others stay valid |
| `/mcp rotate <n>` | gives token n a new value and revokes the old one; with only one token, `/mcp rotate` is enough |
| `/mcp login` | gives a code that signs in one client, valid for 5 minutes; a new code replaces the last one |
| `/mcp off <n>` | revokes token n, or ends sign-in n |

- The answer always goes to your private chat with the bot, so open that chat once before you use the command in a group.
- A token is shown once, in the answer to `new` or `rotate`. It opens every chat in `chats`, and the message stays in
  your Telegram history until you delete it. If you lose a token, rotate it.
- The bridge keeps a token or code out of the log while it sends it. If EFB runs with `--verbose`, do not reply to or
  forward the message that holds the token to the bot: Telegram then sends its text back, and it is logged.
- Changes apply from the next request on, without a restart. A call or event stream that is already running goes on
  until it ends.
- `mcp.bridge/tokens.json` (mode 600) holds only the SHA-256 and date of each token. If it cannot be read, EFB starts
  as usual, the bridge logs an error and accepts no token, and the next `/mcp new` replaces the file.
- `mcp.bridge/oauth.json` (mode 600) does the same for the signed-in clients, with the SHA-256 of their tokens.

## Connect an agent

Make a token for each agent or computer with `/mcp new`, so that you can revoke one without the others. An agent
connects over HTTP with its token, over HTTP with [only the URL](#with-only-the-url-oauth), or through `ssh` without
holding a token.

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

Requests without a valid token or sign-in get 401 (a [download link](#download-files) needs neither); requests whose
`Host` is not `127.0.0.1`, `localhost` or `[::1]` with a port (or `public_host`) get 421.

### With only the URL (OAuth)

Add the bridge's URL to the client and start its sign-in:

- **Claude Code**: `claude mcp add -s user --transport http efb https://<public host>/mcp`, then `claude mcp login efb`,
  or `/mcp` in a session.
- **Codex**: `codex mcp add efb --url https://<public host>/mcp` starts the sign-in; later it is `codex mcp login efb`.
- **claude.ai**: add a custom connector with the URL. It needs the [public name](#public-https-cloudflare-access).

Any other client that can sign in to an MCP server by itself works the same way, without a change to the configuration.

The browser opens a page of the bridge with the client's name and the address the sign-in goes to. The client chose
that name itself, so go on only if you have just started this sign-in yourself. Send `/mcp login` to the bot and type
the code on the page. Never type a code into a page that someone else sent you a link to: it would give them all your
chats.

- A client can have the sign-in sent to any `https` address, to an `http` address on the computer the browser runs on, or
  to an installed app by the app's own scheme (`cursor://…`). It only goes to an address the client has registered.
- An access token is valid for an hour and the client renews it by itself. A client that has not done so for 30 days has
  to sign in again. Sign-ins survive a restart of EFB.
- `/mcp off <n>` ends a sign-in at once. Signing out in Claude Code (`claude mcp logout efb`) ends it too.
  `codex mcp logout efb` only deletes Codex's own copy, so send `/mcp off <n>` as well.
- If a renewal token or code that was already used comes in again, someone may have copied it: the bridge ends that
  sign-in, and the client has to sign in again. A client that registered with a secret, as Gemini does, has to send the
  secret each time and keeps its renewal token instead.
- If a client says that its client ID is unknown, sign out in it and sign in again. The bridge forgets a client that has
  not been approved within an hour or before EFB restarts.
- Without `public_host`, use exactly the address in `listen` (`http://127.0.0.1:8766/mcp` for a unix socket), and the
  same port if you forward it with `ssh -L`. The sign-in is only valid for that address.
- If `public_host` or the port in `listen` is not valid, EFB logs an error and starts; clients
  cannot sign in this way until you correct it, and tokens still work.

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

For a message with a file, `get_media` also gives the file's type, its size in bytes, for a file sent in QQ its
`filename`, and a `url` on the bridge, `/media/<message id>?key=<key>`. A GET there returns the file. The key takes the
place of the header, so the link works for every client, whether it has a token or signed in with only the URL:

```bash
curl --fail-with-body -o file 'https://<public host>/media/<message id>?key=<key>'
```

| Client | What it can do with the link |
|---|---|
| Claude Code | downloads the file with `curl` in its shell |
| Codex | the same, once its shell may use the network: approve the command, or set `network_access = true` under `[sandbox_workspace_write]` in its `config.toml` |
| claude.ai | Claude sees pictures and can give you the link to open in your browser. To have it read another kind of file, upload the file to the chat, or allow your public host in the network access of Claude's sandbox, if your plan has that setting |

- A large file takes time, one of 200 MB a minute or more, so set no short time limit. This command goes on where it
  stopped if you run it again after a cut, if need be with a new link to the same file:

  ```bash
  curl -f -C - -o file 'https://<public host>/media/<message id>?key=<key>'
  ```

  Here `-f` matters: `--fail-with-body` writes the text of a refusal into the file, and the next run would go on after
  it. The bridge answers a request for one range of bytes with 206, or with 416 if the file ends before it. Several
  ranges in one request get the whole file.
- A picture that may be both in Telegram and on the [backup server](#original-qq-pictures) cannot be continued, because
  the rest could come from the other copy. curl then stops with error 33: delete the file and download it again.
- A link opens that one file and nothing else, for an hour and as often as you like. After that, call `get_media` again.
- Anyone who has the link can download the file during that hour, so do not post it or share a chat that contains it.
- A link ends early when its token is rotated or revoked, when its sign-in ends, or when EFB restarts. A download that is
  already running finishes. A client's renewal of its access token does not end its links.
- `/media/<message id>` without a key works with the same header as `/mcp`, for as long as the token is valid:

  ```bash
  printf 'header = "Authorization: Bearer %s"\n' "$(cat ~/.config/efb-mcp/token)" |
    curl -K - --fail-with-body -o file 'https://<public host>/media/<message id>'
  ```

- A client let in by [Access as the OAuth server](#access-as-the-oauth-server) gets the `url` without a key, because the
  bridge could not end such a link.
- The `url` starts with `https://<public_host>` if that is set, else with the address in `listen`. For a unix socket it is
  `http://127.0.0.1:8766`: use `curl --unix-socket /path/to/efb-mcp.sock` on the EFB host, or the forward shown above.
- The answer is 401 if the link has ended or was changed, 404 for a wrong id, a chat outside `chats` or a message without
  a file (also a picture that neither Telegram nor the backup server has), 410 if the file has expired or the bot that
  holds it is gone, and 503 if it can work later, as when the backup server does not answer. Except for 401, the text says
  which. With a local Bot API server, the first request for a large file may get 503 while that server is still fetching
  it.
- The type of the answer is always `application/octet-stream`; `mime` in `get_media` tells the real one, by the ending
  of the `filename` if the message log has none. The answer has the file name too, in `Content-Disposition`. Nothing is
  kept on the EFB host by the bridge. Without a local Bot API server, Telegram gives bots only files up to 20 MB.

#### Many files at once

With `urls_only`, or with a list of ids as `message`, `get_media` gives no pictures, only the descriptions with the
links:

```json
{"files": [{"id": "-1001234567890.88123#1", "type": "Photo", "mime": null, "md5": "<32 hex>", "size": 482113,
            "width": 1280, "height": 960, "url": "https://<public host>/media/-1001234567890.88123?part=1&key=<key>",
            "copy": "backup"}],
 "left": []}
```

- The id of a merged message, an album upload or a QQ Zone post, without `#<n>`, stands for all files in it.
- A file that cannot be given has an `error` in its place, and so has a wrong id. The others are not affected.
- A call gives at most 50 files, and after 30 seconds it starts no further ones. `left` has the ids of the others: call
  again with them.
- The bridge reads only the start of each picture, up to 64 KB. `width` and `height` are missing if that does not tell
  them, as for a large WebP, and for every video. `md5` is that of the picture in QQ and is missing if it is not known.

#### Original QQ pictures

Telegram compresses photos and converts GIFs and stickers, and of a QQ picture whose download failed it has only a grey
placeholder or a text. If a backup server has the picture, `get_media` shows that file and gives its `size`, and `url`
downloads it. For every picture, `copy` says what the `url` gives:

| `copy` | The file |
|---|---|
| `original` | has the MD5 of the picture in QQ |
| `re-encoded` | the backup server's copy of the same picture, encoded again |
| `backup` | one of these two, when [many files](#many-files-at-once) are described without being read whole: the original if its own MD5 is `md5` |
| `telegram` | Telegram's copy: usually compressed or converted, for a picture sent as a file mostly unchanged. WeChat pictures always come from there |
| `mirror` | a picture or video of a [QQ Zone post](#pictures-of-qq-zone-posts), as it was saved from QQ Zone |

- In the lists of messages, a picture whose download failed is a text with `media_status`: `backup` if the message log
  says that the backup server has a copy, else `failed`. Ask `get_media` for one with `failed` too: it looks for a copy.
- If there is none, `error` says so, and whether the middleware that uploads QQ pictures still tries to get the picture,
  with the time of its next try. If the picture came later in a message of its own, `sent_later_as` is the id of that
  message.
- The picture's MD5 comes from the message log or from the `image_sighting` table in the profile's
  `qqimg.fallback/queue.sqlite`, where that middleware notes each picture; its next try is in the `pending` table there.
  The bridge only reads these tables, for a few milliseconds, and never without an index, so that it does not hold up
  new messages.
- If the table cannot be read within half a second, or the backup server does not have the picture or does not answer
  within 10 seconds, you get Telegram's copy, if there is one. The `url` decides this again at each download, so a file
  can differ from what `get_media` said: compare its MD5 with `md5` if it has to be the original.
- If the table has several pictures for one message, nothing tells which one it is, and you get Telegram's copy. For a
  picture that Telegram does not have, `error` then says that no copy is known, as when the table has none.
- In a merged message each picture has its own id, `<message id>#<n>`, and its own `url`,
  `/media/<message id>?part=<n>&key=<key>`. A link for one part opens neither another part nor the whole message. With
  the header, `/media/<message id>?part=<n>` does the same. The id without `#<n>` gives the first picture that Telegram
  has and every one that never reached it. A photo to which text was added is `#1` and has the `url` of the message.
- The bridge fetches a picture only from `server_base_url` in the profile's `qqimg.fallback/config.yaml`, the settings of
  the middleware that uploads QQ pictures there, and only as `<server_base_url>/<2 hex>/<2 hex>/<32 hex>`. It follows no
  redirect and never tells the address. It reads the setting when EFB starts; without it, no picture is fetched from a
  backup server, and EFB's log says so at start.

#### Pictures of QQ Zone posts

The id of a post, a message in a chat `qzone.mirror <QQ number>`, gives all its pictures and videos: the picture of a
shared link first, then the post's own, then those of the post that it passes on. If there are several, each has its own
id with `#<n>`. For a post without any, `note` says that there is only text.

- The files come from the folder that the mirror sends saved files from: `saved_url`, `saved_user` and
  `saved_password_file` in the profile's `qzone.mirror/config.yaml`. The bridge reads these settings when EFB starts. It
  only reads files there, follows no redirect and never tells the address.
- A file that is not in the folder has an `error` that starts with `not saved`. Its message in Telegram may still show it,
  because the mirror can also send a file straight from QQ, but the message log does not say how to fetch it from there.
- If the server does not answer, answers with a fault, or does not have the folder because its disk is not mounted,
  `error` says to try again later.
- A picture that holds a video is given as the video, or as a still picture if only that was saved.
- QQ hands out only the first 9 pictures of a post, so of a post with more the others are missing.

### QQ group albums

In every list, the message about an upload to a group album, or about a comment on one, has these fields after the usual
ones:

```json
{"id": "-1001234567890.88123#1", "time": "2026-12-16T21:30:05+08:00", "original_time": "2026-12-16T09:12:40+08:00",
 "event": "upload", "album": "Summer", "batch_id": "1702345678", "declared_count": 2,
 "pictures": ["-1001234567890.88123#2", "-1001234567890.88123#3"]}
```

- `event` is `upload` or `comment`; an answer to a comment is a `comment` too.
- `batch_id` is the number of the upload that the link in the message names. It is unique only within one album. A comment
  has that of the upload it is about.
- `album`, the name, and `pictures` are only there for an upload. `pictures` has the ids of its pictures and videos: give
  the list to `get_media`.
- `declared_count` is the number of files that QQ states. The older kind of these messages has none. If it is higher than
  the number of `pictures`, some did not arrive.
- Any message, not only these, can have `original_time`: when it was sent, for one that was delivered late, or when it
  was published, for a QQ Zone post. `time` is when it arrived. ETM notes the original time only for the parts of a
  merged message, which most texts are, and not for a picture or file in a message of its own.

### Messages that were sent again

When ETM sends a part of a merged message again as a message of its own, the old id leads to the new message in `locate`
and `get_media`. `locate` returns the new message, and `get_media` all its pictures and files, with the old id as
`moved_from`.

For a message that was deleted and sent again in another way, the message log has no such pointer. List it in
`mcp.bridge/moved.json` in the profile, the old id first:

```json
{"-1001234567890.88101": "-1001234567890.88123"}
```

- The file is optional and read when EFB starts. If it cannot be read, the log says so and EFB starts without it.
- An entry counts even if the old message is still in the log, and for every `#<n>` of it.
- Only `locate` and `get_media` follow old ids; `/media/<message id>` and `before` and `after` do not.

## Public HTTPS (Cloudflare Access)

Off by default. A Cloudflare tunnel gives the bridge a public HTTPS name, with a Cloudflare Access application in front
of it. The paths that clients call are made public in Access, and the bridge's own check of tokens and sign-ins is then
the only protection there. The pages you open in the browser to approve a client stay behind the Access login. That is a
second lock: the approval is safe without it, because it needs the code from the bot.

1. In Cloudflare Zero Trust, add a self-hosted Access application for the public host (for example
   `efb-mcp.example.com`) with a policy that admits only you. Leave Managed OAuth off: Cloudflare would answer the
   clients' sign-in in place of the bridge.
2. Add a tunnel route for that host to the bridge (`service: unix:<path of the socket>`, or `http://127.0.0.1:8766`),
   and the DNS record for it. Create the Access application first, so the host is never reachable without it.
3. In the bridge's `config.yaml` set `public_host` and restart EFB. Without it the bridge answers 421 to the tunnel's
   `Host`; there is no need for `httpHostHeader` in the tunnel. Clients that signed in under another address have to
   sign in again.
4. Check on the EFB host that the bridge answers 401 to a request for `/mcp` without a token.
5. Edit the application and add these path patterns under Destinations > Public path overrides > Manage public paths:

   | Path | For |
   |---|---|
   | `/mcp` | all clients |
   | `/media/*` | [downloads](#download-files) |
   | `/.well-known/oauth-protected-resource/mcp` | sign-in with only the URL |
   | `/.well-known/oauth-authorization-server` | the same |
   | `/register` | the same |
   | `/token` | the same |
   | `/revoke` | the same |

   They cover exactly these paths and everything below `/media/`, with every HTTP method. All others stay behind the
   login, `/authorize` and `/approve` among them. Do not use a Bypass policy instead: it opens the whole host. From
   outside, a request to `/mcp` without a token now gets the bridge's plain `Unauthorized` and no longer Access's own
   answer.

To put a path back behind the login, remove its override. To undo everything, delete the tunnel route, the DNS record
and the Access application, and remove `public_host` and any `access_` settings.

### Access as the OAuth server

Cloudflare can do the sign-in instead of the bridge. Follow steps 1 to 3 above, but turn on Managed OAuth for the
application, leave `/mcp` behind the login, and also set `access_team` (for example `yourteam.cloudflareaccess.com`)
and `access_aud` (the application's AUD tag), optionally `access_emails`. Keep the redirect allow-list in Managed OAuth
to `https://claude.ai/api/mcp/auth_callback` and, for Claude Code, localhost. Do not enable it on an application that
covers other hosts: one token would then be valid for all of them. Each path is one or the other: on a public path
Access no longer signs requests, so this does not work there.

The bridge then checks the signed `Cf-Access-Jwt-Assertion` header that Access adds to each request it lets through:
RS256 signature against the team's keys (`https://<team>/cdn-cgi/access/certs`, cached for five minutes, fetched off
the event loop), `iss`, `aud` and `exp`. A request without a valid one still needs a token or sign-in of the bridge, so
the ssh relay keeps working unchanged. The bridge logs one INFO line per request it admits this way (the token's
`email` and the HTTP method; never the token), so you can see who is calling. EFB's default logging drops INFO, so the
bridge writes this one line to stderr itself (the journal under systemd); where INFO is already enabled (`--verbose`,
or a logging config) EFB's own log carries it instead.

## Disable and undo

1. Remove `mcp.bridge` from `middlewares` and restart EFB. The server is gone; nothing else changed.
2. To remove the plugin as well: `uv pip uninstall --python "$EFB_PYTHON" efb-mcp-middleware`, and delete the
   `mcp.bridge` folder in the profile. The packages it pulled in (`mcp` and its dependencies) stay; they are unused.
3. On your computer, delete the `efb` entry from `.mcp.json`, or, if you connected over HTTP, run
   `claude mcp remove -s user efb` (`codex mcp remove efb`) and delete `~/.config/efb-mcp`.

## Tests

```bash
uv pip install -e '.[tests]'   # in an environment that also has the ETM fork
pytest
```
