# efb-mcp-middleware 设计

让 AI Agent 通过 MCP 读取 EFB 桥接的聊天（包括自己发的和对方发的）、看图、按 ID 或时间定位，并代为发消息。
数据直接读 ETM 已有的表（生产环境在 PostgreSQL 上），不另建消息库。只依赖 ETM，不管对面接的是 QQ 还是微信：
slave 一侧只用 EFB 的通用接口。

## 1. 架构

```
EFB 进程
 ├─ ETM（master）── 写 msglog / slavechatinfo / topicassoc ──> PG
 ├─ slave（QQ / 微信 / 任意）
 └─ mcp.bridge middleware
      ├─ process_message / process_status：原样放行，什么都不做
      ├─ ETM 的 bot 上的 `/mcp` 命令：管理员新建、更换、撤销 token，批准和结束 OAuth 登录
      └─ MCP server 线程（asyncio，Streamable HTTP，127.0.0.1:<port>/mcp 或 unix socket，Bearer token（可以有多个）或 OAuth 登录；可选再收 Cloudflare Access 的 JWT）
           ├─ OAuth 登录：SDK 的授权服务器路由，加上自己的存储和批准页
           ├─ 读：ETM 的模型和连接（`efb_telegram_master.db` 的 `database`），只做查询
           ├─ 看图和下载文件（`/media/<消息 ID>`）：ETM 的 bot_manager.get_file；QQ 图片先从备份服务器下载，空间动态的从镜像存文件的目录下载
           └─ 发：coordinator.send_message → slave，再回显到 master
```

- 跟 `efb-chat-digest-middleware` 一样，用 ETM 自己的 peewee 模型和数据库连接，不单独连数据库，也不需要数据库密码。
- MCP server 跑在 EFB 进程里：发消息要用进程内的 `coordinator`，看图要用 ETM 的 bot。
- 只监听本机（127.0.0.1 或 unix socket）。远程接入可以用 `efb-mcp-stdio` 经 ssh 转发，不开端口；要用 URL 接入的客户端，可以经隧道（如 cloudflared）发布到公网，带 token 直接调用，或者只填 URL、用 OAuth 登录，见 §5。
- 不建表，也不改 ETM 的表。

## 2. 读哪些表

| 表 | 用途 |
|---|---|
| `slavechatinfo` | 聊天列表：`slave_channel_id`、`slave_chat_uid`、名称、备注名、类型（group/private）。生产库里这张表没有群成员行（`slave_chat_group_id` 非空的行数为 0），所以不从这里取成员 |
| `msglog` | 消息：`master_msg_id`（`<tg_chat_id>.<tg_msg_id>`）、`master_msg_id_alt`、`slave_origin_uid`、`slave_member_uid`、`slave_message_id`、`text`、`msg_type`、`media_type`、`file_id`、`sent_to`、`master_message_thread_id`、`time`、`pickle` |
| `topicassoc` | 聊天在哪个 Telegram 话题组（`topic_chat_id`）的哪个话题（`message_thread_id`）里。一个聊天只在一个话题里，所以一个话题就是一个聊天，一个话题组就是一批聊天 |
| `msglogmember` | 合并消息里每条子消息的 `master_msg_id`、`slave_origin_uid`、`slave_message_id`，用来按 slave 消息 ID 反查 |
| `qzone_post`、`qzone_author` | 空间镜像插件（efb-qzone-middleware）的表，没装就没有：每条动态的 `key`、发布时间 `time`（Unix 秒）和原始 JSON `raw`；每个人的昵称 `name` |

`locate` 的 `ref` 不查 `topicassoc`：Telegram 链接直接换算成 `master_msg_id`，再由 `msglog` 查到聊天。

- **没有名称的聊天**：有些聊天只在 `msglog` 或 `topicassoc` 里，`slavechatinfo` 没有（生产库 2,138 个聊天里有 853 个）。
  `list_chats` 照样列出，名称和类型为 null。`msglog` 里的聊天用递归查询沿索引逐个跳着找，不用 `DISTINCT`（那样要读完整张表）。
- **话题组标题**：数据库里没有，用 ETM 的 `get_chat_info` 问 Telegram，每组一次，记在内存里到重启为止（期间改名看不到）；问的时候不占数据库连接。
  拿不到就显示 ID。机器人已不在的组不再问，超时之类的下次再问。一次调用总共最多等 5 秒，没回来的先显示 ID。

以下规则沿用 digest 插件在生产库上已经核实过的结论：

- **时间**：`msglog.time` 是不带时区的 UTC。返回给 Agent 时转成 `Asia/Shanghai`（可配置），格式为 ISO 8601，带偏移。
- **方向**：`sent_to` 是 slave 的 channel id，表示从 Telegram 发出；`sent_to` 是 ETM，表示从对面收到。
- **“我”**：`slave_member_uid`（合并消息里是子消息的 `author_uid`）按空格拆开，第二段是 `__self__` 就是“我”。
  `slave_member_uid` 的格式是 `<channel> <uid> <chat_uid>`。这条规则同时覆盖从 Telegram 发的和在手机上自己发的，
  已在生产库上核对过（近 30 天：Telegram 发出的行都带 `__self__`；对面一侧的行里 WeChat 1,118 条、QQ 243 条是手机上自己发的）。
- **QQ 回显去重**：旧版 QQ 插件开了 `handle_own_messages` 时，会把 Telegram 发出的每条消息再报告一遍
  （文件和视频除外，它们的报告 ID 不同）；新版不再报告 EFB 自己发出的这些消息。报告过的消息，同一个
  `slave_origin_uid` 和 `slave_message_id` 下，除了 `sent_to` 是 slave 的那行，还有一行 `sent_to` 是 ETM、成员是 `__self__` 的。
  后一行在所有列表、搜索和 `get_updates` 里丢掉，否则 `from=me` 会返回两遍。WeChat 没有这种情况。
- **合并消息**：一条 Telegram 消息可能合并了 1 到 35 条源消息，明细在 `pickle['aggregate']`。只展开 `status=active`
  的子消息，按 UTF-16 偏移切出各自的文字。每条子消息单独返回，用 `master_msg_id#<序号>` 作 ID。
  - 一条合并消息里常有多个作者（近期样本里约 76%），而 `msglog.slave_member_uid` 只记第一条子消息的作者，所以作者、
    `from` 过滤和“我”都要按展开后的子消息判断，不能在 SQL 里只按 `slave_member_uid` 过滤（搜索怎样先筛一遍见 §3）；翻页时要一直读到凑够 `limit` 条匹配的子消息。
  - `msglog.time` 是第一条子消息的时间，只在插入时写一次；之后子消息还会继续追加（实测首尾间隔 p90 约 11 分钟，最长约 1.8 小时）。
    照片后来并进文字时，这一行保留照片存进数据库的时间，比前几条子消息的接收时间稍晚（实测几秒）。
    每条子消息自己的接收时间是 `received_time`（不带时区的 UTC）。
  - 一条合并消息可以有多张图：每张图在 Telegram 里的文件 ID 和类型在它那条子消息的 `snapshot` 里，`msglog` 这一行的 `file_id` 只是第一张的。
    子消息都没有文件 ID 时，这一行的文件是第一条子消息的（一张照片后来并进了文字）。
  - 子消息晚到时，`source_time` 是它原来的发送时间（slave 给出才有，也是不带时区的 UTC），返回为 `original_time`；`time` 照旧是到达时间，排序和筛选都按它。
    单独成一条的图片和文件，ETM 不记原来的时间，所以没有这个字段。
  - `status=redirected` 的子消息已经单独重发，`replacement_master_msg_id` 是新消息的 ID，旧 ID 靠它找到新消息，见 §3。
- **链接卡片**：`pickle['attributes']` 里的标题、URL 和简介拼进文字里。
- **作者名**：合并消息取子消息的 `author_name`。单独成行的消息（图片、贴纸等）在 msglog 里只有 `uid`，名字按这个顺序找：
  1. ETM 内存里这个聊天的成员，名字和 Telegram 里显示的一样。只看已经在内存里的聊天，不调用 `get_chat`，它可能去问 QQ。成员在 EFB 启动后发过言才会在里面。
  2. 这条消息之前最近的一条有此人发言的合并消息，没有就取之后最近的一条。前后各看这个聊天的 200 行（`NAME_REACH`）。
  3. 同一次回答里此人在合并消息中的名字。
  4. 都没有才显示 `uid`。

  前两步和这次回答里还有哪些消息无关，所以同一条消息在各个工具、各页里名字一样。只有走到第 3 步的，名字才可能随回答变化。
  `author_name` 就是 `uid` 的不算名字：ETM 不认识的成员会这样记。
  - 第 2 步每次回答只多一条查询，所有要找的消息一起查。实测 8 个聊天里约 8800 条单独成行的消息，前后各 200 行能找到约 97% 的名字，500 行是 98%；冷缓存下最慢的一次，200 行用了 0.3 秒，500 行用了 1.1 秒。
    最多的情况（200 张图片，分在约 40 个聊天里）冷缓存 0.4–2.5 秒，热缓存 0.04 秒。
  - 这条查询最多 5 秒（`NAME_TIME`），到时就直接走第 3 步。

  自己发的消息，名字统一显示成“我”。从 Telegram 发出的，ETM 记下了发送者的 Telegram 名字时（`pickle['telegram_sender_name']`），另放在 `from.telegram_sender_name` 里。
- **引用**（`reply_to`）：被回复消息的 ID，按记录的方式分三种：
  - 单独成行的消息，`pickle['target']` 已经是被回复消息的 `master_msg_id`，直接用。
  - 合并消息的子消息，`reply` 里是聊天和被回复消息的 slave 消息 ID。
  - QQ 的回复把原话写在文字开头，不设 `target`，被回复消息的 slave 消息 ID 另放在 `blueset.telegram.reply_to` 里：单独成行时 ETM 记在 `pickle['reply_to']`，
    合并消息里在子消息的 `snapshot` 里（解码慢，所以先看字节里有没有这个键）。需要 2026-12-25 或更新的 ETM 和 QQ 插件；更早的回复没有记，`reply_to` 是 `null`，只有文字里的原话。

  后两种要换成列表里的 ID：在 `msglog` 和 `msglogmember` 里按（聊天, slave 消息 ID）的索引查，每次回答只多一条查询，最多 5 秒（`NAME_TIME`）。
  - 只算列表里有的消息：不算 QQ 回显的那份，也不算已删除或已重发的子消息。找不到是正常的，给 `null`。
  - 一个 ID 可以有几条消息：QQ 私聊的 ID 过几天会重复，微信一条带几篇文章的消息分成几行。取回复之前最近的一条，之前没有就取之后最近的（重发过的）。
  - 实测 36 条真实的 QQ 回复（群聊 24 条，私聊 12 条）都找到了，能比对原话的 31 条全部相符。一页 200 条全是回复时，这条查询用 0.05–0.34 秒。
- **QQ 空间动态**：镜像把每个好友的动态发成一个聊天 `qzone.mirror <QQ 号>`。这些行在 `msglog` 里没有文字，`time` 是发到 Telegram 的时间，
  一次补发几千条旧动态时，这些时间都挤在一两天里。动态本身在镜像的 `qzone_post` 里，`key` 就是这一行的 `slave_message_id`。
  - 回答里有这种消息时，多一条按主键和 `key` 查的查询，填上文字、昵称和 `original_time`（发布时间）。`time` 不变，列表、翻页和搜索的时间范围照旧都按它算。
  - 文字从 JSON 里取：相册说明、日志标题、正文、分享卡片（和别处的链接卡片同一种写法），转发的原动态写成 `「作者：文字」`。QQ 表情写成 `[表情]`。
    QQ 不给出内容的原动态，照它给的那句话写，作者只有 QQ 号。只有图片的动态没有文字。
  - 只读在 Telegram 里有消息的动态，因为都从 `msglog` 的行出发。
  - **分享动态的卡片**多一个 `shared_post`：镜像发出的那条消息的 ID。卡片链接里的发布者、appid 和动态 ID 拼起来就是 `key`（`<发布者>_<appid>_<动态 ID>_`），
    和引用在同一条查询里按（聊天, slave 消息 ID）查，不多查一次，也用不到镜像的表。消息里没有这种链接就不查。
    - 链接是 `mobile.qzone.qq.com/l?…`、`h5.qzone.qq.com/ugc/share/?…`，或者 `mqqapi://qzoneschema/?schema=…`（参数在 base64 里）。有几个链接时取最后一个：卡片自己的链接在正文后面。
    - 只认说说（311）和应用分享（202）。相册的 `key` 末尾还有上传的编号，链接里没有；日志的卡片只找到一张，那篇日志镜像里没有，拼法核对不了。
    - 链接里没有动态 ID 的卡片、还没发到 Telegram 的动态，都没有这个字段。动态发出以后再读，就有了。
    - 实测 1,760 条带说说链接的真实消息，1,695 条拼得出 `key`，其余 65 条的链接里没有动态 ID。一页 200 张不同动态的卡片，这条查询约 0.05 秒。
  - 这是别的插件的表，所以每次先看表在不在；不在时这些消息和 ETM 记的一样，没有文字。
  - 图片和视频：`msglog` 没有记它们在 Telegram 里的 `file_id`，所以 `get_media` 和 `/media` 从镜像存文件的 WebDAV 目录取。
    文件名照镜像 README 里的约定：`<前 2 位>/<key 的 SHA-256>-<位置>.jpg` 或 `.mp4`，位置从 `raw` 里数出来，顺序也和镜像发的一样：
    分享卡片的图 `c0`，自己的视频 `v0`、图片 `p0`、`p1`……，转发的原动态的 `ov0`、`o0`……。带视频的图先找 `.mp4`，没有再找 `.jpg`。
    拿 631 条真实动态和镜像自己的 `render()` 比过，1017 个文件的名字和顺序全部相同。
  - 目录的地址和登录取镜像 `config.yaml` 里的 `saved_url`、`saved_user`、`saved_password_file`，只记那一处，启动时读；密码文件和镜像一样每次现读。
    那个账号可能有写权限，所以这里只发 GET，也不跟随重定向。
  - 文件 404 时再 GET 一次目录：目录也是 404，说明服务器的磁盘没挂上，回答稍后再试；目录在，才说这个文件没存。
  - 视频只给描述和链接，只读开头 64 KB：可能很大，不整个读进 EFB 的内存。
- **没发到 Telegram 的图**：`pickle['images']` 按源消息记下图片，`{(slave_origin_uid, slave 消息 ID): {"md5": …, "url": …}}`，
  `url` 是备份服务器上的地址，服务器上没有这张图时不写。ETM 不用它。
  它是事后批量补的，新下载失败的图没有这个记录，只有一段固定的文字（`[Image download failed…]`，可能带一行链接）。
  - 列表按这段文字认出下载失败的图，加上 `media_status`：记录里有 `url` 是 `backup`，否则是 `failed`。`type` 和 `media` 不变。
    列表不去问备份服务器，一页可能有很多张，太慢。整段文字都是它才算，引用里提到的不算。
  - `get_media` 和 `/media` 对没有记录的图照下一条的办法查 MD5，再问备份服务器。没有备份时写明原因：服务器上没有，或者查不到 MD5（没有或有几个）。
    同一个 `queue.sqlite` 的 `pending` 表里还有这条消息，就说明中间件还在重试，写出下次的时间；没有就是不再试了。
  - 中间件后来取到的图是另外一条消息，slave 消息 ID 是 `<原 ID>.fill`，按它反查，用 `sent_later_as` 指出来。
  地址是 `<基地址>/<2 位>/<2 位>/<原图的 MD5>`。基地址取往那里上传图片的 `qqimg.fallback` 中间件 `config.yaml` 里的
  `server_base_url`，只记这一处，启动时读；读不到就不从备份服务器取任何图，EFB 照常运行。
- **Telegram 里也有的 QQ 图片**：Telegram 会压缩照片、转换 GIF 和贴纸，下载失败的只有一张灰图，所以先找备份服务器上的那份。
  MD5 查同一个中间件的 `qqimg.fallback/queue.sqlite`：表 `image_sighting`，按 `chat_module_id`、`chat_uid`（合起来是 `slave_origin_uid`）和
  `msg_uid`（即 `slave_message_id`，合并消息里是那张图的子消息 ID）查 `md5`。
  - 这是别的插件的私有表，它在转发消息的路上写。所以只读打开、查完就关、最多等 0.5 秒；读会挡住写，所以指定用索引，没有索引就报错而不是扫全表。
  - 文件、表、记录缺失或被锁住，服务器没有这张图或 10 秒内不回答，都改用 Telegram 的那份，只记日志。
  - 一条消息查到几个不同的 MD5 时分不清是哪张，也用 Telegram 的。微信图片和不是图片的文件不查。

这是一个独立插件，不改 ETM，也不依赖 digest 插件。展开合并消息、拼链接卡片、查作者名这几段在本插件里自己实现，
可以参考 digest 插件的 `rows.py`。

## 3. MCP 工具

ID 约定：
- `chat` 就是 `slave_origin_uid` 存的原值 `<slave_channel_id> <slave_chat_uid>`，中间是一个空格（例如 `milkice.qq group_12345`），不做转换；
- `message` 写成 `master_msg_id`，合并消息里的子消息加 `#n`；
- `topic_group` 是话题组的 Telegram ID（例如 `-1001234567890`），由 `list_chats` 给出。

读取类工具的 `chat` 也可以写成话题的链接 `t.me/c/<id>/<topic>`，或者只写聊天 uid（`group_12345`）或其中的号码（`12345`），只有一个聊天符合时自动补全，
有几个就报错并列出来（同一个号码可以既是好友又是 QQ 空间）。没有这个聊天就报错，不返回空结果。有名字、话题、消息，或者在 ETM 内存里的都算有，所以还没有消息的聊天照样返回空结果。
`chats` 配置里没有 `*` 时，只在列出的聊天里找。`send_message` 只认完整的 ID，免得发错地方。

`from` 除了 `me`、`others` 和 uid，也可以写名字：先找名字完全相同的人，没有再找名字里含有它的，不分大小写。只符合一个人就用他的 uid，几个人就报错并列出 uid 和名字，没有人也报错。
- 找的范围是 ETM 内存里这些聊天的成员、`qzone_author` 里的昵称（给的聊天里有空间动态，或者没给聊天时；ETM 内存里没有这些人），加上合并消息里的作者：一个聊天看最近 30 天，几个聊天或全部聊天看最近 7 天。合并消息的文字里有作者名，所以先用文字筛，再读最近 500 条的 `pickle`（`SENDER_ROWS`）：
  发言多的人 30 天有近 2000 条，全读在冷缓存下要 4 秒。这条查询最多 5 秒，超时就报错，让 Agent 改用 uid。
  实测最忙的 12 个聊天里 41 个名字：40 个找到本人，1 个有几个人符合；中位 0.4 秒，最慢 3.3 秒（冷缓存）。
- 回答里给出的 uid 都可以原样传回来，不会当成名字去找：全是数字（QQ、QQ 空间）、8 位十六进制（微信）、`__self__` 这样的，
  QQ 的 `private_<号码>`、`friend_<号码>`、`member_<号码>` 和匿名成员的 `anonymous_…`。私聊里对方的 uid 就是聊天的 uid，
  所以跟要读的聊天（没给聊天就是任何一个）的 uid 相同的也算，例如微信的 `weixin`。

每条结果都带前两个 ID，Agent 拿到后可以直接传给下一个工具。

| 工具 | 参数 | 返回 |
|---|---|---|
| `list_chats` | `query?`、`type?`、`active_since?`、`limit=50`（最多 500，最大的话题组有 312 个聊天）、`topic_group?`、`source?`（只要这个 channel 的聊天，前面加 `-` 是只要别的：`-qzone.mirror` 不列空间动态） | 名称、类型、最后一条消息的时间、`active_since` 之后的条数、所在话题组（ID 和标题）和话题 ID |
| `get_chat` | `chat` | 聊天详情和成员。成员只来自 `msglog` 和合并消息子消息里出现过的作者（不调用 slave 的 `get_chat`），按时间和数量限定，即“最近见过”的成员 |
| `get_messages` | `chat` 和 `topic_group` 至少给一个、`before?`/`after?`（时间或消息 ID）、`from?`（`me`、`others`、成员 uid，即 `slave_member_uid` 的第二段，或者名字）、`limit=50`（最多 200）、`short=false` | 按时间排序的消息，带 `has_more` 和翻页游标，这一页没满而后面可能还有时带 `incomplete` |
| `search_messages` | `query?`、`chat?`、`from?`、`since?`、`until?`（时间或消息 ID）、`limit=30`（最多 200）、`topic_group?`、`type?`、`source?`（同 `list_chats`）、`short=false`；`query`、`chat`、`topic_group`、`from`、`type` 至少给一个 | 命中的消息，从新到旧；不给时间范围时只搜最近 7 天，超过 30 天的只搜最后 30 天。带实际搜的 `since` 和 `until`、`has_more` 和翻页游标，没搜完时还有 `incomplete` |
| `locate` | `ref`、`chat?`、`context=10`、`short=false` | 定位到的消息，加上前后各 `context` 条；重发过的消息给新的那条，带 `moved_from` |
| `get_updates` | `since`（游标或时间）、`chats?`、`topic_group?`、`short=false` | 各聊天从 `since` 起的新消息（含合并消息后来追加的子消息），以及新的游标。一次最多约 100 条，`has_more` 为真就用返回的游标再调一次 |
| `get_media` | `message`（一个 ID 或一组）、`max_side=1024`、`urls_only=false` | 图片或贴纸（包括当文件发的图片和 GIF）：MCP `ImageContent`，按 `max_side` 缩放，GIF 取第一帧；其他类型只给元数据，只有文字的写明只有文字，没有的 `#n` 报错。有文件的消息都带类型、大小和下载链接（1 小时内有效），QQ 发来的文件还带文件名。QQ 图片先从备份服务器取，没发到 Telegram 的也一样，没存就说明没存、值不值得以后再试。图片都用 `copy` 标明链接给的是哪一份：原图（`original`，MD5 相同）、重新编码过的副本（`re-encoded`）还是 Telegram 的（`telegram`，多半压缩或转换过），空间动态的是 `mirror`；合并消息里的图用 `#n` 逐张取，不带时返回 Telegram 里的第一张和所有没发到 Telegram 的。`urls_only` 或者给一组 ID 时不带图，只在 `files` 里列出每个文件的描述和链接（见下面“一次取很多文件”） |
| `send_message` | `chat`、`text?`、`image?`（base64 或本机路径）、`reply_to?` | 发送结果、新消息 ID |

同时给聊天和话题组时，聊天必须在这个组里。话题组按聊天现在所在的话题算，`chats` 配置之外的聊天不会出现在组里。

`before`、`after`、`since`、`until` 写成时间时，跟每条消息自己的时间比，合并消息里就是每条子消息的接收时间，不是 `msglog.time`。
所以一条合并消息可以一部分在边界这边、一部分在那边；查询时把边界外 2 小时内的行也读进来（和 `get_updates` 往回重读的一样长），再逐条筛。
写成消息 ID 时只是行顺序里的一个位置，跟时间无关。但它如果是别的聊天（或别的话题组）的消息，就按它的时间算。
这时，还有 `since` 被挪动、搜索没搜空间动态时，回答里多一个 `note` 说明。不存在的和不能读的 ID 仍然报错。

按话题组翻页和单个聊天一样，按（时间, `master_msg_id`）排序。索引只在单个聊天内有这个顺序，跨聊天时 PostgreSQL 要把范围内的行全读出来再排序：
最忙的组 30 天约 8.3 万行，只排 ID 也要 8.7 秒。所以从起点先读 1 小时，不够一页就接着读下一段，每段是前一段的两倍，最长 1 天，直到够一页或到 30 天为止；实测第一页 0.12 秒。

`get_messages` 不带 `from` 时一次最多读 30 天。带 `from` 时一直往前（给了 `after` 就往后）找，直到够一页，或者到了聊天的第一条（最后一条）消息，因为少发言的人 30 天里可能一条都没有：

- 和搜索一样先用 SQL 按人筛、分段读，限制也一样：最多 10 秒、2000 行，客户端放弃就停，跟读得多的搜索排同一个队。`from=others` 几乎每行都符合，很快就够一页，所以不用排队。
- 单个聊天每段最长 7 天（`SENDER_SLICE`），一个话题组最长 1 天。没有消息的日子也要一段一段读过去，每段几毫秒，所以 3 年半的小聊天用 1 天的段要 5.6 秒，用 7 天的段只要 0.5 秒。
  段也不能更长：时间到时，被打断的那一段就白读了，而最忙的聊天 7 天的 `pickle` 可能要读近 5 秒。
- `has_more` 为假就是到头了，没有更早（更晚）的了。聊天第一条消息的时间按索引查，每个聊天查一次，324 个聊天的话题组一共约 0.02 秒。
- 实测找一个从没出现过的人（最坏的情况）：4.4 万行、15 个月的群 1–4 秒查到头；最忙的几个聊天 10 秒能往前 24 天到几个月，最大的话题组约两年。

不管带不带 `from`，这一页没满而后面可能还有时（时间到了、读满 2000 行，或者读完了 30 天），`incomplete` 写明读到了哪个时间，空页也有。

**下载原文件**：`GET /media/<消息 ID>` 返回消息的原文件（备份服务器上有的 QQ 图片给那一份，合并消息里的某一张用 `?part=<n>`），和 `/mcp` 用同一个检查（token、登录或 Access，再加 Host），或者用 `get_media` 给出的带 `key` 的链接，不需要请求头。
不走 MCP 结果，是因为 base64 会让文件大三分之一，而且客户端对一次结果的大小有限制。

链接是 `/media/<消息 ID>?key=<编号>.<到期时间>.<签名>`，因为用 OAuth 登录的客户端不会把 token 交给 Agent，claude.ai 也加不了请求头。

- 合并消息里一张图的链接是 `/media/<消息 ID>?part=<n>&key=…`；一张照片后来并进了文字的，还是整条消息的链接。
- 签名是 HMAC-SHA256，覆盖路径（带 `?part=<n>` 时连同它）、编号、到期时间和这个编号当前的身份：token 是它的 SHA-256，登录是 `family`（续期不变）。
  密钥在启动时随机生成，只在内存里，所以重启后旧链接全部失效，也不用存任何东西。
- 每次都查编号现在的身份，所以更换或撤销 token、结束登录、登录过期后，链接马上失效；已经开始的下载会传完。
- 有效 1 小时，次数不限：只能用一次的话，遇到 503 重试、先发 HEAD 的客户端和链接预览都会把它用掉。拿到链接的人都能下载这一个文件，所以 `get_media` 的说明里写明链接是私密的。
- 只认 GET 和 HEAD，路径和查询串必须和签名时逐字相同，别的写法、别的消息、同一条合并消息的别的部分或整条和 `/mcp` 都是 401。Host 检查照旧。
- 编号随请求走：同一个 MCP 会话里换了 token，得到的是各自的链接。用 Access 的 JWT 进来的请求没有编号，桥也就没法让链接失效，所以只给不带 `key` 的地址。
- `key` 不进日志：`sse_starlette`、`peewee` 和 uvicorn 的请求日志里带 `key` 的行都丢掉（uvicorn 的这个日志本来是关的，但同一进程里别的服务可能打开它），工具的报错里抹掉。回答带 `Referrer-Policy: no-referrer`。

不管用哪种方式：

- 路径里只能是消息 ID，`#n` 和 `.jpg` 之类的后缀都是 404：Cloudflare 默认按后缀缓存，缓存下来的文件会绕过检查。关于文件的回答都带 `Cache-Control: private, no-store`。
- 类型一律是 `application/octet-stream`，免得浏览器直接打开别人发来的网页或脚本；真正的类型看 `get_media`。
- 文件名（`filename`）来自消息文字：ETM 不存文件名，QQ 插件把它写在 `Sent a file` 的下一行。别处来的文件没有这一行，就不写。名字是发送者起的，所以只取最后一个斜杠之后的部分。
  记录里没有类型或只有 `application/octet-stream` 时，`mime` 按文件名的后缀给。下载的回答在 `Content-Disposition` 里也带文件名：完整的一份按 RFC 5987 编码，另一份只有 ASCII，因为 curl 只认后者。
- 边读边发，每次 256 KB，不在磁盘上留副本。查到文件后就归还数据库连接和 `CONCURRENT_CALLS` 的名额，发送时都不占用。
- 断了可以接着下载：`Range` 要一段字节时回答 206，起点超出文件时是 416；一次要几段、写法不对或带 `If-Range` 的不算，照旧给整个文件（回答里没有 `ETag`，`If-Range` 无从比较）。
  磁盘上的文件（本地 Bot API 服务器给的）直接跳到起点；从 HTTP 来的（备份服务器、空间动态的目录、`api.telegram.org`）从头读、丢掉前面的：图片都不大，视频大一些，也只是多读一遍。
- 一张图在 Telegram 和备份服务器上都可能有时，不接受 `Range`，总给整个文件：两份内容不同，每次下载又重新决定给哪一份，接上的可能是另一份，而 curl 看不出来。
- 失败时说明原因：没有这条消息、聊天不可读或没有文件（包括两边都没有这张图）是 404，文件过期或持有它的 bot 已不在是 410，可以稍后再试的是 503（包括备份服务器连不上）。
  本地 Bot API 服务器要把整个文件取完才回答，大文件第一次可能超过 ETM 的 15 秒超时（生产环境上 87 MB 的文件遇到过，158 MB 的用了 12 秒），再试就好。
- 文件的 URL 和本地路径里有 bot token，不写进任何回答和本插件的日志。备份服务器和空间动态目录的地址、登录同样不写。
- 消息记录里的地址来自数据库，所以只取基地址下、形如上面那样的（文件名是 32 位十六进制），别的不取（404）；也不跟随重定向，免得回答把请求引到别处。
- 当文件发的图片按 ETM 记的种类（Image、Animation）或 MIME 类型认，因为不少行没有 MIME 类型。它们的内容不可信，所以 Pillow 只认几种常见格式（遇到 EPS 它会去运行 Ghostscript）。

**一次取很多文件**：`get_media` 带 `urls_only`，或者 `message` 给一组 ID，就只返回描述和链接，不返回图。合并消息、相册和空间动态不带 `#n` 时列出里面的所有文件。

- 每张图只读开头，最多 64 KB，够 Pillow 认出宽高就停：为了宽高把几十张图整个下载一遍太慢。实测 50 张 PNG 用 8.6 秒，读到 8 KB 就都认出来了。大的 WebP 和视频认不出，就不写宽高；ETM 的记录里没有宽高和大小。
- 桥只读开头，本地 Bot API 服务器却要把文件取完：要从 Telegram 取的文件，大小和是否过期得用 getFile 问，它把整个文件存到自己的磁盘上才回答（见上面 503 那条）。所以只要链接时它也会把这些文件都取下来，一次最多 50 个；大文件第一次可能超时，就在自己的位置上写 `error`，再试就好。
- 没有读完就算不出 MD5，所以备份服务器上的图写 `copy: backup`，不说是原图还是重新编码过的。`md5` 是 QQ 里原图的，下载后自己比。
- 一次最多 50 个，和 Telegram 一条消息最多能放的文件数一样；同时只向 Telegram 和备份服务器要 4 个；30 秒后不再开始新的。没给的 ID 放在 `left` 里，接着再要。
- 各个文件互不影响：取不到的、ID 写错的，在自己的位置上写 `error`。
- 几个线程查数据库时排队，一次调用只占一个连接，因为转发消息也用同一个连接池。

`locate` 的 `ref` 可以是以下几种：
- Telegram 链接：`t.me/c/<id>/<msg>` 或 `t.me/c/<id>/<topic>/<msg>`，换算成 `-100<id>.<msg>`（只有 `-100` 开头的超级群才有这种链接）；
- slave 消息 ID：在 `msglog.slave_message_id` 和 `msglogmember` 两处都查（合并消息的子消息只在后者里），不给 `chat` 时只查最近 30 天；
- `master_msg_id`，同时也匹配 `master_msg_id_alt`；
- 时间：`2026-12-16 21:30`、`昨天 21:30`、`21:30`（指今天）。按时间定位时取 `chat` 里离该时刻最近的一条，前后各看 1 天；
  不给 `chat` 时，取前后 10 分钟内（`NEAR`）每个聊天最近的一条。

匹配到多条消息时，返回候选列表 `candidates`，不替 Agent 选。什么都没找到时，这个列表是空的。

返回的消息长这样：

```json
{"id": "-1001234567890.88123", "chat": "milkice.qq group_12345", "time": "2026-12-16T21:30:05+08:00",
 "from": {"uid": "10001", "name": "张三", "me": false},
 "type": "image", "text": "看这个", "reply_to": "-1001234567890.88120", "media": true}
```

下载失败的图多一个 `media_status`，晚到的消息和 QQ 空间动态多一个 `original_time`（原来的发送时间或发布时间），分享空间动态的卡片多一个 `shared_post`，见 §2。

**群相册的消息**多几个字段，都从 QQ 插件写的卡片文字里取，不查库。文字必须从头就是卡片的格式，聊天里提到“群相册”、引用卡片、新建相册和频道帖子都没有这些字段。

| 字段 | 内容 |
|---|---|
| `event` | `upload`（上传）或 `comment`（评论和回复） |
| `album` | 相册名，只有上传有 |
| `batch_id` | 这次上传的编号，取自卡片的链接：网页链接里是（编码过的）`p`，旧格式的 `mqzone://` 链接里是 `batchid`。评论的链接里是被评论的那次上传。不同相册会有相同的编号，所以只在一个相册内唯一；写成字符串，免得被当成数字舍入 |
| `declared_count` | QQ 说的张数，图片和视频一起算。旧格式里没有，就不写 |
| `pictures` | 这次上传的图片和视频的 ID，可以直接传给 `get_media` |

- 图片都和卡片在同一条 Telegram 消息里，slave 消息 ID 是 `<卡片的 ID>_<n>`：有自己的子消息，或者只在 `pickle['images']` 里（编号接在子消息后面，和 `get_media` 的一致）。卡片自己带的图也算。
- 实测 7 天 264 次上传：208 次写了张数，207 次一张不少，1 次少了。旧格式里有 3 次，整次上传后来在另一条消息里重发过（见下），这里只列本条里的；为它们给每条都多查一次不值得。

**重发过的消息**：旧 ID 在 `locate` 和 `get_media` 里直接给新消息，用 `moved_from` 写明原来问的 ID。

- 先查配置目录里的 `mcp.bridge/moved.json`（`{"<旧 ID>": "<新 ID>"}`，启动时读），再看 `redirected` 的子消息。需要这个文件，是因为消息删掉重发后，`msglog` 里没有旧的那行，或者旧的那行没有指向；
  旧消息还在时也按文件来，因为写进去就是要换成新的。
- 问的是整条合并消息时，`locate` 看第一条子消息；`get_media` 只在剩下的部分都没有文件时才转过去，否则照旧给剩下的图。
- `get_media` 给新消息的全部文件，不是只给第一张：问旧 ID 的人要的是那次上传的所有图。
- 只转一次，新消息不可读或不存在时当作没有指向。`/media` 和 `before`、`after` 不转：链接都是按新 ID 给的，翻页的游标指的是行的位置。

带 `short` 时每条消息是一行，数据一样，只是省掉重复的字段名和空字段：

```json
{"has_more": false, "cursor": null, "chat": "milkice.qq group_12345", "columns": ["time", "id", "name", "uid", "type", "text"],
 "messages": [["2026-12-16T21:30:05+08:00", "-1001234567890.88123", "张三", "10001", "image", "看这个",
               {"reply_to": "-1001234567890.88120", "media": true}]]}
```

- 各列的名字在 `columns` 里。其他有值的字段放在行尾的对象里，都没有就没有这个对象，所以以后新加的字段也会出现在那里。
- 消息都来自一个聊天时，`chat` 只在外面写一次；来自几个聊天时，它是一列。
- 不带 `short` 的回答字段不变，按它写的脚本照样能用。
- 所有工具的回答都不带缩进。SDK 会给字典加缩进，占一条消息约三成，所以由桥自己转成 JSON 文本。

原因是客户端的上限：Claude Code 把超过 50,000 个字符的回答存成文件，Agent 只看到开头。最忙的四个聊天和最忙的话题组各取三页、每页 200 条，实测字符数：
带缩进 6.8–8.5 万，不带缩进 4.6–6.3 万，`short` 2.2–3.9 万。所以 `limit` 的说明里写着超过 100 条就用 `short`。

搜索用 `text ILIKE`，并且一定带时间范围。中文用 PG 自带的全文检索效果不好。
生产库上实测（`msglog` 约 1630 万行、近 30 天约 44.6 万行，`shared_buffers` 256 MB，转发也在用）：

| 查询 | 耗时 |
|---|---:|
| 全部聊天、30 天 | 1–2 秒，要读约 700 MB；验收时实测热缓存约 1.7 秒，冷缓存 5.8–8.7 秒 |
| 全部聊天、7 天、无命中 | 0.24 秒 |
| 单个聊天、30 天 | 0.06 秒 |

所以默认只搜最近 7 天；显式给时间范围时最多 30 天，更长的把 `since` 挪到 `until` 之前 30 天，并在 `note` 里写明挪到哪里、怎样接着往前搜。按聊天搜也是同样的上限。
这条 30 天、全部聊天的查询就是验收时的计时依据。不改 ETM，也不给 ETM 的表加索引。
合并消息的 `msglog.text` 里包含已删除的子消息，命中后要在 active 子消息切出的文字上再确认一次。

`query` 按空白拆成词（全角空格也算），一条消息的文字里每个词都要有，不分大小写和先后。引号 `"…"` 里的算一个词，连同里面的空格。
链接卡片的标题、URL 和简介不在 `msglog.text` 里，回答时才从 `pickle` 拼进文字（见 §2），所以搜不到；要找卡片，就不带 `query`，用 `type=link` 列出来。

搜索不给 `chat` 也不给 `source` 时不搜空间动态，等于 `source=-qzone.mirror`，并在 `note` 里写明，要搜就把 `source` 设成 `qzone.mirror`：

- 每条动态都要在它的整个 JSON 里找词，实测 2102 条用 0.46 秒。镜像一次补发几万条时，光这一步就可能用完一次搜索的 10 秒；常见的词，第一页也大半是动态。
- 只给 `from` 或 `type`、没有 `query` 时也一样，免得同一个搜索加不加词范围不同。按名字找人仍然看动态作者的昵称：他们的 uid 就是 QQ 号，在群里也是这个。
- 没装镜像，或者 `chats` 配置里没有动态的聊天时，没有这一步，也没有 `note`。
- `source` 筛的是聊天 ID 的第一个词，写成 SQL 条件，不列出聊天，所以查询还是按时间走索引，分段、排队、翻页都不变。
  `until` 可以是别的来源的消息 ID，它只是一个位置：这条消息自己的子消息也要符合 `source`。

空间动态的文字只在 `qzone_post.raw` 里，所以有 `query`、又要搜动态时，SQL 对动态那几行改在 `raw` 里找这些词：

- `raw` 平均约 3.4 万字符，文字只占一小部分，所以命中后要取出文字再确认一次。JSON 会转义引号、反斜杠和换行，取文字时又会加上 `「」：` 之类，词在这些地方断开来找。
  文字里的 `[表情]` 在 JSON 里是 `[em]e100[/em]`，所以断开后只剩“表情”或其中一个字的那一段不在 `raw` 里找，留到确认时核对。这样不会漏掉。
- 整张表（3.2 万条）在磁盘上 236 MB，解压后约 1.1 GB，所以只查范围内那几行的动态：写成一个按 `key` 取值的子查询，不用 `EXISTS`，因为 PostgreSQL 可能把它改成先读整张表。
- 确认时每 200 条一批取 `raw`，够一页就停。时间到了没确认完的，从确认到的地方接着搜。
- 实测 7 天、连同约 1.5 万条动态搜全部聊天：没有命中的词从 0.8 秒变成 3 秒。只搜某一个人的动态 0.01–0.15 秒。
- 每条动态的 JSON 里都有的词（`http`、`title`、`summary` 之类），一次调用确认到 2000 行就停，和别的搜索一样带 `incomplete` 和 `cursor`，要翻几页才能搜完。

`from` 和 `type` 也要按展开后的子消息判断，但不能为此读出范围内的每一行，所以 SQL 先筛一遍，宁可多留，不能漏掉：

- 合并消息的 `slave_member_uid` 和 `msg_type` 只记第一个作者和第一个媒体，其余的在 `pickle` 里。作者的 uid 和媒体类型的名字在 `pickle` 里都是明文，
  所以列不符合时在 `pickle` 里找这几个字节（PostgreSQL 用 `position`，SQLite 用 `instr`）。`msg_type` 不是媒体的行不用找。
- `from=others` 和 `type=text` 几乎每行都符合，不在 SQL 里筛。
- `type` 的取值是结果里常见的那些 `type`（没有位置和状态），另外有两种 QQ 卡片，按文字的开头认：`album_upload` 是上传到群相册的通知（包括标题还是“频道帖子”的旧格式，
  不包括评论、回复和新建相册），`announcement` 是群公告。`type=image` 也返回下载失败的图，它们在 ETM 里是文字。

实测（全部聊天、3 天）：按人搜要两次调用，10 秒和 4 秒；没读过的更早 3 天一次 5.3 秒；群相册上传不用读 `pickle`，0.4 秒。

单个聊天内索引就是顺序，查询凑够 `LIMIT` 就停。跨聊天（不给 `chat`）时，不管命中几条，时间范围内的行都要读出来，所以：

- 从新到旧分段读：1 小时、2 小时、4 小时，直到每段 1 天。各段不重叠，每段只查一次，所以一次调用里没有一行读两遍，常见的词在头几段就凑够一页。
  一段不超过 1 天，因为范围有几周长时，PostgreSQL 可能不走索引，改读整张表。
  单个聊天里按 `from` 或 `type` 搜也这样分段：几周的 `pickle` 可能 10 秒读不完，分段后已经读过的部分不会白读。
- 整个桥同时只跑一个跨聊天的搜索。等待不占 `CONCURRENT_CALLS` 的名额，但算在这次调用的时间里。指定了聊天的搜索不用等，
  但只给 `from` 或 `type`、没有 `query` 的也要排队：它要读很多 `pickle`。`get_messages` 带 `from` 时也一样。实测三个这样的搜索（最忙的三个聊天、29 天）同时跑，系统负载 12 秒内从 3.5 升到 6.2。

转发用的是同一个数据库，所以每次搜索都有时间限制，也能中途停下：

- 一次调用最多 10 秒（`SEARCH_TIME`）。每条查询前把 `statement_timeout` 设成剩下的时间，只在这个事务里有效，连接还给和转发共用的连接池时已经恢复原值。
  SQLite 限制不了一条查询的时间，只在两条查询之间看。
  找作者名的那条查询在这之后，另有自己的 5 秒（见 §2 的“作者名”），否则时间用完的搜索只能给出 `uid`。
- 等 `CONCURRENT_CALLS` 的名额也算在这 10 秒里。到时还没等到就报错，说明什么都没搜。名额至少等 1 秒，所以轮到时已经没有时间的跨聊天搜索最多约 11 秒才结束。
- 时间到了就返回已经找到的，`has_more` 为真，`incomplete` 说明搜到了哪个时间、怎样接着搜或缩小范围。扫到 2000 行上限而这一页没满时也一样。
- 客户端放弃时，从另一个线程取消正在跑的查询。客户端发来取消通知时 SDK 会取消调用，连接断开时却只对 2026-07-28 起的协议这样做，所以搜索期间每 0.5 秒看一次连接还在不在。
  取消和“查询已结束”用同一把锁，所以晚到的取消不会打断这个连接上的下一条查询。

搜索结果有 `has_more` 时，用同样的参数再调一次，`since` 填上次返回的 `since`（不填的话默认的 7 天会跟着往前移），`until` 填返回的 `cursor`。
`cursor` 是一个消息 ID：本页满了就是本页最后一条，扫到 2000 行上限时是最后扫过的那一行。时间到了时，被打断的那一段不算，跨聊天搜索的 `cursor` 通常是上一段的起点，一个精确到微秒的时间。和 `get_messages` 一样按（时间, `master_msg_id`）接着往下读，游标落在合并消息中间（`<id>#n`）时先读这条合并消息里编号小于 n 的子消息，所以同一秒的消息和合并消息的子消息都不会重复或漏掉。拿结果里的时间作 `until` 做不到这一点：它只精确到秒，合并消息被截断时剩下的子消息也会丢。

第一次调用给的是时间时，后面几页也要按它筛，所以两个工具的 `cursor` 都把它带上：`<位置>@before:<时间>` 或 `<位置>@after:<时间>`，位置是上面说的消息 ID 或行的时间。
没给时间时，消息 ID 不变，行的时间后面只加一个 `@`，免得被当成边界。游标反方向用时（例如把 `before` 翻页得到的游标传给 `after`）只看位置，和消息 ID 一样。

`get_updates` 的游标是子消息级的时间：每次调用按 `time > 游标 − ETM 合并消息的空闲窗口（有上限）` 重读行，
只返回接收时间晚于游标的消息和子消息，再返回新的游标。这样合并消息后来追加的子消息不会漏掉。
实际取值是往回重读 2 小时（实测合并消息最长约 1.8 小时），并且只返回至少 60 秒前收到的消息（ETM 在 Telegram 确认后才写入一行，
行上的时间却是第一条源消息的到达时间，所以较早的行可能晚于较新的行出现）。
一次调用最多返回约 100 条消息：按接收时间排序，截在第 100 条的接收时间，同一时间的消息一并返回，游标就是这个时间，`has_more` 为真。
下一次调用从这个时间之后继续，所以积压的消息每条恰好返回一次。`since` 早于 30 天前就报错，让 Agent 改用 `get_messages`。结果里 `cursor` 和 `has_more` 排在 `messages` 前面，输出被客户端截断时游标也不会丢。
没有偏移的时间按配置的时区（默认 `Asia/Shanghai`）解读，服务器说明里写明了这个时区，因为客户端所在的时区可能不同。

## 4. 发消息

1. `coordinator.send_message(Message(chat=<slave chat>, author=chat.self, deliver_to=<slave channel>, ...))`
   这一步只用 EFB 的通用接口，QQ 和微信走同一条路。
2. 发送成功后，把同一条消息再投递给 master（`deliver_to=coordinator.master`，`author=chat.self`，`uid` 填 slave 返回的 ID）。
   ETM 会把它发到对应的 Topic 并写入 `msglog`，于是 Telegram 里能看到 Agent 替你发了什么，`locate` 和 `get_messages`
   也能查到。文字前加可配置的前缀（默认 `🤖 `）。
   - ETM 的 `your_message_on_slave` 如果设成 `mute`，回显会被丢掉。
   - 有的 slave 会自己回显 EFB 发出的消息，再由本插件回显就可能出现两条。所以不用一个全局开关，而是用
     `echo_channels`：只有列在里面的 slave channel，本插件才自己回显；默认为空。微信不会自己回显，要写 `blueset.wechat`。
     QQ 插件只有旧版开了 `handle_own_messages` 时会，那时不写 `milkice.qq`；其他情况（包括新版）都要写，否则 Telegram 里看不到发出的消息。

限制：
- `send_allowed_chats` 默认为空，也就是哪里都不能发；`["*"]` 表示全部允许。
- 每个聊天每分钟最多 5 条，超了直接报错。
- 不提供撤回、编辑和群管理。

## 5. 配置

`<profile>/mcp.bridge/config.yaml`：

```yaml
listen: 127.0.0.1:8766     # 8765 已被 digest 插件的网页占用；也可以写 unix:/绝对路径.sock
token: null                # 只是 efb-mcp-stdio 出示的 token（或用环境变量 EFB_MCP_TOKEN），桥不看它
timezone: Asia/Shanghai
chats: ["*"]               # 允许读哪些聊天（slave_origin_uid）
send_allowed_chats: []
send_rate_per_minute: 5
echo_channels: []         # 本插件自己回显的 slave channel id 列表，如 ["blueset.wechat"]
echo_prefix: "🤖 "
public_host: null          # 隧道转发来的公网域名，Host 检查也放行它
access_team: null          # Cloudflare Access 的 team 域名和应用的 AUD；两个都写才开启
access_aud: null
access_emails: []          # 非空时，只放行这些 Access 用户
```

**token**：固定 token 存在 `<profile>/mcp.bridge/tokens.json`，用 Telegram 命令 `/mcp` 管理；一个都没有也照常启动，带 token 的请求都是 401。
`/mcp` 列出编号和日期，`/mcp new` 新增一个（别的不受影响），`/mcp rotate [n]` 换掉第 n 个的值（只有一个时可以不写 n），`/mcp off <n>` 撤销。

- 命令是加在 ETM 的 bot 上的处理器，组号 -3。ETM 用 -2、-1、0，所以它先拿到，处理完一律以 `ApplicationHandlerStop` 结束，出错也一样，
  否则 ETM 会把这条消息发进绑定的聊天。只响应 `admins`；别人发的照旧由 ETM 忽略。加不上时（ETM 内部变了）记错误日志，桥照常运行。
- 一个 token 能读所有聊天，所以只发到管理员和 bot 的私聊；在群里用时，群里只说一句“答复在私聊里”。
- 文件权限 600，每个编号只存 SHA-256 和日期（256 位随机数，不加盐的哈希就够），所以 token 只在生成时显示一次，丢了就换。
  文件读不出来时当作没有 token 并记错误日志，不影响 EFB 启动。
- 先发消息再存盘：发送失败就什么都没变，旧 token 仍然有效。存盘后下一个请求就按新的算，不用重启；已经在进行的调用和事件流会继续到结束。
- PTB 在 DEBUG 级别记下每次 API 调用的参数和返回值，解析不了的返回内容还会按 ERROR 记，所以发送期间把含有这个 token 的日志行滤掉。

**OAuth 登录**：给只能填 URL 的客户端用（claude.ai 连接器，Claude Code 和 Codex 也可以）。协议部分全用 MCP SDK 的授权服务器路由（元数据、
动态注册、PKCE、换 token、撤销），桥只写 SDK 留出来的：登录存在哪、谁来批准、各种上限。替换了 SDK 的三个路由，处理仍由 SDK 做：元数据写明客户端可以没有 secret、
授权回应带 `iss`；`/token` 和 `/revoke` 先把请求整理成 SDK 认的样子（Basic 头里的客户端 id 和 secret 放进表单，secret 换成哈希，去掉 scope）。

- 批准：客户端打开浏览器，页面显示它自报的名字和登录结果发往的主机与完整地址；管理员给 bot 发 `/mcp login`，把得到的一次性代码填进页面。
  代码 5 分钟内有效，只能用一次，新代码顶掉旧代码；同一页面输错 5 次就作废。只有管理员拿得到代码，所以前面没有 Access 也安全。
  挡不住的是管理员自己把代码填进别人发来的链接，所以 bot 的消息和页面都提醒只批准自己刚添加的客户端。
- 回调地址没有名单：任何 https 地址、本机的 http 地址、应用自己的 scheme（RFC 8252）都可以注册，登录时必须与注册的一致。
  拒绝会运行脚本或打开本地内容的 scheme、别处的明文 http，以及带用户名的地址（会被看成主机名）。旧配置里的 `oauth_redirect_uris` 不再读取。
- PKCE 必须有。客户端注册时要 secret 就给一个，之后每次都核对，只存哈希。scope 只有 `efb` 一个，客户端要什么都给它。
  `resource` 必须是本桥的地址，否则客户端会把 token 发给别的服务器。
- access token 有效 1 小时；refresh token 30 天不用就过期，每次使用都换新；有 secret 的客户端不换，只延长（Google 要求如此，OAuth 2.1 只要求没有 secret 的客户端更换）。用过的授权码或 refresh token 再次出现，说明可能被人抄走了，这个登录随即结束。
  为此同一登录的授权码和所有 refresh token 有相同的前半段，存它的哈希就能认出旧的，不必保存旧 token。没有宽限期：五个 Claude Code 进程同时续期，实测仍保持登录。
- 登录和 token 共用一套编号，`/mcp` 一起列出，`/mcp off <n>` 立即结束。更换 token 不影响登录。结束后桥也忘掉这个客户端，它要重新注册。
- 登录存在 `mcp.bridge/oauth.json`，权限 600，token 只存 SHA-256，重启后仍有效；读不出来时当作没有登录并记错误日志。
- `public_host` 或 `listen` 的端口写错时，EFB 照常启动并记错误日志，OAuth 登录用不了，token 照用。
- 谁都能注册，所以没批准的客户端只放在内存里，最多 1000 个，保留 1 小时，满了先挤掉没有打开批准页的；请求体最大 16 KiB，
  陌生人发来的值要么有长度上限，要么不保存，写进日志的也截短。已批准的客户端不受影响。
- 不带 token 就能访问的只有这些路径，而且必须逐字相同（别的写法仍是 401）：`/.well-known/oauth-protected-resource/mcp`、`/.well-known/oauth-authorization-server`、
  `/register`、`/authorize`、`/approve`、`/token`、`/revoke`。另外只有 `/media/` 的下载链接，凭 `key` 打开一个文件（§3）。Host 和 Origin 检查对它们同样有效。其他路径的 401 里写明元数据地址，客户端由此找到登录入口。

`listen` 写成 `unix:<路径>` 时，监听一个 unix socket，文件权限 600，只有运行 EFB 的账号能连；启动时删掉上次留下的
socket 文件（路径上若是别的文件则报错，不删）。token 和 Host 检查与 TCP 相同。sshd 禁用 TCP 转发（`AllowTcpForwarding no`）
的主机上，`ssh -L` 连 unix socket 也会被拒（OpenSSH 把它算作 TCP 转发），所以接入用 `efb-mcp-stdio`：Agent 用
`ssh <主机> <venv>/bin/efb-mcp-stdio` 启动它，它在主机上读本插件的 `config.yaml`（`--profile` 选 profile，默认 `default`），
取出 `token`（要是 `/mcp` 生成的一个）和 `listen`，把 stdin/stdout 上的 MCP 消息转发给运行中的 bridge（unix socket 或 TCP 端口都行），stdin 关闭即退出。
这样客户端一侧没有 token，也不用开端口。发往 socket 的请求用 `Host: 127.0.0.1:8766`（Host 检查要求带端口）。允许转发的主机
仍可用 `ssh -L` 连 127.0.0.1 端口或 socket，作为备选。

公网 HTTPS（可选，默认关）：隧道加 Cloudflare Access。客户端调用的路径在 Access 里设成公开，桥自己对 token 和登录的检查是那里唯一的保护，所以公开之前要先确认桥对没有
token 的请求回 401。做法是在 Access 应用的 destination 上加公开路径（public path override）：`/mcp`，要下载文件就加 `/media/*`，要用 OAuth 登录就再加两个 `/.well-known/` 路径、
`/register`、`/token` 和 `/revoke`。其他路径仍在 Access 登录后面，包括浏览器打开的 `/authorize` 和 `/approve`，等于多一道锁。不要用 Bypass 策略，它会放开整个域名。
这个应用不开 Managed OAuth，否则由 Cloudflare 代替桥回应客户端的登录。

也可以让 Cloudflare Access 做 OAuth 服务器（Managed OAuth）和登录：`/mcp` 留在 Access 后面，不设成公开（公开路径上 Access 不再签发 JWT）。这时桥只验证 Access 随请求带来的 `Cf-Access-Jwt-Assertion`：用 team 域名下的 JWKS（`https://<team>/cdn-cgi/access/certs`，PyJWT 缓存 5 分钟，
在线程里取，不堵事件循环）验 RS256 签名、`iss`、`aud`、`exp`；`access_emails` 非空时还要 `email` 在名单里。没有有效的 JWT 就要有桥的 token 或登录，
所以 ssh 中继不受影响。`public_host` 加进 Host 白名单（隧道转发时 Host 是公网域名，不必在隧道上改 Host）。Access 应用只管这一个域名，
不要在管着别的域名的应用上开 Managed OAuth（一个 token 会对它管的所有域名有效）。设置步骤和撤销见 README “Public HTTPS (Cloudflare Access)”。

在 profile 的 `config.yaml` 里，把 `mcp.bridge` 加进 `middlewares`，位置不限。Agent 怎么接入见 README 的 “Connect an agent”：用 HTTP 时 token 放在只有自己能读的文件里，由命令拼出请求头；用 ssh 时客户端的配置里只有 `ssh <主机> <路径>/efb-mcp-stdio`，不含 token。

## 6. 依赖

- Python 3.10+，`ehforwarderbot`，`mcp>=2.3,<3`（官方 SDK 2.x），`Pillow`（缩图），`python-magic`（认文件类型），`ruamel.yaml`（读配置），
  `PyJWT`（验 Access 的 JWT），`peewee`（ETM 的模型）。`starlette`、`uvicorn`、`anyio`、`httpx2`、`pydantic` 是 SDK 也在用的，因为直接导入所以列出来。
  `PATH` 里要有 `ffmpeg`：Telegram 把 GIF 存成视频，取第一帧用它。
  2.x 里 `FastMCP` 没有了，用 `from mcp.server.mcpserver import MCPServer`，`streamable_http_app()` 得到 Starlette 应用；
  按 1.x 的示例写的代码导入不了。
- 在已装有 cairocffi 的环境里装 `mcp` 会把 `cffi` 从 1.17.1 升到 2.x，所以安装时加约束 `cffi==1.17.1`，
  并先用 `uv pip install --dry-run` 确认没有卸载或升级已装的包。
- ETM 用 Ovler-Young 分支，版本不低于 digest 插件要求的那个，因为要用到 `msglog` 的 `master_message_thread_id`、
  `pickle['aggregate']` 和 `bot_manager`。

## 7. 不做的事

- 不另存消息，也不另存媒体，下载的文件只是转发。ETM 没记下的消息（例如 ETM 上线前的），这里也查不到。
- 不做语音转文字、OCR，也不调用任何模型。图片交给 Agent 自己看。
- 不分权限：每个 token、每个 OAuth 登录和每个 Access 登录能做的事都一样。分开只是为了能单独更换和撤销。
- OAuth 不支持用网址当客户端 ID（client metadata document），客户端都动态注册。

## 8. 风险

- **数据库压力**：列消息和搜索的查询都带 `LIMIT` 和时间范围，其他的查询按索引查或带 `LIMIT`，都走 ETM 的连接，跟转发共用一个连接池。跨聊天的搜索最重，所以分段读、限时、同时只跑一个，客户端放弃就停（§3）。`get_messages` 带 `from` 时限制相同，找作者名和引用的查询最多 5 秒，其他查询没有时间限制。
- **file_id 失效**：Telegram 的 `file_id` 和发出它的 bot 绑定，所以用 `file_bot_id` 去取；取不到时 `get_media` 照样返回描述，并写明原因（过期、bot 已不在、稍后再试）。
- **下载的带宽和内存**：同时下载的数量不限，每个下载在内存里只有一小块。要看的图片会整个读进内存再缩小。
- **隐私**：Agent 能读到 `chats` 范围内的所有内容，包括私聊。需要的话把 `chats` 收窄到群。

## 9. 测试

- 单元测试：用 SQLite 版的 ETM 模型造数据，覆盖两个方向、`__self__`、合并消息展开、链接卡片、各种 `locate` 输入、
  时区换算、`send_allowed_chats` 拒绝、限速、回显。
- MCP 层：用 SDK 的内存客户端调用每个工具，检查返回格式和 `ImageContent`。
- 线上：在生产环境先只开读取（`send_allowed_chats: []`），用 Claude Code 连上用几天，再给一个测试群开放发送。
