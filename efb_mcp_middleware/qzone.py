"""The posts behind the messages of the QQ Zone mirror (efb-qzone-middleware), from its tables in ETM's database.

ETM logs a mirrored post without its text, at the time it was sent to Telegram. The mirror has the post itself in
qzone_post, by the row's slave message id, and may use a folder with its pictures and videos. The mirror is another
plugin that may not be there, so it is not imported.
"""

from __future__ import annotations

import hashlib
import json
import re
from base64 import b64decode, b64encode
from pathlib import Path
from typing import Any, NamedTuple, cast
from urllib.parse import parse_qs
from urllib.request import Request

from efb_telegram_master.db import BaseModel, MsgLog, database
from efb_telegram_master.db_runtime import current_schema
from peewee import JOIN, SQL, BigIntegerField, ModelSelect, TextField

CHANNEL = "qzone.mirror"
CHATS = f"{CHANNEL} "  # each poster is a chat: qzone.mirror <QQ number>
MENTION = re.compile(r"@\{uin:\d+,nick:([^}]*)\} ?")
FACE = re.compile(r"\[em\]e\d+\[/em\]")
LINK = re.compile(r"\{url:([^}]*?),text:([^}]*)\} ?")
POSTER = re.compile(r"qzone\.qq\.com/(\d+)/")  # in the address of a post
# Where a word of a text may not be in the post's JSON as it is: JSON escapes some characters, and text() adds others.
BREAK = re.compile(r'[\s\x00-\x1f"\\@「」：\[\]]+')
# The link to a post, as on a card that shares it: a web address, or one for the QQ app, which has its fields in base64.
POST_LINK = re.compile(
    r"(?:https?://(?:mobile|h5)\.qzone\.qq\.com/(?:l|ugc/share/?)|mqqapi://qzoneschema/?)\?([\w%&=.+/-]+)", re.ASCII
)
# The keys that can be made from such a link: of a post, and of something shared to QQ Zone from an app. That of an album
# upload ends with a number that the link does not have.
POST_KEY = re.compile(r"[0-9]+_(?:311_[0-9a-f]{24}|202_[0-9]+)_")


class QzonePost(BaseModel):
    key = TextField(primary_key=True)  # msglog.slave_message_id
    uin = BigIntegerField()
    time = BigIntegerField()  # of its publication, Unix seconds
    raw = TextField()  # its row of the friend feed, as JSON

    class Meta:  # pyrefly: ignore[bad-override] - peewee gives each model its own options this way
        table_name = "qzone_post"


class QzoneAuthor(BaseModel):
    uin = BigIntegerField(primary_key=True)
    name = TextField()

    class Meta:  # pyrefly: ignore[bad-override] - as above
        table_name = "qzone_author"


class Saved(NamedTuple):
    """The folder with the files of the posts, on a WebDAV server, and the login for it, as the mirror's config has
    them."""

    url: str
    user: str | None = None
    password_file: str | None = None  # holds the password, or a line QQIMG_WEBDAV_PASSWORD=<password>

    def request(self, name: str) -> Request:
        """A GET of a file in the folder, or of the folder itself if ``name`` is empty."""
        request = Request(f"{self.url}/{name}")
        if self.user:
            # The mirror's config names the file together with the user.
            password = Path(cast(str, self.password_file)).expanduser().read_text("utf-8").strip()
            if line := re.search(r"^QQIMG_WEBDAV_PASSWORD=(.*)$", password, re.MULTILINE):
                password = line[1].strip().strip("'\"")
            login = b64encode(f"{self.user}:{password}".encode()).decode()
            request.add_unredirected_header("Authorization", f"Basic {login}")
        return request


def installed() -> bool:
    """Whether the mirror's tables are there."""
    return {"qzone_post", "qzone_author"} <= set(database.get_tables(schema=current_schema(database.obj)))


def names() -> dict[str, str]:
    """The posters' nicknames by chat id."""
    return {f"{CHATS}{author.uin}": author.name for author in QzoneAuthor.select().limit(10000)}


def posts(row_ids: list[str]) -> ModelSelect:
    """The posts of these rows of the message log, as (master_msg_id, JSON, Unix time, poster's name or None)."""
    return (
        MsgLog.select(MsgLog.master_msg_id, QzonePost.raw, QzonePost.time, QzoneAuthor.name)
        .join(QzonePost, on=QzonePost.key == MsgLog.slave_message_id)
        .join(QzoneAuthor, JOIN.LEFT_OUTER, on=QzoneAuthor.uin == QzonePost.uin)
        .where(MsgLog.master_msg_id.in_(row_ids))
        .tuples()
    )


def may_have(words: list[str]):
    """Whether a row of the message log is a post that may have all ``words``. This looks at its whole JSON, of which
    the text is a small part, so text() has to confirm it."""
    # A face is [表情] only in the text, so no part of that is looked for. A split's empty ends are left out by this too.
    pieces = {piece for word in words for piece in BREAK.split(word) if piece not in "表情"}
    post = QzonePost.select(SQL("1")).where(
        QzonePost.key == MsgLog.slave_message_id, *(QzonePost.raw.contains(piece) for piece in pieces)
    )
    # Compared as a value, PostgreSQL looks up the post of each row. For an EXISTS it may read the whole table instead.
    return MsgLog.slave_origin_uid.startswith(CHATS) & (post == 1)


def files(row: MsgLog) -> list[list[str]]:
    """The pictures and videos of the post that a row of the message log stands for, in the post's order, each as the
    names in the folder that it can have: a picture that holds a video is there as that, or else as a picture. [] for a
    row that is no post."""
    if not (row.slave_origin_uid.startswith(CHATS) and installed()):
        return []
    found = QzonePost.get_or_none(QzonePost.key == row.slave_message_id)
    if found is None:
        return []
    post: dict[str, Any] = json.loads(found.raw)
    card, original = post.get("cell_left_thumb") or {}, post.get("original") or {}
    digest = hashlib.sha256(found.key.encode()).hexdigest()

    def names(place: str, *endings: str) -> list[str]:
        return [f"{digest[:2]}/{digest}-{place}.{ending}" for ending in endings]

    def video(place: str, data: dict[str, Any] | None, *still: str) -> list[list[str]]:
        return [names(place, "mp4", *still)] if (data or {}).get("videourl") else []

    def pictures(place: str, data: list[dict[str, Any]] | dict[str, Any] | None) -> list[list[str]]:
        given: list[list[str]] = []
        for picture in [data] if isinstance(data, dict) else data or []:  # a shared link has only one
            sizes = picture.get("photourl") or {}
            if (sizes.get("1") or sizes.get("0") or {}).get("url"):  # the mirror does not count one without
                at = f"{place}{len(given)}"
                given += video(at, picture.get("videodata"), "jpg") or [names(at, "jpg")]
        return given

    return [
        *pictures("c", card.get("picdata")),
        *video("v0", post.get("video")),
        *pictures("p", (post.get("pic") or {}).get("picdata")),
        *video("ov0", original.get("cell_video")),
        *pictures("o", (original.get("cell_pic") or {}).get("picdata")),
    ]


def text(raw: str) -> str:
    """The text of a post: the note about an album, its title, its words, a shared link as [title] address and summary,
    and a post it passes on as 「author：words」."""
    post: dict[str, Any] = json.loads(raw)
    card, original = post.get("cell_left_thumb") or {}, post.get("original") or {}
    author = ((original.get("cell_userinfo") or {}).get("user") or {}).get("nickname")
    passed_on = _words(
        (original.get("cell_title") or {}).get("title"), (original.get("cell_summary") or {}).get("summary")
    )
    if passed_on and not author:  # QQ gives neither the author nor the words of some; the number is in the address
        address = POSTER.search((post.get("comm") or {}).get("orglikekey") or "")
        author = address and address[1]
    passed_on = "：".join(part for part in (author, passed_on) if part)
    parts = [
        _words(*((post.get(field) or {}).get(field) for field in ("remark", "title", "summary"))),
        f"[{card.get('title') or ''}] {card['actionturl']}" if card.get("actionturl") else card.get("title"),
        card.get("summary"),
        passed_on and f"「{passed_on}」",
    ]
    return "\n".join(part for part in parts if part)


def shared(text: str) -> tuple[str, str] | None:
    """The chat and slave message id that the mirror's message with the post shared in ``text`` has, if there is one. This
    goes by the last link in the text, which on a card is its own. None without a link that says which post it is."""
    links = POST_LINK.findall(text.replace("\\/", "/"))  # some cards are logged as their JSON
    if not links:
        return None
    fields = parse_qs(links[-1])
    if "schema" in fields:
        try:
            fields = parse_qs(b64decode(fields["schema"][0] + "==").decode().partition("?")[2])
        except ValueError:  # anybody can type such a link
            return None
    poster, app, post = (
        next((fields[name][0] for name in names if name in fields), "")
        for names in (("u", "uin", "res_uin", "uw"), ("a", "appid"), ("i", "cellid"))
    )
    key = f"{poster}_{app}_{post}_"
    return (f"{CHATS}{poster}", key) if POST_KEY.fullmatch(key) else None


def _words(*parts: str | None) -> str:
    """These parts of a post, one under the other, with QQ's marks for faces, links and mentions as plain text and
    without the colon it puts before the words of a post passed on."""
    lines = (LINK.sub(r"[\2] \1 ", MENTION.sub(r"@\1 ", FACE.sub("[表情]", part or ""))) for part in parts)
    return "\n".join(line for line in (line.removeprefix("：").strip() for line in lines) if line)
