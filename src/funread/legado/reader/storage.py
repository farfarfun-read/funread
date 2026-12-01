"""阅读端的持久化：源偏好、书架、阅读进度、章节缓存、订阅。

和 `manage/source/storage.py` 同一套路子（SQLAlchemy declarative + `create_all`
+ 手写迁移，不引 Alembic），但表是独立的一组，engine / session 工厂复用那边的缓存
—— 同一个库开两个连接池没有意义。

## 账号表不在这里

`reader_user` / `reader_invite_code` 以及口令哈希、登录、邀请码全都搬到
`funread_api.accounts`，建在 funauth 的 `UserMixin` / `InviteCodeMixin` 上。原因是
funauth 要求 **SQLAlchemy async + Python 3.12**，而本包的下限是 3.11、整层是同步的
—— 把 funauth 拉成 funread 的硬依赖等于替所有只用采集功能的人抬高 Python 下限。
这一层只认 `user_id` 这个整数，不关心账号是谁发的。

## 数据按人隔离

书架、进度、订阅那几张表都带 `user_id`，查询一律进 SQL 的 WHERE 而不是在应用层
过滤 —— 漏一处就是跨用户数据泄露。章节正文缓存 `reader_chapter_cache` **不带**
`user_id`：它是正文缓存而不是个人数据，按人隔离只会让同一章正文存 N 份。

`user_id = 0`（`LOCAL_USER_ID`）是「还没有任何账号」时的隐式单人身份，保证新克隆
与 CI 不配账号也能直接用。第一个账号注册成功时会把 user 0 的数据认领过去
（`claim_local_data`），之后 user 0 不再可达。
"""

import hashlib
import json
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

from farlog import getLogger
from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    case,
    cast,
    delete,
    func,
    insert,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, defer, mapped_column, sessionmaker

from ..manage.source.storage import _DB_INIT_LOCK, _get_engine, _get_session_factory, utcnow

logger = getLogger("funread")

#: 还没有任何注册账号时使用的隐式身份。见模块 docstring。
LOCAL_USER_ID = 0

#: PostgreSQL jsonb/text 及部分客户端解析器会拒绝 NUL 字节与孤立 UTF-16 代理项。
_INVALID_JSON_TEXT_RE = re.compile(r"[\x00\ud800-\udfff]")


def sanitize_json_value(value: Any) -> Any:
    """递归移除字符串 / JSON 结构中非法的 NUL 字节 (`\\x00`) 与孤立 UTF-16 代理项。

    保留合法字面量（如正则中的 6 字符 `\\\\u0000`）与正常 4 字节 Emoji。
    """
    if isinstance(value, str):
        return (
            _INVALID_JSON_TEXT_RE.sub("", value) if _INVALID_JSON_TEXT_RE.search(value) else value
        )
    if isinstance(value, dict):
        return {
            (
                _INVALID_JSON_TEXT_RE.sub("", k)
                if isinstance(k, str) and _INVALID_JSON_TEXT_RE.search(k)
                else k
            ): sanitize_json_value(v)
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [sanitize_json_value(item) for item in value]
    return value


class ReaderBase(DeclarativeBase):
    """阅读端表的 declarative base。

    和采集侧的 `Base` 分开：`init_reader_db()` 不该顺手把采集侧的表也建出来，
    反过来也一样。
    """


#: 当前阅读端 schema 版本号，配合 `ReaderSchemaVersion` 追踪迁移历史。
READER_SCHEMA_VERSION = 4


class ReaderSchemaVersion(ReaderBase):
    """阅读端 schema 迁移版本记录，取代纯靠反射猜测历史状态。"""

    __tablename__ = "reader_schema_version"

    version: Mapped[int] = mapped_column(Integer, primary_key=True)
    description: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    applied_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)


class ReaderSourcePref(ReaderBase):
    """一个源在阅读端的可用性与排序权重。

    `is_complete` / `needs_js` 是**静态**扫描结果（源 JSON 里的八个核心字段齐不齐、
    有没有 JS 规则），一次算好存下来；完整规则保存在 `source_json`。
    `fail_count` / `last_ok_at` 是**动态**的实跑结果 —— 语料里 `status==2` 的源
    绝大多数其实已经死了，真正能用哪些只能靠跑出来。
    """

    __tablename__ = "reader_source_prefs"
    __table_args__ = (
        Index(
            "ix_reader_source_prefs_type_enabled_ok",
            "source_type",
            "enabled",
            "last_test_ok",
        ),
    )

    source_type: Mapped[str] = mapped_column(String(32), primary_key=True)
    url_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    source_json: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, index=True)
    enabled_override: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    weight: Mapped[int] = mapped_column(Integer, nullable=False, default=0, index=True)
    is_complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    needs_js: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    #: 这个源有没有发现页规则（`exploreUrl` + 列表规则）。扫描时算好存下来 ——
    #: 不存的话「列出能浏览分类的源」就要现场读 5,606 个 JSON 文件。
    has_explore: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    fail_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    #: 主动测试的累计次数与其中成功的次数。成功率 = `test_ok_count / test_count`，
    #: 它是选源的**第一排序键**。
    #:
    #: 和 `fail_count`/`last_ok_at` 的区别：那两个是**用户真实搜索时顺带记下的**，
    #: 稀疏且有偏（没被选中的源永远不会有记录，而没记录又让它更难被选中）。这两个
    #: 是管理端**主动批量测出来的**，每个源都测、可以反复测，所以是可比的。
    #:
    #: 每轮批量测试给每个源记一次，跑 100 轮就是 100 次 —— 不是一次测 100 遍。
    test_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    test_ok_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_test_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    last_test_ok: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    last_ok_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(String(1024), nullable=True)
    #: 人工锁定：置真后采集管线永远不自动覆盖 `source_json`，新版本只进入候选池等待比对。
    manual_locked: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class ReaderSourceCandidate(ReaderBase):
    """采集或导入产生的候选规则版本，按 `(source_type, url_id, semantic_md5)` 去重。

    和 `reader_source_prefs`（当前生效单版本）分离，解决三个 B 端核心问题：
    1. 采集新列表时保留同站点的多份候选，不再丢弃或盲目覆盖好源；
    2. 每次晋升/合并前自动把旧生效规则入库留痕，支持随时一键回滚；
    3. 每个候选独立记录 L1 实测探测结果，支持并排赛马择优与 L2 字段补全。
    """

    __tablename__ = "reader_source_candidates"
    __table_args__ = (
        UniqueConstraint(
            "source_type",
            "url_id",
            "semantic_md5",
            name="uq_reader_source_candidates_semantic",
        ),
        Index(
            "ix_reader_source_candidates_type_status_uid",
            "source_type",
            "status",
            "url_id",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source_type: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    url_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    semantic_md5: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    origin_label: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    source_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    is_complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    needs_js: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    has_explore: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    quality_score: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    #: `"pending"`（待处理）| `"promoted"`（当前生效）| `"merged"`（已合成归档）| `"rejected"`（已忽略）
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending", index=True)
    #: 置真后表示 `source_json` 仅存相对站点主源 `reader_source_masters` 的增量 Delta。
    is_delta: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    probe_ok: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    probe_stage: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    probe_elapsed_ms: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    probe_summary: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    probe_error: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    probed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class ReaderSourceMaster(ReaderBase):
    """站点主源（Master Base）：逐字段从同站多个候选抽取/合并出的公共底图。

    - 同站候选在字段收敛后可将已吸收字段置空（`is_delta=True`），仅保留差异 Delta；
    - 任何副源实测、晋升或查看完整 JSON 时，执行 `overlay(master_json, candidate_json)`
      自动从主源补齐缺失字段；
    - 当某副源所有字段都并入主源（Delta 归零）或与另一副源 Delta 完全一致时自动归档为 `merged`。
    """

    __tablename__ = "reader_source_masters"

    source_type: Mapped[str] = mapped_column(String(32), primary_key=True)
    url_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    master_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    consolidated_fields: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    source_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class ReaderShelfBook(ReaderBase):
    """书架上的一本书。

    主键是 `(user_id, book_key)`，`book_key` 是书名+作者的 md5 而不是 (源, bookUrl)：
    同一本书在不同源下的 URL 完全不同，换源时如果主键跟着源走，书架上就会冒出两条
    同名记录、进度也各记各的。源相关的字段（`source_type`/`url_id`/`book_url`）是
    「当前读的是哪个源」，换源时原地改写。

    `user_id` 进主键而不是只做个索引列：两个人各自把同一本书加进书架是完全正常的，
    `book_key` 单独做主键会让第二个人加不进去。
    """

    __tablename__ = "reader_shelf"

    user_id: Mapped[int] = mapped_column(Integer, primary_key=True, default=LOCAL_USER_ID)
    book_key: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    author: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    cover_url: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    intro: Mapped[str] = mapped_column(Text, nullable=False, default="")
    source_type: Mapped[str] = mapped_column(String(32), nullable=False, default="book")
    url_id: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    book_url: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    toc_url: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    last_chapter: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    #: 分组名。空串 = 未分组，**不是** NULL —— 分组是一个普通字符串标签而不是一张表，
    #: 允许 NULL 只会多出「NULL 和空串算不算同一组」这个问题。和
    #: `reader_rss_subscription.group` 同名同形状。
    #:
    #: `server_default` 是必需的，不是修饰：`default=` 只在 Python 侧生效，建表 DDL
    #: 里不会有 DEFAULT 子句。而 `_migrate_user_scope` 重建这张表时是用一条
    #: `INSERT ... SELECT <旧表的列>` 搬数据的，没点到的新列必须由数据库自己填上
    #: —— 否则那条 NOT NULL 会让整个升级路径崩在半路。
    group: Mapped[str] = mapped_column(
        String(128), nullable=False, default="", server_default="", index=True
    )
    #: 最近一次检查更新时数到的章节总数。0 = 还没查过（**不是**「这本书没有章节」）。
    #: 未读数由它和阅读进度算出来，不单独存 —— 存了就会和进度不同步。
    chapter_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    #: 上次检查失败的原因。成功时清空 —— 留着会让界面一直显示一个已经修好的错误。
    last_check_error: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class ReaderProgress(ReaderBase):
    """阅读进度。一人一本书一条，跟着 `book_key` 走，换源不丢。

    `char_offset` 存的是正文里的字符偏移而不是滚动像素 —— 换了字号/字体/设备之后
    像素值毫无意义，字符偏移还能换算回大致位置。
    """

    __tablename__ = "reader_progress"

    user_id: Mapped[int] = mapped_column(Integer, primary_key=True, default=LOCAL_USER_ID)
    book_key: Mapped[str] = mapped_column(String(32), primary_key=True)
    chapter_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    chapter_url: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    chapter_name: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    char_offset: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class ReaderChapterCache(ReaderBase):
    """已抓取的章节正文。既是缓存也是离线下载的落点。

    **故意不带 `user_id`**：这是正文缓存，不是个人数据。按人隔离只会让同一章正文
    存 N 份，而正文本身没有任何隐私含义 —— 它就是公网上那一页。代价是下架时不能
    无条件清缓存，见 `remove_shelf_book`。
    """

    __tablename__ = "reader_chapter_cache"

    book_key: Mapped[str] = mapped_column(String(32), primary_key=True)
    chapter_index: Mapped[int] = mapped_column(Integer, primary_key=True)
    chapter_url: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    title: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    content: Mapped[str] = mapped_column(Text, nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)


class ReaderRssSubscription(ReaderBase):
    """一条订阅。两种来源共用一张表，由 `kind` 区分。

    `kind="legado"` → 用数据库里的 Legado RSS 源（`url_id` 指过去）；
    `kind="feed"`  → 用户自己贴的标准 feed 地址（`feed_url`）。

    两条腿共用同一张表、同一组 API，是因为对前端来说它们就是「我的订阅」里的
    一行，没有任何交互差别。差别只在抓取时怎么解析，那是 `rss_service` 的事。

    `(user_id, sub_id)` 复合主键：`sub_id` 由 `(kind, 来源标识)` 算出来，所以两个
    人订同一个源会得到同一个 `sub_id`，必须带上 `user_id` 才不会撞。
    """

    __tablename__ = "reader_rss_subscription"

    user_id: Mapped[int] = mapped_column(Integer, primary_key=True, default=LOCAL_USER_ID)
    sub_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    kind: Mapped[str] = mapped_column(String(16), nullable=False, default="feed")
    #: `kind="legado"` 时有效，指向归档里的源。
    url_id: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    #: `kind="feed"` 时有效，用户给的 feed 地址。
    feed_url: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    title: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    icon: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    group: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    last_fetched_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(String(1024), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class ReaderRssArticleState(ReaderBase):
    """一篇文章的已读 / 收藏状态。

    **只存状态，不存正文。** 订阅文章时效性强，缓存正文的收益很低而占用很高 ——
    一个活跃订阅一周就是几千篇。标题和链接存一份是为了「收藏」列表能脱离原始
    列表单独渲染（文章翻过几页之后原列表就拿不到了）。

    `article_key` 是 `md5(link)`：feed 里的 guid 五花八门（有的根本没有），
    链接是唯一一个所有来源都有、且稳定的标识。
    """

    __tablename__ = "reader_rss_article_state"

    user_id: Mapped[int] = mapped_column(Integer, primary_key=True, default=LOCAL_USER_ID)
    sub_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    article_key: Mapped[str] = mapped_column(String(32), primary_key=True)
    read: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    favorited: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    title: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    link: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    pub_date: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    image: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


_INITIALIZED_DATABASES: set = set()


def compute_book_key(name: str, author: str = "") -> str:
    """书名 + 作者的稳定标识。

    作者可能缺失（搜索结果里很常见），所以归一化成 `书名\\n作者` 再取 md5 —— 空作者
    照样得到一个稳定的 key，而不是和另一本同名书撞上。
    """
    normalized = f"{(name or '').strip()}\n{(author or '').strip()}"
    if not normalized.strip():
        raise ValueError("name is required")
    return hashlib.md5(normalized.encode("utf-8")).hexdigest()


#: 带 `user_id` 的表，以及它们在补上这一列之前的主键。迁移要按这张表重建。
_USER_SCOPED_TABLES = {
    "reader_shelf": "book_key",
    "reader_progress": "book_key",
}

#: 后来补的普通列（不进主键），`ALTER TABLE ADD COLUMN` 就够。
#: 格式：表名 → [(列名, DDL 片段)]
_ADDED_COLUMNS = {
    "reader_source_prefs": [
        ("enabled_override", "BOOLEAN NULL"),
        ("source_json", "JSON NULL"),
        ("has_explore", "BOOLEAN NOT NULL DEFAULT FALSE"),
        ("test_count", "INTEGER NOT NULL DEFAULT 0"),
        ("test_ok_count", "INTEGER NOT NULL DEFAULT 0"),
        ("last_test_at", "TIMESTAMP NULL"),
        ("last_test_ok", "BOOLEAN NULL"),
        ("manual_locked", "BOOLEAN NOT NULL DEFAULT FALSE"),
    ],
    "reader_source_candidates": [
        ("is_delta", "BOOLEAN NOT NULL DEFAULT FALSE"),
    ],
    "reader_shelf": [
        ("group", "VARCHAR(128) NOT NULL DEFAULT ''"),
        ("chapter_count", "INTEGER NOT NULL DEFAULT 0"),
        ("last_checked_at", "TIMESTAMP NULL"),
        ("last_check_error", "VARCHAR(512) NULL"),
    ],
}


def _migrate_added_columns(engine) -> None:
    """给已有表补上后来加的普通列。

    和 `_migrate_user_scope` 分开：那个要重建表（主键变了），这个只是加列。
    加列是幂等的 —— 先看 `inspect` 里有没有，有就跳过。
    """
    inspector = inspect(engine)
    #  列名过一遍方言的引用规则。`group` 在 SQLite 和 MySQL 都是保留字，裸写进
    #  DDL 会直接语法错误；而两边的引号还不一样（MySQL 要反引号）。`create_all`
    #  走的是 SQLAlchemy 自己的编译器，本来就引用好了，只有这条手写 DDL 要自己管。
    quote = engine.dialect.identifier_preparer.quote
    existing_tables = set(inspector.get_table_names())
    for table, columns in _ADDED_COLUMNS.items():
        if table not in existing_tables:
            continue
        present = {column["name"] for column in inspector.get_columns(table)}
        for name, ddl in columns:
            if name in present:
                continue
            with engine.begin() as connection:
                connection.execute(
                    text(f"ALTER TABLE {quote(table)} ADD COLUMN {quote(name)} {ddl}")
                )
            logger.info(f"{table} 已补上 {name} 列")


def _migrate_user_scope(engine) -> None:
    """给 M2 时建的 `reader_shelf` / `reader_progress` 补上 `user_id` 主键列。

    不能用 `ALTER TABLE ADD COLUMN` 了事 —— `user_id` 要进**主键**，而 SQLite 改不了
    已有表的主键。所以走标准的重建三步：旧表改名 → 按新形状建表 → 带着
    `LOCAL_USER_ID` 把数据搬过去。搬完核对行数，不一致就抛，宁可迁移失败也不要
    悄悄丢几本书。

    存量行归到 `user_id = 0`，第一个注册的账号会通过 `claim_local_data` 认领。
    """
    inspector = inspect(engine)
    existing = set(inspector.get_table_names())
    stale = {
        name
        for name in _USER_SCOPED_TABLES
        if name in existing
        and "user_id" not in {column["name"] for column in inspector.get_columns(name)}
    }
    if not stale:
        return

    for name in sorted(stale):
        legacy = f"{name}__pre_user"
        with engine.begin() as connection:
            before = connection.execute(text(f"SELECT COUNT(*) FROM {name}")).scalar_one()
            #  上一次迁移中途挂掉留下的残渣，先清掉再重来
            connection.execute(text(f"DROP TABLE IF EXISTS {legacy}"))
            connection.execute(text(f"ALTER TABLE {name} RENAME TO {legacy}"))

        ReaderBase.metadata.tables[name].create(engine)

        with engine.begin() as connection:
            columns = [
                column["name"]
                for column in inspect(engine).get_columns(legacy)
                if column["name"] != "user_id"
            ]
            joined = ", ".join(columns)
            connection.execute(
                text(
                    f"INSERT INTO {name} (user_id, {joined}) "
                    f"SELECT {LOCAL_USER_ID}, {joined} FROM {legacy}"
                )
            )
            after = connection.execute(text(f"SELECT COUNT(*) FROM {name}")).scalar_one()
            if after != before:
                raise RuntimeError(
                    f"{name} 迁移后行数不符：迁移前 {before}，迁移后 {after}。"
                    f"旧数据仍在 {legacy}，没有删除。"
                )
            connection.execute(text(f"DROP TABLE {legacy}"))
        logger.info(f"{name} 已补上 user_id 列，{before} 行归到 user {LOCAL_USER_ID}")


def _record_schema_version(engine) -> None:
    """记录当前已落地的 schema 版本（幂等）。"""
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as session:
        existing = session.get(ReaderSchemaVersion, READER_SCHEMA_VERSION)
        if existing is None:
            session.add(
                ReaderSchemaVersion(
                    version=READER_SCHEMA_VERSION,
                    description="user_scope + added columns + pool sql pushdown + candidate merge",
                )
            )
            session.commit()


def _migrate_added_indexes(engine) -> None:
    """为既有表幂等补齐复合热索引（跳过已存在的索引，避免重复建表扫描）。"""
    inspector = inspect(engine)
    quote = engine.dialect.identifier_preparer.quote
    existing_tables = set(inspector.get_table_names())
    specs = (
        (
            "reader_source_prefs",
            "ix_reader_source_prefs_type_enabled_ok",
            ("source_type", "enabled", "last_test_ok"),
        ),
        (
            "reader_source_candidates",
            "ix_reader_source_candidates_type_status_uid",
            ("source_type", "status", "url_id"),
        ),
    )
    for table, idx_name, cols in specs:
        if table not in existing_tables:
            continue
        present = {idx["name"] for idx in inspector.get_indexes(table)}
        if idx_name in present:
            continue
        col_sql = ", ".join(quote(c) for c in cols)
        try:
            with engine.begin() as connection:
                connection.execute(
                    text(
                        f"CREATE INDEX IF NOT EXISTS {quote(idx_name)} ON {quote(table)} ({col_sql})"
                    )
                )
            logger.info(f"{table} 已补上复合索引 {idx_name}")
        except Exception as exc:
            logger.warning(f"{table} 补建索引 {idx_name} 跳过：{exc}")


def _is_schema_current(engine) -> bool:
    """单次 RTT 判定当前库是否已落地最新 schema 版本，避免每次进程启动做数十次全表反射。"""
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT 1 FROM reader_schema_version WHERE version = :ver"),
                {"ver": READER_SCHEMA_VERSION},
            ).first()
            return row is not None
    except Exception:
        return False


def init_reader_db(database_url: Optional[str] = None) -> None:
    from ..manage.source.storage import is_sqlite_url

    with _DB_INIT_LOCK:
        engine = _get_engine(database_url)
        key = str(engine.url)
        if key in _INITIALIZED_DATABASES:
            return
        if not is_sqlite_url(key) and _is_schema_current(engine):
            _INITIALIZED_DATABASES.add(key)
            return
        #  先迁移再 create_all：create_all 只会跳过已存在的表，不会去改它的形状，
        #  所以旧表必须在这之前重建好。
        _migrate_user_scope(engine)
        _migrate_added_columns(engine)
        ReaderBase.metadata.create_all(engine)
        _migrate_added_indexes(engine)
        _record_schema_version(engine)
        _INITIALIZED_DATABASES.add(key)


# ------------------------------------------------------------------ 认领无主数据

#: 认领会搬动的四张表。账号表不在其中 —— 见模块 docstring 的「账号表不在这里」。
#: 订阅和文章状态必须一起搬：文章状态的主键里带 `sub_id`，只搬订阅会让已读标记
#: 留在 user 0 名下，表现为「订阅还在，但所有文章又变回未读」。
_CLAIMABLE_MODELS = (
    ReaderShelfBook,
    ReaderProgress,
    ReaderRssSubscription,
    ReaderRssArticleState,
)


def claim_local_data(user_id: int, database_url: Optional[str] = None) -> Dict[str, int]:
    """把 `user_id = 0` 的存量数据认领给某个账号。

    只在第一个账号注册时调用：那之前的书架、进度与订阅是「还没有账号时」攒下来的，
    理应归第一个人。第二个账号注册时已经没有 user 0 的行了，所以这个函数返回全零。
    """
    moved: Dict[str, int] = {}
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        for model in _CLAIMABLE_MODELS:
            result = session.execute(
                update(model).where(model.user_id == LOCAL_USER_ID).values(user_id=int(user_id))
            )
            moved[model.__tablename__] = int(result.rowcount or 0)
        session.commit()
    return moved


def get_session_factory(database_url: Optional[str] = None) -> sessionmaker:
    init_reader_db(database_url=database_url)
    return _get_session_factory(database_url=database_url)


# ------------------------------------------------------------------ 源偏好


def upsert_source_prefs(
    records: List[Dict[str, Any]],
    database_url: Optional[str] = None,
) -> int:
    """批量写入源偏好。已存在的按字段覆盖，没给的字段保持原值。

    注册表扫描一次会写几千条，所以走一个事务、一次性 `merge`。
    """
    if not records:
        return 0
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        types = {str(payload["source_type"]) for payload in records}
        ids = {int(payload["url_id"]) for payload in records}
        existing = {
            (row.source_type, row.url_id): row
            for row in session.execute(
                select(ReaderSourcePref)
                .options(defer(ReaderSourcePref.source_json))
                .where(ReaderSourcePref.source_type.in_(types), ReaderSourcePref.url_id.in_(ids))
            ).scalars()
        }
        for payload in records:
            key = (str(payload["source_type"]), int(payload["url_id"]))
            row = existing.get(key)
            if row is None:
                row = ReaderSourcePref(source_type=key[0], url_id=key[1])
                session.add(row)
                existing[key] = row
            for field, value in payload.items():
                if field in ("source_type", "url_id"):
                    continue
                if field == "enabled" and row.enabled_override is not None:
                    continue
                if field == "source_json" and value is not None:
                    value = sanitize_json_value(value)
                elif isinstance(value, str):
                    value = sanitize_json_value(value)
                if hasattr(row, field):
                    setattr(row, field, value)
        session.commit()
    return len(records)


def get_source_json(
    source_type: str, url_id: int, database_url: Optional[str] = None
) -> Optional[dict[str, Any]]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return session.scalar(
            select(ReaderSourcePref.source_json).where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.url_id == int(url_id),
            )
        )


def get_source_json_batch(
    source_type: str,
    url_ids: List[int],
    database_url: Optional[str] = None,
) -> Dict[int, dict[str, Any]]:
    """按 url_id 列表批量取回规则 JSON（消除逐条 N+1 查库）。"""
    clean_ids = sorted({int(uid) for uid in url_ids})
    if not clean_ids:
        return {}
    result: Dict[int, dict[str, Any]] = {}
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        for start in range(0, len(clean_ids), 200):
            chunk = clean_ids[start : start + 200]
            rows = session.execute(
                select(ReaderSourcePref.url_id, ReaderSourcePref.source_json).where(
                    ReaderSourcePref.source_type == source_type,
                    ReaderSourcePref.url_id.in_(chunk),
                    ReaderSourcePref.source_json.is_not(None),
                )
            ).all()
            for uid, raw in rows:
                if isinstance(raw, dict):
                    result[int(uid)] = raw
    return result


def iter_source_json(source_type: str, database_url: Optional[str] = None):
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        rows = session.execute(
            select(ReaderSourcePref.url_id, ReaderSourcePref.source_json)
            .where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.source_json.is_not(None),
            )
            .execution_options(yield_per=500)
        )
        for url_id, source_json in rows:
            yield url_id, source_json


def list_source_prefs(
    source_type: str = "book",
    enabled_only: bool = True,
    limit: Optional[int] = None,
    explore_only: bool = False,
    with_rules_only: bool = False,
    database_url: Optional[str] = None,
) -> List[ReaderSourcePref]:
    """按「测试成功率高的优先，其次真跑通过的、失败少的、权重高的」列出源。

    排序顺序就是选源策略的全部 —— 聚合搜索只取前 N 个，排错了等于没过滤。

    第一键是**主动测试的成功率**（`test_ok_count / test_count`）。采集侧的
    `status==2` 只说明某次 GET 过站点首页，拿它当「能读」的依据会得到个位数
    百分比的命中率；真正可信的信号是自己反复测出来的通过率。

    没测过的源算 0.5 —— 不是 0。算 0 会把它们压到「测过且全失败」的源下面，
    而那些源是已知不能用的，新源至少还是未知；算 1 又会让没测过的霸占前排，
    测试就白做了。0.5 让「测出来比一半强」的排到未知前面，反之沉下去。

    后面三键维持原样，作为同分时的细分：实跑成功过的优先、失败少的优先、
    权重高的优先。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = (
            select(ReaderSourcePref)
            .options(defer(ReaderSourcePref.source_json))
            .where(ReaderSourcePref.source_type == source_type)
        )
        if enabled_only:
            stmt = stmt.where(ReaderSourcePref.enabled.is_(True))
        if explore_only:
            stmt = stmt.where(ReaderSourcePref.has_explore.is_(True))
        if with_rules_only:
            stmt = stmt.where(ReaderSourcePref.source_json.is_not(None))
        #  整数除法会把 7/10 算成 0，必须先转浮点再除
        success_rate = case(
            (
                ReaderSourcePref.test_count > 0,
                cast(ReaderSourcePref.test_ok_count, Float) / ReaderSourcePref.test_count,
            ),
            else_=0.5,
        )
        stmt = stmt.order_by(
            success_rate.desc(),
            ReaderSourcePref.last_ok_at.is_(None).asc(),
            ReaderSourcePref.fail_count.asc(),
            ReaderSourcePref.weight.desc(),
            ReaderSourcePref.url_id.asc(),
        )
        if limit is not None:
            stmt = stmt.limit(int(limit))
        return list(session.execute(stmt).scalars().all())


def summarize_source_prefs(
    source_type: str = "book",
    database_url: Optional[str] = None,
) -> Dict[str, int]:
    """单条 SQL 聚合查询候选源池汇总，避免全表加载进 Python 内存计数。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.execute(
            select(
                func.count().label("total"),
                func.sum(case((ReaderSourcePref.enabled.is_(True), 1), else_=0)).label("enabled"),
                func.sum(case((ReaderSourcePref.is_complete.is_(True), 1), else_=0)).label(
                    "complete"
                ),
                func.sum(case((ReaderSourcePref.needs_js.is_(True), 1), else_=0)).label("needs_js"),
                func.sum(case((ReaderSourcePref.has_explore.is_(True), 1), else_=0)).label(
                    "has_explore"
                ),
                func.sum(case((ReaderSourcePref.last_ok_at.is_not(None), 1), else_=0)).label(
                    "proven"
                ),
                func.sum(case((ReaderSourcePref.fail_count > 0, 1), else_=0)).label("failing"),
                func.sum(
                    case(
                        (
                            (ReaderSourcePref.last_test_ok.is_(False))
                            & (ReaderSourcePref.enabled.is_(True)),
                            1,
                        ),
                        else_=0,
                    )
                ).label("last_test_failed_enabled"),
                func.sum(
                    case(
                        (
                            (ReaderSourcePref.last_test_ok.is_(True))
                            & (ReaderSourcePref.enabled.is_(False)),
                            1,
                        ),
                        else_=0,
                    )
                ).label("last_test_success_disabled"),
            ).where(ReaderSourcePref.source_type == source_type)
        ).one()
        return {
            "total": int(row.total or 0),
            "enabled": int(row.enabled or 0),
            "complete": int(row.complete or 0),
            "needs_js": int(row.needs_js or 0),
            "has_explore": int(row.has_explore or 0),
            "proven": int(row.proven or 0),
            "failing": int(row.failing or 0),
            "last_test_failed_enabled": int(row.last_test_failed_enabled or 0),
            "last_test_success_disabled": int(row.last_test_success_disabled or 0),
        }


def query_source_prefs(
    source_type: str = "book",
    *,
    q: str = "",
    state: str = "any",
    sort: str = "rank",
    limit: int = 50,
    offset: int = 0,
    database_url: Optional[str] = None,
) -> tuple[List[ReaderSourcePref], int]:
    """候选源池 SQL 下推分页查询：筛条件、排序与分页全部进 SQL。

    空值与空串统一排在末尾（与既有前端排序语义保持一致）。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        filters = [ReaderSourcePref.source_type == source_type]
        keyword = (q or "").strip()
        if keyword:
            filters.append(ReaderSourcePref.name.contains(keyword))
        if state == "enabled":
            filters.append(ReaderSourcePref.enabled.is_(True))
        elif state == "disabled":
            filters.append(ReaderSourcePref.enabled.is_(False))
        elif state == "failing":
            filters.append(ReaderSourcePref.fail_count > 0)
        elif state == "untested":
            filters.append(ReaderSourcePref.test_count == 0)

        total = int(
            session.execute(
                select(func.count()).select_from(ReaderSourcePref).where(*filters)
            ).scalar_one()
        )
        if total == 0:
            return [], 0

        stmt = select(ReaderSourcePref).options(defer(ReaderSourcePref.source_json)).where(*filters)

        if sort == "rank":
            rank_rate = case(
                (
                    ReaderSourcePref.test_count > 0,
                    cast(ReaderSourcePref.test_ok_count, Float) / ReaderSourcePref.test_count,
                ),
                else_=0.5,
            )
            stmt = stmt.order_by(
                rank_rate.desc(),
                ReaderSourcePref.last_ok_at.is_(None).asc(),
                ReaderSourcePref.fail_count.asc(),
                ReaderSourcePref.weight.desc(),
                ReaderSourcePref.url_id.asc(),
            )
        else:
            field, direction = sort.rsplit("_", 1)
            desc_order = direction == "desc"
            tie = ReaderSourcePref.url_id.desc() if desc_order else ReaderSourcePref.url_id.asc()

            def _apply(col, missing_expr=None):
                order_expr = col.desc() if desc_order else col.asc()
                if missing_expr is not None:
                    return [missing_expr.asc(), order_expr, tie]
                return [order_expr, tie]

            if field == "url_id":
                order_by = [tie]
            elif field == "name":
                missing = (ReaderSourcePref.name.is_(None)) | (ReaderSourcePref.name == "")
                order_by = _apply(func.lower(ReaderSourcePref.name), missing)
            elif field == "verdict":
                order_by = _apply(ReaderSourcePref.is_complete)
            elif field == "proven":
                order_by = _apply(
                    ReaderSourcePref.last_ok_at, ReaderSourcePref.last_ok_at.is_(None)
                )
            elif field == "success_rate":
                rate = case(
                    (
                        ReaderSourcePref.test_count > 0,
                        cast(ReaderSourcePref.test_ok_count, Float) / ReaderSourcePref.test_count,
                    ),
                    else_=None,
                )
                order_by = _apply(rate, ReaderSourcePref.test_count == 0)
            elif field == "last_test":
                order_by = _apply(
                    ReaderSourcePref.last_test_at, ReaderSourcePref.last_test_at.is_(None)
                )
            elif field == "last_error":
                missing = (ReaderSourcePref.last_error.is_(None)) | (
                    ReaderSourcePref.last_error == ""
                )
                order_by = _apply(func.lower(ReaderSourcePref.last_error), missing)
            elif field == "weight":
                order_by = _apply(ReaderSourcePref.weight)
            elif field == "enabled":
                order_by = _apply(ReaderSourcePref.enabled)
            else:
                order_by = [tie]
            stmt = stmt.order_by(*order_by)

        rows = list(session.execute(stmt.offset(int(offset)).limit(int(limit))).scalars().all())
        return rows, total


def record_source_result(
    source_type: str,
    url_id: int,
    ok: bool,
    error: str = "",
    disable_after: Optional[int] = None,
    database_url: Optional[str] = None,
) -> None:
    """记一次实跑结果。成功清零失败计数，失败累加。

    `disable_after` 给的是「连续失败多少次就停用」。默认不停用：站点临时抽风很常见，
    自动停用太激进会把能用的源一点点耗光。真正该立刻停用的是
    `JsRequiredError` 那种结构性不支持 —— 调用方显式传 `disable_after=1`。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.execute(
            select(ReaderSourcePref)
            .options(defer(ReaderSourcePref.source_json))
            .where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.url_id == int(url_id),
            )
        ).scalar_one_or_none()
        if row is None:
            row = ReaderSourcePref(source_type=source_type, url_id=int(url_id))
            session.add(row)
        if ok:
            row.fail_count = 0
            row.last_ok_at = utcnow()
            row.last_error = None
        else:
            row.fail_count = int(row.fail_count or 0) + 1
            row.last_error = (error or "")[:1024] or None
            if disable_after is not None and row.fail_count >= int(disable_after):
                row.enabled = False
        session.commit()


def record_source_test(
    source_type: str,
    url_id: int,
    ok: bool,
    error: str = "",
    database_url: Optional[str] = None,
) -> None:
    """记一次**主动测试**的结果：累加 `test_count`，成功再累加 `test_ok_count`。

    和 `record_source_result` 分开，因为两者语义不同：

    - 那个记的是用户真实搜索时顺带的结果，所以成功要把 `fail_count` **清零**
      （站点刚才还活着，之前的失败不该继续压着它）。
    - 这个是管理端批量测出来的样本，**只累加、不清零** —— 测 100 次成功 10 次就
      该是 10/100，中间某次成功把前面 90 次失败抹掉的话，这个比率就没有意义了。

    成功时顺带更新 `last_ok_at`（它确实刚跑通过），但失败时**不碰** `fail_count`，
    免得一轮批量测试把所有源的实跑失败计数集体拉高、搅乱另一套信号。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.execute(
            select(ReaderSourcePref)
            .options(defer(ReaderSourcePref.source_json))
            .where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.url_id == int(url_id),
            )
        ).scalar_one_or_none()
        if row is None:
            row = ReaderSourcePref(source_type=source_type, url_id=int(url_id))
            session.add(row)
        row.test_count = int(row.test_count or 0) + 1
        row.last_test_at = utcnow()
        row.last_test_ok = ok
        if ok:
            row.test_ok_count = int(row.test_ok_count or 0) + 1
            row.last_ok_at = row.last_test_at
            row.last_error = None
        else:
            row.last_error = (error or "")[:1024] or None
        session.commit()


def reset_source_tests(
    source_type: str,
    url_id: Optional[int] = None,
    database_url: Optional[str] = None,
) -> int:
    """清空测试计数。`url_id` 为空就清整个类型。

    需要它是因为成功率是**累计**的：源站换了域名、规则修好了之后，旧的失败样本
    会一直压着它排不上来。清零相当于「重新认识这个源」。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = (
            update(ReaderSourcePref)
            .where(ReaderSourcePref.source_type == source_type)
            .values(test_count=0, test_ok_count=0, last_test_at=None, last_test_ok=None)
        )
        if url_id is not None:
            stmt = stmt.where(ReaderSourcePref.url_id == int(url_id))
        result = session.execute(stmt)
        session.commit()
        return int(result.rowcount or 0)


# ------------------------------------------------------------------ 书架


#: 写进 `UPDATE ... SET updated_at = reader_shelf.updated_at`，等于不动这一列。
#:
#: 需要它是因为 `updated_at` 带 `onupdate=utcnow`：只要这一列没出现在 SET 子句里，
#: SQLAlchemy 就会替你填上当前时间。而 `updated_at` 排序着整个书架（最近在读的在
#: 前），所以「移动分组」和「后台检查更新」这两类操作都不能碰它 —— 跑一次全量检查
#: 就会把书架顺序打乱成「按检查顺序排」，而那个顺序对用户毫无意义。
#: 显式给值（哪怕给的是它自己）就能压掉 `onupdate`。
_PRESERVE_UPDATED_AT = ReaderShelfBook.updated_at


def list_shelf(
    user_id: int = LOCAL_USER_ID,
    group: Optional[str] = None,
    database_url: Optional[str] = None,
) -> List[ReaderShelfBook]:
    """某个人的书架，最近读过的排前面。

    `group=None` 是整个书架；`group=""` 是**只要未分组的那些**。两者必须分开 ——
    「未分组」是一个真实的分组视图，不是「不筛选」。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = select(ReaderShelfBook).where(ReaderShelfBook.user_id == int(user_id))
        if group is not None:
            stmt = stmt.where(ReaderShelfBook.group == group)
        stmt = stmt.order_by(ReaderShelfBook.updated_at.desc())
        return list(session.execute(stmt).scalars().all())


def list_shelf_groups(
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """这个人用过的分组和各组书数，未分组（空串）排最后。

    分组没有自己的表，所以「有哪些分组」就是书架上出现过哪些值 —— 代价是空分组
    留不住（最后一本书移走，组就没了）。这是故意的：分组是个标签，不是个容器，
    用户不需要先建组再往里放书。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        rows = session.execute(
            select(ReaderShelfBook.group, func.count())
            .where(ReaderShelfBook.user_id == int(user_id))
            .group_by(ReaderShelfBook.group)
        ).all()
    return sorted(
        ({"name": row[0] or "", "count": int(row[1])} for row in rows),
        key=lambda item: (item["name"] == "", item["name"]),
    )


def set_shelf_group(
    book_keys: List[str],
    group: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> int:
    """把若干本书移到某个分组，返回真正改到的行数。

    一条 UPDATE 带 `user_id` 条件：界面上的操作本来就是多选后一起移动，而逐本
    改会在中途失败时留下一半搬完的状态。别人书架上的 `book_key` 不在 WHERE 命中
    范围内，所以多传几个也只是没改到，碰不到别人的数据。
    """
    keys = [key for key in book_keys if key]
    if not keys:
        return 0
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        result = session.execute(
            update(ReaderShelfBook)
            .where(
                ReaderShelfBook.user_id == int(user_id),
                ReaderShelfBook.book_key.in_(keys),
            )
            .values(group=group or "", updated_at=_PRESERVE_UPDATED_AT)
        )
        session.commit()
        return int(result.rowcount or 0)


def rename_shelf_group(
    old: str,
    new: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> int:
    """改名，返回搬动的行数。`new=""` 就是解散这个分组（书留着，只是回到未分组）。

    没有「删除分组」这个操作 —— 删掉一个标签不该删掉书。
    """
    if not old:
        #  "" 不是一个分组名，是「未分组」这个状态。给它改名等于把所有没分组的书
        #  一起塞进某个组，那不是用户点「重命名」时想要的。
        return 0
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        result = session.execute(
            update(ReaderShelfBook)
            .where(
                ReaderShelfBook.user_id == int(user_id),
                ReaderShelfBook.group == old,
            )
            .values(group=new or "", updated_at=_PRESERVE_UPDATED_AT)
        )
        session.commit()
        return int(result.rowcount or 0)


def record_update_check(
    book_key: str,
    user_id: int = LOCAL_USER_ID,
    chapter_count: int = 0,
    last_chapter: str = "",
    error: str = "",
    database_url: Optional[str] = None,
) -> bool:
    """记一次「检查更新」的结果。返回书是否还在架上。

    失败时**保留**上一次数到的章节数：清零会让未读角标凭空消失，看起来像「更新
    没了」而不是「这次没查到」。所以只写 `last_check_error`，界面自己决定要不要
    提示。
    """
    values: Dict[str, Any] = {
        "last_checked_at": utcnow(),
        "last_check_error": error or None,
        "updated_at": _PRESERVE_UPDATED_AT,
    }
    if not error:
        values["chapter_count"] = max(0, int(chapter_count))
        if last_chapter:
            values["last_chapter"] = last_chapter
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        result = session.execute(
            update(ReaderShelfBook)
            .where(
                ReaderShelfBook.user_id == int(user_id),
                ReaderShelfBook.book_key == book_key,
            )
            .values(**values)
        )
        session.commit()
        return bool(result.rowcount)


def get_shelf_book(
    book_key: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> Optional[ReaderShelfBook]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return session.get(ReaderShelfBook, (int(user_id), book_key))


def upsert_shelf_book(
    payload: Dict[str, Any],
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> str:
    """加书入架 / 更新书架条目，返回 `book_key`。

    调用方可以不给 `book_key`，由书名+作者算出来 —— 前端拿到的搜索结果里本来就
    只有这两样。`user_id` 由调用方给，**不从 payload 里取** —— payload 来自 HTTP
    请求体，让它能指定 user_id 等于让任何人往别人书架里塞书。
    """
    book_key = payload.get("book_key") or compute_book_key(
        str(payload.get("name") or ""), str(payload.get("author") or "")
    )
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderShelfBook, (int(user_id), book_key))
        if row is None:
            row = ReaderShelfBook(user_id=int(user_id), book_key=book_key)
            session.add(row)
        for field, value in payload.items():
            if field in ("book_key", "user_id"):
                continue
            if hasattr(row, field) and value is not None:
                setattr(row, field, value)
        row.updated_at = utcnow()
        session.commit()
    return book_key


def remove_shelf_book(
    book_key: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> bool:
    """下架。连带清掉**这个人的**进度。

    章节缓存只在没有别人也把这本书放在架上时才清 —— 缓存是全局共享的，无条件清掉
    会顺手废掉另一个人已经下载好的章节。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderShelfBook, (int(user_id), book_key))
        if row is None:
            return False
        session.delete(row)
        session.execute(
            delete(ReaderProgress).where(
                ReaderProgress.user_id == int(user_id),
                ReaderProgress.book_key == book_key,
            )
        )
        session.flush()
        others = session.execute(
            select(func.count())
            .select_from(ReaderShelfBook)
            .where(ReaderShelfBook.book_key == book_key)
        ).scalar_one()
        if not others:
            session.execute(
                delete(ReaderChapterCache).where(ReaderChapterCache.book_key == book_key)
            )
        session.commit()
        return True


# ------------------------------------------------------------------ 进度


def get_progress(
    book_key: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> Optional[ReaderProgress]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return session.get(ReaderProgress, (int(user_id), book_key))


def get_progress_map(
    book_keys: List[str],
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> Dict[str, ReaderProgress]:
    """批量取某个用户多本书的阅读进度，消除书架列表的 N+1 查询。"""
    unique = [key for key in dict.fromkeys(book_keys) if key]
    if not unique:
        return {}
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = select(ReaderProgress).where(
            ReaderProgress.user_id == int(user_id),
            ReaderProgress.book_key.in_(unique),
        )
        return {row.book_key: row for row in session.execute(stmt).scalars().all()}


def save_progress(
    book_key: str,
    chapter_index: int,
    chapter_url: str = "",
    chapter_name: str = "",
    char_offset: int = 0,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> None:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderProgress, (int(user_id), book_key))
        if row is None:
            row = ReaderProgress(user_id=int(user_id), book_key=book_key)
            session.add(row)
        row.chapter_index = int(chapter_index)
        row.chapter_url = chapter_url or ""
        row.chapter_name = chapter_name or ""
        row.char_offset = max(0, int(char_offset))
        row.updated_at = utcnow()
        #  书架上的 updated_at 跟着动，书架排序才会把在读的书顶上去
        book = session.get(ReaderShelfBook, (int(user_id), book_key))
        if book is not None:
            book.updated_at = row.updated_at
        session.commit()


# ------------------------------------------------------------------ 章节缓存


def get_cached_chapter(
    book_key: str,
    chapter_index: int,
    database_url: Optional[str] = None,
) -> Optional[ReaderChapterCache]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return session.get(ReaderChapterCache, (book_key, int(chapter_index)))


def save_cached_chapter(
    book_key: str,
    chapter_index: int,
    chapter_url: str,
    title: str,
    content: str,
    database_url: Optional[str] = None,
) -> None:
    """写章节缓存。空正文不写 —— 把一次失败的抓取缓存下来等于永久坏掉这一章。"""
    if not (content or "").strip():
        return
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderChapterCache, (book_key, int(chapter_index)))
        if row is None:
            row = ReaderChapterCache(book_key=book_key, chapter_index=int(chapter_index))
            session.add(row)
        row.chapter_url = chapter_url or ""
        row.title = title or ""
        row.content = content
        session.commit()


def list_cached_chapter_indexes(
    book_key: str,
    database_url: Optional[str] = None,
) -> List[int]:
    """已缓存的章节序号。前端据此画「已下载」标记，不必逐章问。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = (
            select(ReaderChapterCache.chapter_index)
            .where(ReaderChapterCache.book_key == book_key)
            .order_by(ReaderChapterCache.chapter_index)
        )
        return [int(value) for value in session.execute(stmt).scalars().all()]


def clear_chapter_cache(book_key: str, database_url: Optional[str] = None) -> int:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        result = session.execute(
            delete(ReaderChapterCache).where(ReaderChapterCache.book_key == book_key)
        )
        session.commit()
        return int(result.rowcount or 0)


# ------------------------------------------------------------------ 订阅源


def compute_sub_id(kind: str, identifier: str) -> str:
    """订阅的稳定标识。

    由 `(kind, 来源标识)` 算出来而不是自增：同一个人重复订同一个源应当是幂等的，
    而自增主键会让它变成两条。两个人订同一个源会得到同一个 `sub_id`，所以表的
    主键必须是 `(user_id, sub_id)`。
    """
    normalized = f"{(kind or '').strip()}\n{(identifier or '').strip()}"
    if not (identifier or "").strip():
        raise ValueError("identifier is required")
    return hashlib.md5(normalized.encode("utf-8")).hexdigest()


def compute_article_key(link: str) -> str:
    """`md5(link)`。feed 的 guid 五花八门，链接是唯一普遍可用的稳定标识。"""
    normalized = (link or "").strip()
    if not normalized:
        raise ValueError("link is required")
    return hashlib.md5(normalized.encode("utf-8")).hexdigest()


def list_subscriptions(
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> List[ReaderRssSubscription]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = (
            select(ReaderRssSubscription)
            .where(ReaderRssSubscription.user_id == int(user_id))
            .order_by(ReaderRssSubscription.created_at.asc())
        )
        return list(session.execute(stmt).scalars().all())


def get_subscription(
    sub_id: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> Optional[ReaderRssSubscription]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return session.get(ReaderRssSubscription, (int(user_id), sub_id))


def upsert_subscription(
    payload: Dict[str, Any],
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> str:
    """订阅 / 更新订阅，返回 `sub_id`。重复订阅同一个源是幂等的。

    `user_id` 由调用方给，不从 payload 取 —— 同 `upsert_shelf_book` 的理由。
    """
    kind = str(payload.get("kind") or "feed")
    identifier = (
        str(payload.get("url_id") or "") if kind == "legado" else str(payload.get("feed_url") or "")
    )
    sub_id = payload.get("sub_id") or compute_sub_id(kind, identifier)
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderRssSubscription, (int(user_id), sub_id))
        if row is None:
            row = ReaderRssSubscription(user_id=int(user_id), sub_id=sub_id, kind=kind)
            session.add(row)
        for field_name, value in payload.items():
            if field_name in ("sub_id", "user_id"):
                continue
            if hasattr(row, field_name) and value is not None:
                setattr(row, field_name, value)
        row.updated_at = utcnow()
        session.commit()
    return sub_id


def remove_subscription(
    sub_id: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> bool:
    """退订。连带清掉这个人在这个订阅下的全部文章状态。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderRssSubscription, (int(user_id), sub_id))
        if row is None:
            return False
        session.delete(row)
        session.execute(
            delete(ReaderRssArticleState).where(
                ReaderRssArticleState.user_id == int(user_id),
                ReaderRssArticleState.sub_id == sub_id,
            )
        )
        session.commit()
        return True


def record_subscription_fetch(
    sub_id: str,
    user_id: int = LOCAL_USER_ID,
    error: str = "",
    database_url: Optional[str] = None,
) -> None:
    """记一次抓取结果。成功清掉上次的错误，失败留下原因给界面显示。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderRssSubscription, (int(user_id), sub_id))
        if row is None:
            return
        row.last_fetched_at = utcnow()
        row.last_error = (error or "")[:1024] or None
        session.commit()


def get_article_states(
    sub_id: str,
    article_keys: List[str],
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> Dict[str, ReaderRssArticleState]:
    """批量取状态，按 `article_key` 索引。

    批量而不是逐条：一页文章二十条，逐条查会是二十次往返。
    """
    if not article_keys:
        return {}
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = select(ReaderRssArticleState).where(
            ReaderRssArticleState.user_id == int(user_id),
            ReaderRssArticleState.sub_id == sub_id,
            ReaderRssArticleState.article_key.in_(list(article_keys)),
        )
        return {row.article_key: row for row in session.execute(stmt).scalars().all()}


def set_article_state(
    sub_id: str,
    article_key: str,
    user_id: int = LOCAL_USER_ID,
    read: Optional[bool] = None,
    favorited: Optional[bool] = None,
    meta: Optional[Dict[str, str]] = None,
    database_url: Optional[str] = None,
) -> None:
    """标已读 / 收藏。`read` 与 `favorited` 给 `None` 表示不动那一项。

    `meta`（标题/链接/时间/配图）在建行时写一份，之后不覆盖 —— 收藏列表要能脱离
    原始列表单独渲染，而文章翻过几页之后原列表就拿不到这些字段了。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderRssArticleState, (int(user_id), sub_id, article_key))
        if row is None:
            row = ReaderRssArticleState(
                user_id=int(user_id), sub_id=sub_id, article_key=article_key
            )
            for name, value in (meta or {}).items():
                if hasattr(row, name) and value is not None:
                    setattr(row, name, value)
            session.add(row)
        if read is not None:
            row.read = bool(read)
        if favorited is not None:
            row.favorited = bool(favorited)
        row.updated_at = utcnow()
        session.commit()


def mark_all_read(
    sub_id: str,
    article_keys: List[str],
    user_id: int = LOCAL_USER_ID,
    metas: Optional[Dict[str, Dict[str, str]]] = None,
    database_url: Optional[str] = None,
) -> int:
    """把给定的一批文章全标已读，返回实际改动的条数。

    要调用方把 `article_keys` 传进来，而不是「这个订阅下的全部」：服务端并不
    知道这个订阅一共有哪些文章 —— 状态表里只有被交互过的那些。界面上「全部
    已读」的语义本来也是「当前列出来的这些」。
    """
    if not article_keys:
        return 0
    session_factory = get_session_factory(database_url)
    changed = 0
    with session_factory() as session:
        existing = {
            row.article_key: row
            for row in session.execute(
                select(ReaderRssArticleState).where(
                    ReaderRssArticleState.user_id == int(user_id),
                    ReaderRssArticleState.sub_id == sub_id,
                    ReaderRssArticleState.article_key.in_(list(article_keys)),
                )
            )
            .scalars()
            .all()
        }
        for key in article_keys:
            row = existing.get(key)
            if row is None:
                row = ReaderRssArticleState(
                    user_id=int(user_id), sub_id=sub_id, article_key=key, read=True
                )
                for name, value in ((metas or {}).get(key) or {}).items():
                    if hasattr(row, name) and value is not None:
                        setattr(row, name, value)
                session.add(row)
                changed += 1
            elif not row.read:
                row.read = True
                row.updated_at = utcnow()
                changed += 1
        session.commit()
    return changed


def count_read(
    sub_id: str,
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> int:
    """这个订阅下已读了多少篇。

    注意**没有**「未读数」—— 服务端不知道一个订阅总共有多少篇文章（不缓存列表），
    所以未读数只能由前端用「本页条数 - 本页已读数」算，算的是当前这一页。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return int(
            session.execute(
                select(func.count())
                .select_from(ReaderRssArticleState)
                .where(
                    ReaderRssArticleState.user_id == int(user_id),
                    ReaderRssArticleState.sub_id == sub_id,
                    ReaderRssArticleState.read.is_(True),
                )
            ).scalar_one()
        )


def count_read_by_subscriptions(
    user_id: int = LOCAL_USER_ID,
    database_url: Optional[str] = None,
) -> Dict[str, int]:
    """单条 GROUP BY 查询该用户所有订阅的已读数，消除订阅列表 N+1 查询。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        rows = session.execute(
            select(ReaderRssArticleState.sub_id, func.count())
            .where(
                ReaderRssArticleState.user_id == int(user_id),
                ReaderRssArticleState.read.is_(True),
            )
            .group_by(ReaderRssArticleState.sub_id)
        ).all()
        return {str(sub_id): int(cnt or 0) for sub_id, cnt in rows}


def list_favorites(
    user_id: int = LOCAL_USER_ID,
    sub_id: Optional[str] = None,
    database_url: Optional[str] = None,
) -> List[ReaderRssArticleState]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = select(ReaderRssArticleState).where(
            ReaderRssArticleState.user_id == int(user_id),
            ReaderRssArticleState.favorited.is_(True),
        )
        if sub_id:
            stmt = stmt.where(ReaderRssArticleState.sub_id == sub_id)
        stmt = stmt.order_by(ReaderRssArticleState.updated_at.desc())
        return list(session.execute(stmt).scalars().all())


def list_history(
    user_id: int = LOCAL_USER_ID,
    limit: int = 100,
    database_url: Optional[str] = None,
) -> List[ReaderRssArticleState]:
    """读过的文章，最近读的在前。

    就是 `read=True` 的状态行按 `updated_at` 倒排 —— 已读状态本来就落库，
    「阅读历史」不需要新表。标题为空的行跳过：那是「全部已读」批量标上去、没带
    快照的，列表里显示不出东西。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = (
            select(ReaderRssArticleState)
            .where(
                ReaderRssArticleState.user_id == int(user_id),
                ReaderRssArticleState.read.is_(True),
                ReaderRssArticleState.title != "",
            )
            .order_by(ReaderRssArticleState.updated_at.desc())
            .limit(int(limit))
        )
        return list(session.execute(stmt).scalars().all())


# ------------------------------------------------------------------ 候选版本与合并


def upsert_source_candidates(
    records: List[Dict[str, Any]],
    database_url: Optional[str] = None,
) -> Dict[str, Any]:
    """按 `(source_type, url_id, semantic_md5)` 去重写入候选版本。

    已存在的同指纹候选不会重复插入（L0 语义去重），仅在需要时提升 status（如标记为 promoted）。
    已被主源吸收归档（`merged`）或人工拒绝（`rejected`）的历史指纹不会被误复活为空壳 `promoted`。
    """
    if not records:
        return {"inserted": 0, "deduplicated": 0, "inserted_url_ids": []}
    # 批内先按唯一键去重，防止同一批内两条同指纹互相撞唯一索引
    deduped_batch: dict[tuple[str, int, str], dict[str, Any]] = {}
    for payload in records:
        key = (
            str(payload["source_type"]),
            int(payload["url_id"]),
            str(payload["semantic_md5"]),
        )
        prev = deduped_batch.get(key)
        if prev is None or payload.get("status") == "promoted":
            deduped_batch[key] = payload

    inserted = 0
    deduplicated = len(records) - len(deduped_batch)
    inserted_url_ids: set[int] = set()
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        types = {k[0] for k in deduped_batch}
        url_ids = {k[1] for k in deduped_batch}
        md5s = {k[2] for k in deduped_batch}
        existing: dict[tuple[str, int, str], ReaderSourceCandidate] = {}
        # 分批查已有指纹，避免 SQLite IN 参数超限
        md5_list = list(md5s)
        for start in range(0, len(md5_list), 500):
            chunk = md5_list[start : start + 500]
            for row in session.execute(
                select(ReaderSourceCandidate)
                .options(defer(ReaderSourceCandidate.source_json))
                .where(
                    ReaderSourceCandidate.source_type.in_(types),
                    ReaderSourceCandidate.url_id.in_(url_ids),
                    ReaderSourceCandidate.semantic_md5.in_(chunk),
                )
            ).scalars():
                existing[(row.source_type, int(row.url_id), row.semantic_md5)] = row

        now = utcnow()
        new_rows: list[dict[str, Any]] = []
        for key, payload in deduped_batch.items():
            row = existing.get(key)
            if row is not None:
                deduplicated += 1
                # 已归档淘汰（merged，source_json 为空壳 {}）或人工拒绝（rejected）的记录绝不误复活为 promoted
                if row.status in ("merged", "rejected"):
                    continue
                if payload.get("status") == "promoted" and row.status != "promoted":
                    row.status = "promoted"
                if payload.get("origin_label") and not row.origin_label:
                    row.origin_label = sanitize_json_value(str(payload["origin_label"]))[:255]
                continue
            new_rows.append(
                {
                    "source_type": key[0],
                    "url_id": key[1],
                    "semantic_md5": key[2],
                    "name": sanitize_json_value(str(payload.get("name") or ""))[:255],
                    "origin_label": sanitize_json_value(str(payload.get("origin_label") or ""))[
                        :255
                    ],
                    "source_json": sanitize_json_value(payload["source_json"]),
                    "is_complete": bool(payload.get("is_complete", False)),
                    "needs_js": bool(payload.get("needs_js", False)),
                    "has_explore": bool(payload.get("has_explore", False)),
                    "quality_score": int(payload.get("quality_score", 0)),
                    "status": str(payload.get("status") or "pending"),
                    "is_delta": False,
                    "created_at": now,
                    "updated_at": now,
                }
            )
            inserted += 1
            inserted_url_ids.add(key[1])
        # Core 批量 INSERT（单次 executemany，避免逐行 ORM INSERT RETURNING 的远端 RTT 风暴）
        for start in range(0, len(new_rows), 200):
            session.execute(insert(ReaderSourceCandidate), new_rows[start : start + 200])
        session.commit()
    return {
        "inserted": inserted,
        "deduplicated": deduplicated,
        "inserted_url_ids": sorted(inserted_url_ids),
    }


def list_source_candidates(
    source_type: str,
    url_id: int,
    include_rejected: bool = True,
    *,
    load_json: bool = True,
    database_url: Optional[str] = None,
) -> List[ReaderSourceCandidate]:
    """列出某一个 `url_id` 下的全部候选版本：生效版优先 → 探测通过优先 → 质量分优先。

    `load_json=False` 时延迟加载 `source_json`，避免拉取多候选大站数 MB JSON。
    """
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = select(ReaderSourceCandidate).where(
            ReaderSourceCandidate.source_type == source_type,
            ReaderSourceCandidate.url_id == int(url_id),
        )
        if not load_json:
            stmt = stmt.options(defer(ReaderSourceCandidate.source_json))
        if not include_rejected:
            stmt = stmt.where(ReaderSourceCandidate.status.notin_(("rejected", "merged")))
        promoted_rank = case((ReaderSourceCandidate.status == "promoted", 0), else_=1)
        probe_rank = case(
            (ReaderSourceCandidate.probe_ok.is_(True), 0),
            (ReaderSourceCandidate.probe_ok.is_(None), 1),
            else_=2,
        )
        stmt = stmt.order_by(
            promoted_rank,
            probe_rank,
            ReaderSourceCandidate.probe_elapsed_ms.asc(),
            ReaderSourceCandidate.quality_score.desc(),
            ReaderSourceCandidate.id.desc(),
        )
        return list(session.execute(stmt).scalars().all())


def get_source_candidate(
    candidate_id: int,
    database_url: Optional[str] = None,
) -> Optional[ReaderSourceCandidate]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        return session.get(ReaderSourceCandidate, int(candidate_id))


def record_candidate_probe(
    candidate_id: int,
    *,
    ok: bool,
    stage: str,
    elapsed_ms: int,
    summary: str = "",
    error: str = "",
    database_url: Optional[str] = None,
) -> Optional[ReaderSourceCandidate]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.execute(
            select(ReaderSourceCandidate)
            .options(defer(ReaderSourceCandidate.source_json))
            .where(ReaderSourceCandidate.id == int(candidate_id))
        ).scalar_one_or_none()
        if row is None:
            return None
        row.probe_ok = bool(ok)
        row.probe_stage = (stage or "")[:32]
        row.probe_elapsed_ms = max(0, int(elapsed_ms))
        row.probe_summary = (summary or "")[:512]
        row.probe_error = (error or "")[:1024]
        row.probed_at = utcnow()
        session.commit()
        return row


def set_candidate_status(
    candidate_id: int,
    status: str,
    database_url: Optional[str] = None,
) -> Optional[ReaderSourceCandidate]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.execute(
            select(ReaderSourceCandidate)
            .options(defer(ReaderSourceCandidate.source_json))
            .where(ReaderSourceCandidate.id == int(candidate_id))
        ).scalar_one_or_none()
        if row is None:
            return None
        row.status = status
        session.commit()
        return row


def set_source_manual_lock(
    source_type: str,
    url_id: int,
    locked: bool,
    database_url: Optional[str] = None,
) -> Optional[ReaderSourcePref]:
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.execute(
            select(ReaderSourcePref)
            .options(defer(ReaderSourcePref.source_json))
            .where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.url_id == int(url_id),
            )
        ).scalar_one_or_none()
        if row is None:
            return None
        row.manual_locked = bool(locked)
        session.commit()
        return row


def promote_source_rules(
    source_type: str,
    url_id: int,
    rules: Dict[str, Any],
    *,
    name: str,
    is_complete: bool,
    needs_js: bool,
    has_explore: bool,
    quality_score: int,
    semantic_md5: str,
    origin_label: str = "manual",
    lock: Optional[bool] = None,
    enable: bool = True,
    previous_md5: Optional[str] = None,
    previous_quality: int = 0,
    database_url: Optional[str] = None,
) -> tuple[ReaderSourcePref, ReaderSourceCandidate]:
    """将指定规则晋升为 `reader_source_prefs` 的当前生效版本，并保留历史候选以便回滚。"""
    rules = sanitize_json_value(rules)
    name = sanitize_json_value(name or "")
    origin_label = sanitize_json_value(origin_label or "manual")
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        pref = session.get(ReaderSourcePref, (source_type, int(url_id)))
        if pref is None:
            pref = ReaderSourcePref(source_type=source_type, url_id=int(url_id))
            session.add(pref)
        elif pref.source_json is not None and previous_md5:
            # 晋升前把旧生效版本留痕到候选表，保证 100% 可回滚
            prev_existing = session.scalar(
                select(ReaderSourceCandidate).where(
                    ReaderSourceCandidate.source_type == source_type,
                    ReaderSourceCandidate.url_id == int(url_id),
                    ReaderSourceCandidate.semantic_md5 == previous_md5,
                )
            )
            if prev_existing is None:
                session.add(
                    ReaderSourceCandidate(
                        source_type=source_type,
                        url_id=int(url_id),
                        semantic_md5=previous_md5,
                        name=sanitize_json_value(pref.name or "")[:255],
                        origin_label="snapshot:previous",
                        source_json=sanitize_json_value(pref.source_json),
                        is_complete=bool(pref.is_complete),
                        needs_js=bool(pref.needs_js),
                        has_explore=bool(pref.has_explore),
                        quality_score=int(previous_quality),
                        status="pending",
                    )
                )

        # 原先标着 promoted 的退回 pending
        session.execute(
            update(ReaderSourceCandidate)
            .where(
                ReaderSourceCandidate.source_type == source_type,
                ReaderSourceCandidate.url_id == int(url_id),
                ReaderSourceCandidate.status == "promoted",
            )
            .values(status="pending")
        )

        # 查找或插入新晋升的候选行
        cand = session.scalar(
            select(ReaderSourceCandidate).where(
                ReaderSourceCandidate.source_type == source_type,
                ReaderSourceCandidate.url_id == int(url_id),
                ReaderSourceCandidate.semantic_md5 == semantic_md5,
            )
        )
        if cand is None:
            cand = ReaderSourceCandidate(
                source_type=source_type,
                url_id=int(url_id),
                semantic_md5=semantic_md5,
                name=(name or "")[:255],
                origin_label=origin_label[:255],
                source_json=rules,
                is_complete=bool(is_complete),
                needs_js=bool(needs_js),
                has_explore=bool(has_explore),
                quality_score=int(quality_score),
                status="promoted",
            )
            session.add(cand)
        else:
            cand.source_json = rules
            cand.name = (name or "")[:255]
            cand.is_complete = bool(is_complete)
            cand.needs_js = bool(needs_js)
            cand.has_explore = bool(has_explore)
            cand.quality_score = int(quality_score)
            cand.status = "promoted"

        pref.name = (name or "")[:255]
        pref.source_json = rules
        pref.is_complete = bool(is_complete)
        pref.needs_js = bool(needs_js)
        pref.has_explore = bool(has_explore)
        if enable and pref.enabled_override is None:
            pref.enabled = True
        if lock is not None:
            pref.manual_locked = bool(lock)
        pref.fail_count = 0
        pref.last_error = None
        session.commit()
        session.refresh(pref)
        session.refresh(cand)
        return pref, cand


def get_source_master(
    source_type: str,
    url_id: int,
    *,
    load_json: bool = True,
    database_url: Optional[str] = None,
) -> Optional[ReaderSourceMaster]:
    """读取站点主源底图；`load_json=False` 时延迟加载 `master_json`。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        stmt = select(ReaderSourceMaster).where(
            ReaderSourceMaster.source_type == source_type,
            ReaderSourceMaster.url_id == int(url_id),
        )
        if not load_json:
            stmt = stmt.options(defer(ReaderSourceMaster.master_json))
        return session.scalar(stmt)


def get_source_master_summary(
    source_type: str,
    url_id: int,
    *,
    preview_len: int = 160,
    database_url: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """轻量读取站点主源元数据、体积及字段截断预览，不把完整 `master_json` 拖过公网。"""
    explore_key = "exploreUrl" if source_type == "book" else "sortUrl"
    uid = int(url_id)
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        dialect = session.bind.dialect.name if session.bind is not None else ""
        if dialect == "postgresql":
            meta = session.execute(
                text("""
                    SELECT consolidated_fields,
                           source_count,
                           updated_at,
                           octet_length(coalesce(master_json::text, ''))::integer AS master_bytes,
                           octet_length(coalesce(master_json->>:exp_key, ''))::integer AS explore_bytes
                    FROM reader_source_masters
                    WHERE source_type = :st AND url_id = :uid
                """),
                {"st": source_type, "uid": uid, "exp_key": explore_key},
            ).first()
            if meta is None:
                return None
            previews: Dict[str, str] = {}
            for key, preview, full_len in session.execute(
                text("""
                    SELECT e.key,
                           CASE
                               WHEN jsonb_typeof(e.value) = 'string' THEN left(e.value #>> '{}', :plen)
                               ELSE left(e.value::text, :plen)
                           END AS preview,
                           CASE
                               WHEN jsonb_typeof(e.value) = 'string' THEN char_length(e.value #>> '{}')
                               ELSE char_length(e.value::text)
                           END::integer AS full_len
                    FROM reader_source_masters m,
                         LATERAL jsonb_each(m.master_json::jsonb) AS e(key, value)
                    WHERE m.source_type = :st AND m.url_id = :uid
                """),
                {"st": source_type, "uid": uid, "plen": int(preview_len)},
            ).all():
                val = str(preview or "").strip()
                if int(full_len or 0) > int(preview_len):
                    val = f"{val}…"
                previews[str(key)] = val
            return {
                "consolidated_fields": list(meta[0] or []),
                "source_count": int(meta[1] or 0),
                "updated_at": meta[2],
                "master_bytes": int(meta[3] or 0),
                "explore_bytes": int(meta[4] or 0),
                "field_previews": previews,
            }

        row = session.get(ReaderSourceMaster, (source_type, uid))
        if row is None:
            return None
        mj = row.master_json if isinstance(row.master_json, dict) else {}
        return {
            "consolidated_fields": list(row.consolidated_fields or []),
            "source_count": int(row.source_count or 0),
            "updated_at": row.updated_at,
            "master_bytes": len(
                json.dumps(mj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            ),
            "explore_bytes": len(str(mj.get(explore_key) or "").encode("utf-8")),
            "field_previews": {
                str(k): _format_preview_value(v, max_len=preview_len)
                for k, v in mj.items()
                if v not in (None, "", {}, [])
            },
        }


def upsert_source_master(
    source_type: str,
    url_id: int,
    master_json: Dict[str, Any],
    *,
    consolidated_fields: List[str],
    source_count: int = 0,
    database_url: Optional[str] = None,
) -> ReaderSourceMaster:
    """写入或更新站点主源底图。"""
    clean_master = sanitize_json_value(master_json)
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        row = session.get(ReaderSourceMaster, (source_type, int(url_id)))
        if row is None:
            row = ReaderSourceMaster(
                source_type=source_type,
                url_id=int(url_id),
                master_json=clean_master,
                consolidated_fields=list(consolidated_fields),
                source_count=int(source_count),
            )
            session.add(row)
        else:
            row.master_json = clean_master
            row.consolidated_fields = list(consolidated_fields)
            row.source_count = int(source_count)
        session.commit()
        session.refresh(row)
        return row


def summarize_merge_queue(
    source_type: str,
    database_url: Optional[str] = None,
) -> Dict[str, int]:
    """统计合并中心顶部概览指标（单次 SQL 往返完成全部 4 项计数）。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        per_site = (
            select(
                ReaderSourceCandidate.url_id.label("url_id"),
                func.count(ReaderSourceCandidate.id).label("total_cnt"),
                func.sum(case((ReaderSourceCandidate.status == "pending", 1), else_=0)).label(
                    "pending_cnt"
                ),
            )
            .where(
                ReaderSourceCandidate.source_type == source_type,
                ReaderSourceCandidate.status.notin_(("rejected", "merged")),
            )
            .group_by(ReaderSourceCandidate.url_id)
            .subquery()
        )
        locked_scalar = (
            select(func.count(ReaderSourcePref.url_id))
            .where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.manual_locked.is_(True),
            )
            .scalar_subquery()
        )
        row = session.execute(
            select(
                func.count().label("total_sites"),
                func.coalesce(
                    func.sum(
                        case(
                            ((per_site.c.total_cnt >= 2) & (per_site.c.pending_cnt >= 1), 1),
                            else_=0,
                        )
                    ),
                    0,
                ).label("conflict_sites"),
                func.coalesce(func.sum(per_site.c.pending_cnt), 0).label("pending_candidates"),
                locked_scalar.label("locked_sites"),
            ).select_from(per_site)
        ).one()
        return {
            "total_sites": int(row.total_sites or 0),
            "conflict_sites": int(row.conflict_sites or 0),
            "pending_candidates": int(row.pending_candidates or 0),
            "locked_sites": int(row.locked_sites or 0),
        }


def query_merge_queue(
    source_type: str,
    *,
    q: str = "",
    only_conflicts: bool = True,
    limit: int = 50,
    offset: int = 0,
    database_url: Optional[str] = None,
) -> tuple[List[Dict[str, Any]], int]:
    """分页查询合并队列：默认只列出存在 `>= 2` 个非忽略候选且有 `pending` 待处理的冲突站点。"""
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        per_site = (
            select(
                ReaderSourceCandidate.url_id.label("url_id"),
                func.count(ReaderSourceCandidate.id).label("candidate_count"),
                func.sum(case((ReaderSourceCandidate.status == "pending", 1), else_=0)).label(
                    "pending_count"
                ),
                func.sum(case((ReaderSourceCandidate.probe_ok.is_(True), 1), else_=0)).label(
                    "probed_ok_count"
                ),
                func.max(ReaderSourceCandidate.updated_at).label("latest_at"),
            )
            .where(
                ReaderSourceCandidate.source_type == source_type,
                ReaderSourceCandidate.status.notin_(("rejected", "merged")),
            )
            .group_by(ReaderSourceCandidate.url_id)
            .subquery()
        )
        url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
        dialect = session.bind.dialect.name if session.bind is not None else ""
        if dialect == "postgresql":
            pref_url_col = func.coalesce(ReaderSourcePref.source_json.op("->>")(url_key), "").label(
                "pref_source_url"
            )
        else:
            pref_url_col = func.coalesce(
                func.json_extract(ReaderSourcePref.source_json, f"$.{url_key}"), ""
            ).label("pref_source_url")

        stmt = (
            select(
                per_site.c.url_id,
                per_site.c.candidate_count,
                per_site.c.pending_count,
                per_site.c.probed_ok_count,
                per_site.c.latest_at,
                ReaderSourcePref,
                pref_url_col,
            )
            .options(defer(ReaderSourcePref.source_json))
            .outerjoin(
                ReaderSourcePref,
                (ReaderSourcePref.source_type == source_type)
                & (ReaderSourcePref.url_id == per_site.c.url_id),
            )
        )
        if only_conflicts:
            stmt = stmt.where(per_site.c.candidate_count >= 2, per_site.c.pending_count >= 1)
        kw = (q or "").strip()
        if kw:
            like = f"%{kw}%"
            stmt = stmt.where(
                ReaderSourcePref.name.ilike(like) | cast(per_site.c.url_id, String).ilike(like)
            )

        count_stmt = select(func.count()).select_from(stmt.subquery())
        total = int(session.scalar(count_stmt) or 0)
        rows = session.execute(
            stmt.order_by(
                per_site.c.pending_count.desc(),
                per_site.c.candidate_count.desc(),
                per_site.c.latest_at.desc(),
            )
            .limit(int(limit))
            .offset(int(offset))
        ).all()

        items: List[Dict[str, Any]] = []
        for url_id, cand_cnt, pending_cnt, ok_cnt, latest_at, pref, pref_source_url in rows:
            items.append(
                {
                    "url_id": int(url_id),
                    "candidate_count": int(cand_cnt or 0),
                    "pending_count": int(pending_cnt or 0),
                    "probed_ok_count": int(ok_cnt or 0),
                    "latest_at": latest_at,
                    "pref": pref,
                    "source_url": str(pref_source_url or ""),
                }
            )
        return items, total


def _sort_diff_keys(keys: set[str], preferred: tuple[str, ...]) -> list[str]:
    ordered = [k for k in preferred if k in keys]
    rest = sorted(k for k in keys if k not in preferred)
    return ordered + rest


def _format_preview_value(value: Any, max_len: int = 160) -> str:
    if value is None or value == "":
        return ""
    if isinstance(value, str):
        text = value.strip()
    else:
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if len(text) > max_len:
        return f"{text[:max_len]}…"
    return text


def compute_merge_queue_diffs(
    source_type: str,
    url_ids: List[int],
    *,
    database_url: Optional[str] = None,
) -> tuple[Dict[int, List[str]], Dict[int, str]]:
    """批量计算合并队列当前页各站点的差异核心字段与备用源 URL。

    PostgreSQL 端直接在数据库内用 `jsonb_each` 完成聚合，只回传几 KB 字段名，
    避免把整页几百条候选数 MB 的 `source_json` 拖过公网。
    """
    from .merge import (
        BOOK_CORE_FIELDS,
        NON_SEMANTIC_FIELDS,
        RSS_CORE_FIELDS,
        compute_candidate_diff,
    )

    ids = [int(uid) for uid in url_ids]
    diffs_by_url: Dict[int, List[str]] = {uid: [] for uid in ids}
    urls_by_url: Dict[int, str] = {}
    if not ids:
        return diffs_by_url, urls_by_url

    preferred = BOOK_CORE_FIELDS if source_type == "book" else RSS_CORE_FIELDS
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        dialect = session.bind.dialect.name if session.bind is not None else ""
        if dialect == "postgresql":
            raw_sets: Dict[int, set[str]] = {uid: set() for uid in ids}
            combined_rows = session.execute(
                text("""
                    WITH active_cands AS (
                        SELECT id, url_id, source_json, source_json::jsonb AS jb
                        FROM reader_source_candidates
                        WHERE source_type = :st
                          AND url_id = ANY(:ids)
                          AND status NOT IN ('rejected', 'merged')
                          AND source_json IS NOT NULL
                    ),
                    site_counts AS (
                        SELECT url_id, count(*) AS total_cnt
                        FROM active_cands
                        GROUP BY url_id
                        HAVING count(*) >= 2
                    ),
                    kv AS (
                        SELECT a.url_id, e.key, e.value
                        FROM active_cands a
                        JOIN site_counts sc ON sc.url_id = a.url_id
                        CROSS JOIN LATERAL jsonb_each(a.jb) AS e(key, value)
                        WHERE NOT (e.key = ANY(:ignored))
                          AND e.value <> 'null'::jsonb
                          AND e.value <> '""'::jsonb
                          AND e.value <> '{}'::jsonb
                          AND e.value <> '[]'::jsonb
                    ),
                    diffs AS (
                        SELECT 'diff'::text AS kind, kv.url_id, kv.key AS col_a, ''::text AS col_b
                        FROM kv
                        JOIN site_counts sc ON sc.url_id = kv.url_id
                        GROUP BY kv.url_id, kv.key, sc.total_cnt
                        HAVING count(*) < sc.total_cnt OR count(DISTINCT kv.value) > 1
                    ),
                    urls AS (
                        SELECT DISTINCT ON (url_id)
                               'url'::text AS kind,
                               url_id,
                               ''::text AS col_a,
                               coalesce(source_json->>:url_key, '') AS col_b
                        FROM active_cands
                        ORDER BY url_id, id DESC
                    )
                    SELECT kind, url_id, col_a, col_b FROM diffs
                    UNION ALL
                    SELECT kind, url_id, col_a, col_b FROM urls
                """),
                {
                    "st": source_type,
                    "ids": ids,
                    "ignored": list(NON_SEMANTIC_FIELDS),
                    "url_key": url_key,
                },
            ).all()
            for kind, uid, col_a, col_b in combined_rows:
                uid_int = int(uid)
                if kind == "diff":
                    raw_sets.setdefault(uid_int, set()).add(str(col_a))
                elif col_b:
                    urls_by_url[uid_int] = str(col_b)
            for uid, keys in raw_sets.items():
                diffs_by_url[uid] = _sort_diff_keys(keys, preferred)
            return diffs_by_url, urls_by_url

        # SQLite 回退路径（本地库极快）
        cands_by_url: Dict[int, list[dict[str, Any]]] = {uid: [] for uid in ids}
        for uid, rules in session.execute(
            select(ReaderSourceCandidate.url_id, ReaderSourceCandidate.source_json).where(
                ReaderSourceCandidate.source_type == source_type,
                ReaderSourceCandidate.url_id.in_(ids),
                ReaderSourceCandidate.status.notin_(("rejected", "merged")),
            )
        ).all():
            if isinstance(rules, dict):
                uid_int = int(uid)
                cands_by_url.setdefault(uid_int, []).append(rules)
                if uid_int not in urls_by_url:
                    val = str(rules.get(url_key) or "").strip()
                    if val:
                        urls_by_url[uid_int] = val
        for uid, rules_list in cands_by_url.items():
            diffs_by_url[uid] = compute_candidate_diff(rules_list, source_type=source_type)
        return diffs_by_url, urls_by_url


def load_merge_site_previews(
    source_type: str,
    url_id: int,
    *,
    preview_len: int = 160,
    database_url: Optional[str] = None,
) -> Dict[str, Any]:
    """轻量加载单个合并站点的差异字段、字段截断预览与各候选字节体积。

    PostgreSQL 端直接在库内裁剪预览（每格最多 `preview_len` 字），
    60+ 候选的大站也只需传输几十 KB，彻底告别数 MB `source_json` 拖慢对比抽屉。
    """
    from .merge import (
        BOOK_CORE_FIELDS,
        NON_SEMANTIC_FIELDS,
        RSS_CORE_FIELDS,
        compute_candidate_diff,
    )

    preferred = BOOK_CORE_FIELDS if source_type == "book" else RSS_CORE_FIELDS
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    explore_key = "exploreUrl" if source_type == "book" else "sortUrl"
    uid = int(url_id)

    previews_by_cand: Dict[int, Dict[str, str]] = {}
    sizes_by_cand: Dict[int, tuple[int, int]] = {}
    fallback_source_url = ""
    diff_fields: List[str] = []

    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        dialect = session.bind.dialect.name if session.bind is not None else ""
        if dialect == "postgresql":
            # 单次往返同时返回：所有候选字节数/源 URL + 活跃候选差异字段的截断预览
            combined_rows = session.execute(
                text("""
                    WITH all_cands AS (
                        SELECT id, status, source_json
                        FROM reader_source_candidates
                        WHERE source_type = :st AND url_id = :uid
                    ),
                    active_cands AS (
                        SELECT id, source_json::jsonb AS jb
                        FROM all_cands
                        WHERE status NOT IN ('rejected', 'merged') AND source_json IS NOT NULL
                    ),
                    tot AS (SELECT count(*) AS total_cnt FROM active_cands),
                    kv AS (
                        SELECT a.id, e.key, e.value
                        FROM active_cands a
                        CROSS JOIN LATERAL jsonb_each(a.jb) AS e(key, value)
                        WHERE NOT (e.key = ANY(:ignored))
                          AND e.value <> 'null'::jsonb
                          AND e.value <> '""'::jsonb
                          AND e.value <> '{}'::jsonb
                          AND e.value <> '[]'::jsonb
                    ),
                    diff_keys AS (
                        SELECT kv.key
                        FROM kv, tot
                        WHERE tot.total_cnt >= 2
                        GROUP BY kv.key, tot.total_cnt
                        HAVING count(*) < tot.total_cnt OR count(DISTINCT kv.value) > 1
                    ),
                    meta_rows AS (
                        SELECT 'meta'::text AS kind,
                               id,
                               coalesce(source_json->>:url_key, '') AS col_key,
                               ''::text AS preview,
                               octet_length(coalesce(source_json::text, ''))::integer AS num_a,
                               octet_length(coalesce(source_json->>:exp_key, ''))::integer AS num_b
                        FROM all_cands
                    ),
                    preview_rows AS (
                        SELECT 'diff'::text AS kind,
                               kv.id,
                               kv.key AS col_key,
                               CASE
                                   WHEN jsonb_typeof(kv.value) = 'string' THEN left(kv.value #>> '{}', :plen)
                                   ELSE left(kv.value::text, :plen)
                               END AS preview,
                               CASE
                                   WHEN jsonb_typeof(kv.value) = 'string' THEN char_length(kv.value #>> '{}')
                                   ELSE char_length(kv.value::text)
                               END::integer AS num_a,
                               0::integer AS num_b
                        FROM kv
                        JOIN diff_keys dk ON dk.key = kv.key
                    )
                    SELECT kind, id, col_key, preview, num_a, num_b FROM meta_rows
                    UNION ALL
                    SELECT kind, id, col_key, preview, num_a, num_b FROM preview_rows
                """),
                {
                    "st": source_type,
                    "uid": uid,
                    "exp_key": explore_key,
                    "url_key": url_key,
                    "ignored": list(NON_SEMANTIC_FIELDS),
                    "plen": int(preview_len),
                },
            ).all()
            diff_key_set: set[str] = set()
            for kind, cid, col_key, preview, num_a, num_b in combined_rows:
                cid_int = int(cid)
                if kind == "meta":
                    sizes_by_cand[cid_int] = (int(num_a or 0), int(num_b or 0))
                    if not fallback_source_url and col_key:
                        fallback_source_url = str(col_key)
                else:
                    k = str(col_key)
                    diff_key_set.add(k)
                    text_val = str(preview or "").strip()
                    if int(num_a or 0) > int(preview_len):
                        text_val = f"{text_val}…"
                    previews_by_cand.setdefault(cid_int, {})[k] = text_val
            diff_fields = _sort_diff_keys(diff_key_set, preferred)
            return {
                "diff_fields": diff_fields,
                "previews_by_cand": previews_by_cand,
                "sizes_by_cand": sizes_by_cand,
                "fallback_source_url": fallback_source_url,
            }

        # SQLite 回退路径
        rows = session.execute(
            select(
                ReaderSourceCandidate.id,
                ReaderSourceCandidate.status,
                ReaderSourceCandidate.source_json,
            ).where(
                ReaderSourceCandidate.source_type == source_type,
                ReaderSourceCandidate.url_id == uid,
            )
        ).all()
        active_pairs: list[tuple[int, dict[str, Any]]] = []
        for cid, status, rules in rows:
            cid_int = int(cid)
            if isinstance(rules, dict):
                r_bytes = len(json.dumps(rules, ensure_ascii=False, separators=(",", ":")).encode())
                e_bytes = len(str(rules.get(explore_key) or "").encode("utf-8"))
                sizes_by_cand[cid_int] = (r_bytes, e_bytes)
                if not fallback_source_url:
                    val = str(rules.get(url_key) or "").strip()
                    if val:
                        fallback_source_url = val
                if status not in ("rejected", "merged"):
                    active_pairs.append((cid_int, rules))
            else:
                sizes_by_cand[cid_int] = (0, 0)
        diff_fields = compute_candidate_diff(
            [rules for _, rules in active_pairs], source_type=source_type
        )
        for cid_int, rules in active_pairs:
            previews_by_cand[cid_int] = {
                field: _format_preview_value(rules.get(field), max_len=preview_len)
                for field in diff_fields
                if rules.get(field) not in (None, "", {}, [])
            }
        return {
            "diff_fields": diff_fields,
            "previews_by_cand": previews_by_cand,
            "sizes_by_cand": sizes_by_cand,
            "fallback_source_url": fallback_source_url,
        }


__all__ = [
    "LOCAL_USER_ID",
    "ReaderBase",
    "ReaderChapterCache",
    "ReaderProgress",
    "ReaderRssArticleState",
    "ReaderRssSubscription",
    "ReaderShelfBook",
    "ReaderSourceCandidate",
    "ReaderSourceMaster",
    "ReaderSourcePref",
    "claim_local_data",
    "clear_chapter_cache",
    "compute_article_key",
    "compute_book_key",
    "compute_merge_queue_diffs",
    "compute_sub_id",
    "count_read",
    "count_read_by_subscriptions",
    "get_article_states",
    "get_cached_chapter",
    "get_progress",
    "get_progress_map",
    "get_session_factory",
    "get_shelf_book",
    "get_source_candidate",
    "get_source_json",
    "get_source_json_batch",
    "get_source_master",
    "get_source_master_summary",
    "get_subscription",
    "init_reader_db",
    "list_cached_chapter_indexes",
    "list_favorites",
    "list_history",
    "list_shelf",
    "list_source_candidates",
    "list_source_prefs",
    "list_subscriptions",
    "load_merge_site_previews",
    "mark_all_read",
    "promote_source_rules",
    "query_merge_queue",
    "record_candidate_probe",
    "record_source_result",
    "record_source_test",
    "reset_source_tests",
    "record_subscription_fetch",
    "remove_shelf_book",
    "remove_subscription",
    "sanitize_json_value",
    "save_cached_chapter",
    "save_progress",
    "set_article_state",
    "set_candidate_status",
    "set_source_manual_lock",
    "summarize_merge_queue",
    "upsert_shelf_book",
    "upsert_source_candidates",
    "upsert_source_master",
    "upsert_source_prefs",
    "upsert_subscription",
]
