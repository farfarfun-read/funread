"""Source list and source detail persistence."""

import hashlib
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Callable, Iterator, Literal
from urllib.parse import urlsplit

import requests
from farlog import getLogger
from requests.adapters import HTTPAdapter
from sqlalchemy import (
    Boolean,
    DateTime,
    Integer,
    String,
    UniqueConstraint,
    create_engine,
    delete,
    desc,
    event,
    func,
    insert,
    inspect,
    select,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from funread.base.config import is_sqlite_url, resolve_database_url

from .yckceo import (
    YCKCEO_DEFAULT_BACKOFF_BASE,
    YCKCEO_DEFAULT_INTERVAL,
    YCKCEO_DEFAULT_RETRIES,
    YCKCEO_DEFAULT_WORKERS,
    YckceoIndexPage,
    discover_yckceo_plan,
    fetch_yckceo_index_page,
    get_host_pacer,
    parse_yckceo_template,
)

logger = getLogger("funread")
MAX_SOURCE_LIST_BYTES = 16 * 1024 * 1024

SOURCE_STATUS_PENDING = 1
SOURCE_STATUS_AVAILABLE = 2
SOURCE_STATUS_UNAVAILABLE = 3
SOURCE_STATUS_BLACKLISTED = 4
VALID_SOURCE_STATUSES = {
    SOURCE_STATUS_PENDING,
    SOURCE_STATUS_AVAILABLE,
    SOURCE_STATUS_UNAVAILABLE,
    SOURCE_STATUS_BLACKLISTED,
}


class Base(DeclarativeBase):
    """Shared SQLAlchemy declarative base."""


def utcnow() -> datetime:
    """Return a naive UTC datetime for database timestamps."""
    return datetime.now(UTC).replace(tzinfo=None)


class SourceListRecord(Base):
    """Persisted metadata for a source-list URL."""

    __tablename__ = "source_list_records"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    url: Mapped[str] = mapped_column(String(1024), unique=True, index=True, nullable=False)
    source_type: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    source_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    increment_start: Mapped[int | None] = mapped_column(Integer, nullable=True)
    increment_stop: Mapped[int | None] = mapped_column(Integer, nullable=True)
    increment_cursor: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )
    last_queried_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)


class SourceDetailRecord(Base):
    """Persisted source-detail URL mapping metadata."""

    __tablename__ = "source_detail_records"
    __table_args__ = (UniqueConstraint("id", name="uq_source_detail_records_id"),)

    source_type: Mapped[str] = mapped_column(String(32), primary_key=True)
    url_md5: Mapped[str] = mapped_column(String(32), primary_key=True)
    url: Mapped[str] = mapped_column(String(1024), nullable=False, index=True)
    id: Mapped[int] = mapped_column(Integer, nullable=False, unique=True, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[int] = mapped_column(
        Integer, nullable=False, default=SOURCE_STATUS_PENDING, index=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


class SourceIndexRecord(Base):
    """Persisted source-content index metadata keyed by md5."""

    __tablename__ = "source_index_records"

    md5: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_type: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    url_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    hostname: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    cate1: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=utcnow, onupdate=utcnow, nullable=False
    )


_ENGINE_CACHE: dict[str, Any] = {}
_SESSION_FACTORY_CACHE: dict[str, sessionmaker] = {}
_INITIALIZED_DATABASES = set()
_DB_INIT_LOCK = threading.RLock()
SOURCE_DETAIL_ID_START = 10_000_000


def normalize_source_status(status: int | None) -> int:
    """规范化书源状态值。

    Args:
        status: 待校验的状态值；空值会使用待处理状态。

    Returns:
        合法的书源状态整数。

    Raises:
        ValueError: 状态值不在支持的范围内。
    """
    normalized = int(status or SOURCE_STATUS_PENDING)
    if normalized not in VALID_SOURCE_STATUSES:
        raise ValueError(f"Invalid source status: {status}")
    return normalized


def compute_url_md5(url: str) -> str:
    """计算书源 URL 的 MD5 标识。

    Args:
        url: 需要计算摘要的非空 URL。

    Returns:
        URL 的 UTF-8 MD5 十六进制摘要。

    Raises:
        ValueError: URL 为空。
    """
    if not url:
        raise ValueError("url is required")
    return hashlib.md5(url.encode("utf-8")).hexdigest()


def _get_database_url(database_url: str | None = None) -> str | None:
    return database_url or resolve_database_url()


def _tune_sqlite(dbapi_conn: Any, _record: Any) -> None:
    """Connection-level PRAGMAs for SQLite.

    ``foreign_keys``: SQLite doesn't enforce it by default. ``WAL`` lets the
    CLI pipeline write while something else reads. ``busy_timeout`` waits out
    lock contention instead of raising "database is locked" immediately.
    """
    cursor = dbapi_conn.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.execute("PRAGMA journal_mode=WAL")
    cursor.execute("PRAGMA busy_timeout=5000")
    cursor.close()


def _get_engine(database_url: str | None = None):
    resolved_url = _get_database_url(database_url)
    engine = _ENGINE_CACHE.get(resolved_url)
    if engine is None:
        sqlite = is_sqlite_url(resolved_url)
        pool_kwargs: dict[str, Any] = (
            {}
            if sqlite
            else {
                "pool_pre_ping": True,
                "pool_recycle": 1800,
                "pool_size": 16,
                "max_overflow": 24,
            }
        )
        engine = create_engine(resolved_url, future=True, **pool_kwargs)
        if sqlite:
            event.listen(engine, "connect", _tune_sqlite)
        _ENGINE_CACHE[resolved_url] = engine
    return engine


def _get_session_factory(database_url: str | None = None) -> sessionmaker:
    resolved_url = _get_database_url(database_url)
    factory = _SESSION_FACTORY_CACHE.get(resolved_url)
    if factory is None:
        factory = sessionmaker(bind=_get_engine(resolved_url), expire_on_commit=False, future=True)
        _SESSION_FACTORY_CACHE[resolved_url] = factory
    return factory


def get_session_factory(database_url: str | None = None) -> sessionmaker:
    """Public accessor for the cached session factory (e.g. for the API layer)."""
    init_source_db(database_url=database_url)
    return _get_session_factory(database_url=database_url)


def init_source_db(database_url: str | None = None) -> None:
    resolved_url = _get_database_url(database_url)
    if not resolved_url:
        return
    with _DB_INIT_LOCK:
        if resolved_url in _INITIALIZED_DATABASES:
            return
        engine = _get_engine(resolved_url)
        _migrate_source_detail_records_table(engine)
        _migrate_source_list_records_table(engine)
        Base.metadata.create_all(engine)
        _INITIALIZED_DATABASES.add(resolved_url)


def _migrate_source_list_records_table(engine: Any) -> None:
    inspector = inspect(engine)
    if "source_list_records" not in inspector.get_table_names():
        return

    columns = {column["name"] for column in inspector.get_columns("source_list_records")}
    additions = {
        "enabled": "BOOLEAN NOT NULL DEFAULT TRUE",
        "consecutive_failures": "INTEGER NOT NULL DEFAULT 0",
        "last_error": "VARCHAR(2048) NULL",
        "last_success_at": "TIMESTAMP NULL",
        "increment_start": "INTEGER NULL",
        "increment_stop": "INTEGER NULL",
        "increment_cursor": "INTEGER NULL",
    }
    with engine.begin() as conn:
        for name, definition in additions.items():
            if name not in columns:
                conn.execute(
                    text(f"ALTER TABLE source_list_records ADD COLUMN {name} {definition}")
                )


def _migrate_source_detail_records_table(engine: Any) -> None:
    inspector = inspect(engine)
    table_names = set(inspector.get_table_names())
    if "source_detail_records" not in table_names:
        Base.metadata.create_all(engine)
        return

    columns = {column["name"] for column in inspector.get_columns("source_detail_records")}
    pk_columns = tuple(
        inspector.get_pk_constraint("source_detail_records").get("constrained_columns") or []
    )
    unique_constraints = inspector.get_unique_constraints("source_detail_records")
    has_id_unique = any(
        tuple(constraint.get("column_names") or []) == ("id",) for constraint in unique_constraints
    )
    target_pk = ("source_type", "url_md5")
    needs_migration = (
        pk_columns != target_pk
        or "url_md5" not in columns
        or "status" not in columns
        or not has_id_unique
    )
    if not needs_migration:
        return

    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS source_detail_records_migrating"))
        conn.execute(
            text(
                """
                CREATE TABLE source_detail_records_migrating (
                    source_type VARCHAR(32) NOT NULL,
                    url_md5 VARCHAR(32) NOT NULL,
                    url VARCHAR(1024) NOT NULL,
                    id INTEGER NOT NULL,
                    version INTEGER NOT NULL DEFAULT 0,
                    status INTEGER NOT NULL DEFAULT 1,
                    created_at DATETIME NOT NULL,
                    updated_at DATETIME NOT NULL,
                    PRIMARY KEY (source_type, url_md5),
                    UNIQUE (id)
                )
                """
            )
        )
        rows = conn.execute(text("SELECT * FROM source_detail_records")).mappings().all()
        for row in rows:
            url = str(row["url"])
            conn.execute(
                text(
                    """
                    INSERT INTO source_detail_records_migrating
                        (source_type, url_md5, url, id, version, status, created_at, updated_at)
                    VALUES
                        (:source_type, :url_md5, :url, :id, :version, :status,
                         :created_at, :updated_at)
                    """
                ),
                {
                    "source_type": row["source_type"],
                    "url_md5": row.get("url_md5") or compute_url_md5(url),
                    "url": url,
                    "id": int(row["id"]),
                    "version": int(row.get("version") or 0),
                    "status": int(row.get("status") or SOURCE_STATUS_PENDING),
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                },
            )
        conn.execute(text("DROP TABLE source_detail_records"))
        conn.execute(
            text("ALTER TABLE source_detail_records_migrating RENAME TO source_detail_records")
        )


def count_source_items(source_data: Any) -> int:
    if isinstance(source_data, list):
        return len(source_data)
    if isinstance(source_data, dict):
        if isinstance(source_data.get("list"), list):
            return len(source_data["list"])
        if isinstance(source_data.get("data"), list):
            return len(source_data["data"])
        return 1
    return -1


def _iter_source_urls(record: SourceListRecord) -> Iterator[str]:
    start, stop = record.increment_start, record.increment_stop
    if start is None and stop is None:
        yield record.url
        return
    if start is None or stop is None or start >= stop or "{id}" not in record.url:
        raise ValueError("incrementing sources require {id} and a valid start/stop range")
    for source_id in range(start, stop):
        yield record.url.replace("{id}", str(source_id))


_DEFAULT_FETCH_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

_RATE_LIMIT_HTML_HINTS = (
    "频繁",
    "限流",
    "访问过快",
    "请求过多",
    "rate limit",
    "too many requests",
    "access denied",
    "cloudflare",
    "captcha",
    "安全验证",
    "人机验证",
    "502 bad gateway",
    "503 service",
    "504 gateway",
)


def _host_cache_key(url: str) -> tuple[str, str, int | None]:
    parsed = urlsplit(url.strip())
    return (
        (parsed.scheme or "").lower(),
        (parsed.hostname or "").strip().lower().rstrip("."),
        parsed.port,
    )


def _validate_public_url_cached(
    url: str,
    validated_hosts: set[tuple[str, str, int | None]] | None = None,
    lock: Any = None,
) -> None:
    from funread.legado.net.ssrf import validate_public_url

    if validated_hosts is None:
        validate_public_url(url)
        return
    key = _host_cache_key(url)
    if key[1]:
        if lock is not None:
            with lock:
                if key in validated_hosts:
                    return
        elif key in validated_hosts:
            return
    validate_public_url(url)
    if key[1]:
        if lock is not None:
            with lock:
                validated_hosts.add(key)
        else:
            validated_hosts.add(key)


def download_source_list_url(
    url: str,
    timeout: int = 30,
    *,
    session: requests.Session | None = None,
    validated_hosts: set[tuple[str, str, int | None]] | None = None,
    validate_lock: Any = None,
) -> Any:
    _validate_public_url_cached(url, validated_hosts=validated_hosts, lock=validate_lock)
    getter = session.get if session is not None else requests.get
    with getter(url, timeout=timeout, stream=True) as response:
        response.raise_for_status()
        final_url = getattr(response, "url", None)
        if isinstance(final_url, str) and final_url and final_url != url:
            _validate_public_url_cached(
                final_url, validated_hosts=validated_hosts, lock=validate_lock
            )
        body = bytearray()
        for chunk in response.iter_content(64 * 1024):
            body.extend(chunk)
            if len(body) > MAX_SOURCE_LIST_BYTES:
                raise ValueError("采集源文件超过 16 MiB")
        return json.loads(body.decode("utf-8-sig"))


def fetch_source_list_data(record: SourceListRecord, timeout: int = 30) -> list[Any]:
    """Fetch one list URL, or internally expand one incrementing URL template."""
    payloads: list[Any] = []
    failures: list[Exception] = []
    incremental = record.increment_start is not None or record.increment_stop is not None
    for url in _iter_source_urls(record):
        try:
            payloads.append(download_source_list_url(url, timeout=timeout))
        except Exception as exc:
            if not incremental:
                raise
            failures.append(exc)

    if not payloads:
        detail = str(failures[-1]) if failures else "no payload returned"
        raise RuntimeError(f"all incrementing source URLs failed: {detail}")
    if failures:
        logger.warning(f"Skipped {len(failures)} failed URLs for {record.url}")
    return payloads


def count_source_payloads(payloads: list[Any]) -> int:
    return sum(max(0, count_source_items(payload)) for payload in payloads)


IncrementalCollectMode = Literal["incremental_and_history", "incremental_only", "history_only"]


@dataclass(frozen=True)
class IncrementalCollectResult:
    """Summary returned by :func:`collect_incremental_source_list`."""

    new_probed: int
    new_hits: int
    new_items: int
    history_probed: int
    history_hits: int
    history_items: int
    original_stop: int
    new_stop: int
    new_cursor: int | None
    history_done: bool
    new_errors: int = 0
    history_errors: int = 0
    aborted_by_errors: bool = False
    sample_errors: tuple[str, ...] = ()

    @property
    def total_hits(self) -> int:
        return self.new_hits + self.history_hits

    @property
    def total_items(self) -> int:
        return self.new_items + self.history_items

    @property
    def total_errors(self) -> int:
        return self.new_errors + self.history_errors


def is_incremental_source(record: SourceListRecord) -> bool:
    """Return True when the record represents a `{id}` incrementing URL template."""
    return (
        "{id}" in (record.url or "")
        and record.increment_start is not None
        and record.increment_stop is not None
    )


def _is_valid_source_payload(payload: Any) -> bool:
    if isinstance(payload, list):
        return len(payload) > 0
    if isinstance(payload, dict):
        if isinstance(payload.get("list"), list):
            return len(payload["list"]) > 0
        if isinstance(payload.get("data"), list):
            return len(payload["data"]) > 0
        return bool(payload)
    return False


def _classify_fetch_error(exc: Exception) -> tuple[Literal["missing", "error"], bool, str]:
    """Distinguish a genuinely absent ID from a network/rate-limit/SSRF failure.

    Returns ``(kind, retryable, summary)``.
    """
    if isinstance(exc, requests.HTTPError):
        code = exc.response.status_code if exc.response is not None else None
        if code in (404, 410):
            return "missing", False, f"HTTP {code}"
        retryable = code in (408, 425, 429, 500, 502, 503, 504, 520, 521, 522, 524)
        return "error", retryable, f"HTTP {code or 'error'}"

    if isinstance(exc, json.JSONDecodeError):
        doc = (getattr(exc, "doc", "") or "")[:4096].lower()
        if any(hint in doc for hint in _RATE_LIMIT_HTML_HINTS):
            return "error", True, "源站触发限流或安全拦截（返回提示页）"
        return "missing", False, "非 JSON / 数据不存在"

    if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
        return "error", True, f"{type(exc).__name__}: {str(exc)[:140]}"

    return "error", False, f"{type(exc).__name__}: {str(exc)[:160]}"


def collect_incremental_source_list(
    record: SourceListRecord,
    *,
    mode: IncrementalCollectMode = "incremental_and_history",
    history_limit: int = 200,
    max_new_ids: int = 500,
    max_consecutive_misses: int = 30,
    max_workers: int | None = None,
    timeout: int = 30,
    max_retries: int | None = None,
    retry_backoff_base: float | None = None,
    request_interval: float | None = None,
    max_consecutive_errors: int = 12,
    download_fn: Callable[[str, int], Any] | None = None,
    index_fetch_fn: Callable[[int], YckceoIndexPage] | None = None,
    on_batch: Callable[[list[Any], int, int | None], None] | None = None,
    on_progress: Callable[[int, int, str], None] | None = None,
) -> IncrementalCollectResult:
    """Two-phase collector for `{id}` incrementing source-list templates.

    For `yckceo.com` templates (``shuyuan``, ``shuyuans``, ``rss``, ``rsss``),
    automatically discovers exact live IDs from the site's paginated index pages
    first (skipping deleted IDs completely) and applies polite anti-CC pacing
    and cooldown backoff.

    Phase 1 (incremental frontier, runs first when enabled):
        Collects live IDs ``>= record.increment_stop`` and advances
        ``new_stop = max_valid_id + 1`` whenever higher valid IDs are found.

    Phase 2 (reverse history backfill, runs after Phase 1 when enabled):
        Sweeps downward from ``record.increment_cursor`` (or ``original_stop`` on
        the first run) toward ``record.increment_start``, processing at most
        ``history_limit`` IDs per run (``<= 0`` means full remaining range).
    """
    start = record.increment_start
    stop = record.increment_stop
    if start is None or stop is None or start >= stop or "{id}" not in record.url:
        raise ValueError("incrementing sources require {id} and a valid start/stop range")

    yckceo_template = parse_yckceo_template(record.url)
    use_yckceo_index = yckceo_template is not None and (
        index_fetch_fn is not None or download_fn is None
    )

    if use_yckceo_index:
        default_workers = YCKCEO_DEFAULT_WORKERS
        default_retries = YCKCEO_DEFAULT_RETRIES
        default_backoff = YCKCEO_DEFAULT_BACKOFF_BASE
        default_interval = 0.0 if download_fn is not None else YCKCEO_DEFAULT_INTERVAL
    else:
        default_workers = 2
        default_retries = 2
        default_backoff = 0.6
        default_interval = 0.0 if download_fn is not None else 0.08

    workers = max(1, min(16, int(default_workers if max_workers is None else max_workers)))
    max_misses = max(1, int(max_consecutive_misses))
    new_budget = max(0, int(max_new_ids))
    hist_limit = int(history_limit)
    retries = max(0, int(default_retries if max_retries is None else max_retries))
    backoff_base = max(
        0.0, float(default_backoff if retry_backoff_base is None else retry_backoff_base)
    )
    err_limit = max(1, int(max_consecutive_errors))
    pacing = max(0.0, float(default_interval if request_interval is None else request_interval))
    # Share one process-wide pacer per host so concurrent collection of multiple
    # sources on the same site (e.g. all 4 yckceo.com templates) stays under 1 req/s total.
    pacer = get_host_pacer(record.url, pacing)

    original_stop = int(stop)
    start_id = int(start)
    new_stop = original_stop
    current_cursor: int | None = (
        int(record.increment_cursor) if record.increment_cursor is not None else None
    )

    http_session: requests.Session | None = None
    validated_hosts: set[tuple[str, str, int | None]] | None = None
    validate_lock: Any = None
    if download_fn is None or (use_yckceo_index and index_fetch_fn is None):
        http_session = requests.Session()
        http_session.headers.update(_DEFAULT_FETCH_HEADERS)
        adapter = HTTPAdapter(pool_connections=workers + 2, pool_maxsize=workers + 2)
        http_session.mount("http://", adapter)
        http_session.mount("https://", adapter)
        validated_hosts = set()
        validate_lock = threading.Lock()

    def _call_fetch(url: str) -> Any:
        if download_fn is not None:
            return download_fn(url, timeout)
        return download_source_list_url(
            url,
            timeout=timeout,
            session=http_session,
            validated_hosts=validated_hosts,
            validate_lock=validate_lock,
        )

    def _fetch_one(sid: int) -> tuple[int, Literal["hit", "missing", "error"], Any | None, str]:
        url = record.url.replace("{id}", str(sid))
        attempt = 0
        while True:
            pacer.wait()
            try:
                payload = _call_fetch(url)
            except Exception as exc:
                kind, retryable, summary = _classify_fetch_error(exc)
                if kind == "error" and retryable and attempt < retries:
                    attempt += 1
                    cooldown = backoff_base * (2 ** (attempt - 1))
                    if cooldown > 0:
                        if pacer.min_interval > 0:
                            pacer.penalize(cooldown)
                        else:
                            time.sleep(cooldown)
                    continue
                return sid, kind, None, summary
            if _is_valid_source_payload(payload):
                return sid, "hit", payload, ""
            return sid, "missing", None, ""

    def _fetch_chunk(
        ids: list[int], executor: ThreadPoolExecutor | None
    ) -> list[tuple[int, Literal["hit", "missing", "error"], Any | None, str]]:
        if not ids:
            return []
        if executor is None or len(ids) == 1:
            return [_fetch_one(sid) for sid in ids]
        return list(executor.map(_fetch_one, ids))

    run_incremental = mode in ("incremental_and_history", "incremental_only") and new_budget > 0
    run_history = mode in ("incremental_and_history", "history_only")

    history_start_cursor = current_cursor if current_cursor is not None else original_stop
    remaining_history = max(0, history_start_cursor - start_id) if run_history else 0
    planned_history = remaining_history if hist_limit <= 0 else min(remaining_history, hist_limit)

    new_probed = 0
    new_hits = 0
    new_items = 0
    new_errors = 0
    history_probed = 0
    history_hits = 0
    history_items = 0
    history_errors = 0
    aborted_by_errors = False
    sample_errors: list[str] = []

    def _record_error(summary: str) -> None:
        if summary and summary not in sample_errors and len(sample_errors) < 3:
            sample_errors.append(summary)

    def _error_suffix() -> str:
        total_err = new_errors + history_errors
        if total_err <= 0:
            return ""
        first = f"（{sample_errors[0]}）" if sample_errors else ""
        return f" · 异常 {total_err} 次{first}"

    executor: ThreadPoolExecutor | None = (
        ThreadPoolExecutor(max_workers=workers) if workers > 1 else None
    )
    try:
        # ---- Fast Path: YckCeo index-page live-ID discovery (zero deleted-ID probes!) ----
        if use_yckceo_index and yckceo_template is not None:

            def _fetch_index_page(page_num: int) -> YckceoIndexPage:
                if index_fetch_fn is not None:
                    return index_fetch_fn(page_num)
                return fetch_yckceo_index_page(
                    yckceo_template,
                    page_num,
                    timeout=timeout,
                    session=http_session,
                    pacer=pacer,
                    max_retries=retries,
                    backoff_base=backoff_base,
                    validate_fn=lambda u: _validate_public_url_cached(
                        u, validated_hosts=validated_hosts, lock=validate_lock
                    ),
                    headers=_DEFAULT_FETCH_HEADERS,
                )

            try:
                plan = discover_yckceo_plan(
                    yckceo_template,
                    start_id=start_id,
                    original_stop=original_stop,
                    history_start_cursor=history_start_cursor,
                    run_incremental=run_incremental,
                    run_history=run_history,
                    history_limit=hist_limit,
                    max_new_ids=new_budget,
                    fetch_page_fn=_fetch_index_page,
                    on_progress=on_progress,
                )
            except Exception as exc:
                _, _, err_summary = _classify_fetch_error(exc)
                _record_error(f"列表页获取失败：{err_summary}")
                logger.warning(f"YckCeo index discovery failed for {record.url}: {exc}")
                return IncrementalCollectResult(
                    new_probed=0,
                    new_hits=0,
                    new_items=0,
                    history_probed=0,
                    history_hits=0,
                    history_items=0,
                    original_stop=original_stop,
                    new_stop=new_stop,
                    new_cursor=current_cursor,
                    history_done=False,
                    new_errors=1,
                    history_errors=0,
                    aborted_by_errors=True,
                    sample_errors=tuple(sample_errors),
                )

            total_steps = max(1, len(plan.new_ids) + len(plan.history_ids))
            chunk_size = max(workers * 4, 8)

            # Phase 1: fetch discovered live incremental IDs
            if run_incremental and plan.new_ids:
                consecutive_errors = 0
                for offset in range(0, len(plan.new_ids), chunk_size):
                    chunk_ids = list(plan.new_ids[offset : offset + chunk_size])
                    batch_payloads: list[Any] = []
                    prev_stop = new_stop
                    for sid, kind, payload, err_msg in _fetch_chunk(chunk_ids, executor):
                        new_probed += 1
                        if kind == "hit" and payload is not None:
                            consecutive_errors = 0
                            new_hits += 1
                            new_items += max(0, count_source_items(payload))
                            batch_payloads.append(payload)
                            if sid + 1 > new_stop:
                                new_stop = sid + 1
                        elif kind == "error":
                            new_errors += 1
                            consecutive_errors += 1
                            _record_error(err_msg)
                            if consecutive_errors >= err_limit:
                                aborted_by_errors = True
                                break
                        else:
                            consecutive_errors = 0

                    if on_batch is not None and (batch_payloads or new_stop != prev_stop):
                        on_batch(batch_payloads, new_stop, current_cursor)

                    if on_progress is not None:
                        detail = (
                            f"阶段 1 增量追新（列表页发现 {len(plan.new_ids)} 个存活 ID）："
                            f"{new_probed}/{len(plan.new_ids)}，命中 {new_hits}（{new_items} 条，"
                            f"上界 {new_stop}）{_error_suffix()}"
                        )
                        on_progress(new_probed, total_steps, detail)

                    if aborted_by_errors:
                        break

            # Phase 2: fetch discovered live history IDs in descending order
            if run_history and not aborted_by_errors:
                if history_start_cursor <= start_id:
                    current_cursor = start_id
                    history_done = True
                elif not plan.history_ids:
                    if plan.reached_end_of_history:
                        current_cursor = start_id
                        history_done = True
                    else:
                        history_done = False
                else:
                    consecutive_errors = 0
                    safe_cursor = history_start_cursor
                    for offset in range(0, len(plan.history_ids), chunk_size):
                        chunk_ids = list(plan.history_ids[offset : offset + chunk_size])
                        batch_payloads = []
                        had_error_in_chunk = False
                        for sid, kind, payload, err_msg in _fetch_chunk(chunk_ids, executor):
                            history_probed += 1
                            if kind == "hit" and payload is not None:
                                consecutive_errors = 0
                                history_hits += 1
                                history_items += max(0, count_source_items(payload))
                                batch_payloads.append(payload)
                                if not had_error_in_chunk:
                                    safe_cursor = sid
                            elif kind == "error":
                                had_error_in_chunk = True
                                history_errors += 1
                                consecutive_errors += 1
                                _record_error(err_msg)
                            else:
                                consecutive_errors = 0
                                if not had_error_in_chunk:
                                    safe_cursor = sid

                        if not had_error_in_chunk:
                            current_cursor = chunk_ids[-1]
                        elif safe_cursor < history_start_cursor:
                            current_cursor = safe_cursor

                        if on_batch is not None and (
                            batch_payloads or current_cursor != history_start_cursor
                        ):
                            on_batch(batch_payloads, new_stop, current_cursor)

                        if on_progress is not None:
                            prefix = (
                                f"阶段 1 增量命中 {new_hits}（上界 {new_stop}） · "
                                if run_incremental
                                else ""
                            )
                            cursor_display = (
                                current_cursor
                                if current_cursor is not None
                                else history_start_cursor
                            )
                            detail = (
                                f"{prefix}阶段 2 历史回刷（列表页存活 ID）："
                                f"{history_probed}/{len(plan.history_ids)}，"
                                f"命中 {history_hits}（{history_items} 条，游标 {cursor_display} → {start_id}）"
                                f"{_error_suffix()}"
                            )
                            on_progress(new_probed + history_probed, total_steps, detail)

                        if consecutive_errors >= err_limit:
                            aborted_by_errors = True
                            break

                    if (
                        not aborted_by_errors
                        and history_errors == 0
                        and plan.reached_end_of_history
                    ):
                        current_cursor = start_id
                        history_done = True
                    else:
                        history_done = (
                            not aborted_by_errors
                            and current_cursor is not None
                            and current_cursor <= start_id
                        )
            else:
                history_done = current_cursor is not None and current_cursor <= start_id
        else:
            # ---- Generic Path: blind probing for arbitrary `{id}` templates ----
            # Phase 1: Incremental frontier (probe upward from original_stop)
            if run_incremental:
                probe_id = original_stop
                consecutive_misses = 0
                consecutive_errors = 0
                inc_chunk_size = 1 if workers == 1 else workers * 2
                est_phase1_total = max(1, min(new_budget, max_misses * 2) + planned_history)

                while (
                    new_probed < new_budget
                    and consecutive_misses < max_misses
                    and consecutive_errors < err_limit
                ):
                    step = min(
                        inc_chunk_size,
                        new_budget - new_probed,
                        max_misses - consecutive_misses,
                        err_limit - consecutive_errors,
                    )
                    chunk_ids = list(range(probe_id, probe_id + step))
                    probe_id += step

                    batch_payloads = []
                    prev_stop = new_stop
                    for sid, kind, payload, err_msg in _fetch_chunk(chunk_ids, executor):
                        new_probed += 1
                        if kind == "hit" and payload is not None:
                            consecutive_misses = 0
                            consecutive_errors = 0
                            new_hits += 1
                            new_items += max(0, count_source_items(payload))
                            batch_payloads.append(payload)
                            if sid + 1 > new_stop:
                                new_stop = sid + 1
                        elif kind == "error":
                            new_errors += 1
                            consecutive_errors += 1
                            _record_error(err_msg)
                            if consecutive_errors >= err_limit:
                                aborted_by_errors = True
                                break
                        else:
                            consecutive_errors = 0
                            consecutive_misses += 1
                            if consecutive_misses >= max_misses:
                                break

                    if on_batch is not None and (batch_payloads or new_stop != prev_stop):
                        on_batch(batch_payloads, new_stop, current_cursor)

                    if on_progress is not None:
                        est_total = max(est_phase1_total, new_probed + planned_history)
                        detail = (
                            f"阶段 1 增量追新：已探测 {new_probed}，命中 {new_hits}（{new_items} 条，"
                            f"上界 {new_stop}，连续空洞 {consecutive_misses}/{max_misses}）"
                            f"{_error_suffix()}"
                        )
                        on_progress(new_probed, est_total, detail)

            # Phase 2: Reverse history backfill (sweep downward toward start_id)
            if run_history and not aborted_by_errors:
                if history_start_cursor <= start_id:
                    current_cursor = start_id
                    history_done = True
                else:
                    target_low = (
                        start_id
                        if hist_limit <= 0
                        else max(start_id, history_start_cursor - hist_limit)
                    )
                    history_ids = list(range(history_start_cursor - 1, target_low - 1, -1))
                    hist_chunk_size = max(workers * 4, 8)
                    total_steps = max(1, new_probed + len(history_ids))
                    consecutive_errors = 0
                    safe_cursor = history_start_cursor

                    for offset in range(0, len(history_ids), hist_chunk_size):
                        chunk_ids = history_ids[offset : offset + hist_chunk_size]
                        batch_payloads = []
                        had_error_in_chunk = False
                        for sid, kind, payload, err_msg in _fetch_chunk(chunk_ids, executor):
                            history_probed += 1
                            if kind == "hit" and payload is not None:
                                consecutive_errors = 0
                                history_hits += 1
                                history_items += max(0, count_source_items(payload))
                                batch_payloads.append(payload)
                                if not had_error_in_chunk:
                                    safe_cursor = sid
                            elif kind == "error":
                                had_error_in_chunk = True
                                history_errors += 1
                                consecutive_errors += 1
                                _record_error(err_msg)
                            else:
                                consecutive_errors = 0
                                if not had_error_in_chunk:
                                    safe_cursor = sid

                        if not had_error_in_chunk:
                            current_cursor = chunk_ids[-1]
                        elif safe_cursor < history_start_cursor:
                            current_cursor = safe_cursor

                        if on_batch is not None and (
                            batch_payloads or current_cursor != history_start_cursor
                        ):
                            on_batch(batch_payloads, new_stop, current_cursor)

                        if on_progress is not None:
                            prefix = (
                                f"阶段 1 增量命中 {new_hits}（上界 {new_stop}） · "
                                if run_incremental
                                else ""
                            )
                            cursor_display = (
                                current_cursor
                                if current_cursor is not None
                                else history_start_cursor
                            )
                            detail = (
                                f"{prefix}阶段 2 历史回刷：{history_probed}/{len(history_ids)}，"
                                f"命中 {history_hits}（{history_items} 条，游标 {cursor_display} → {start_id}）"
                                f"{_error_suffix()}"
                            )
                            on_progress(new_probed + history_probed, total_steps, detail)

                        if consecutive_errors >= err_limit:
                            aborted_by_errors = True
                            break

                    history_done = (
                        not aborted_by_errors
                        and current_cursor is not None
                        and current_cursor <= start_id
                    )
            else:
                history_done = current_cursor is not None and current_cursor <= start_id
    finally:
        if executor is not None:
            executor.shutdown(wait=True)
        if http_session is not None:
            http_session.close()

    if sample_errors:
        logger.warning(
            f"Incremental collect for {record.url} encountered {new_errors + history_errors} "
            f"error(s): {sample_errors}"
        )

    return IncrementalCollectResult(
        new_probed=new_probed,
        new_hits=new_hits,
        new_items=new_items,
        history_probed=history_probed,
        history_hits=history_hits,
        history_items=history_items,
        original_stop=original_stop,
        new_stop=new_stop,
        new_cursor=current_cursor,
        history_done=history_done,
        new_errors=new_errors,
        history_errors=history_errors,
        aborted_by_errors=aborted_by_errors,
        sample_errors=tuple(sample_errors),
    )


def _build_source_list_query(
    source_type: str | None = None,
    min_source_count: int | None = None,
    max_source_count: int | None = None,
    queried_before: datetime | None = None,
):
    stmt = select(SourceListRecord).where(SourceListRecord.enabled.is_(True))
    if source_type:
        stmt = stmt.where(SourceListRecord.source_type == source_type)
    if min_source_count is not None:
        stmt = stmt.where(SourceListRecord.source_count >= min_source_count)
    if max_source_count is not None:
        stmt = stmt.where(SourceListRecord.source_count <= max_source_count)
    if queried_before is not None:
        stmt = stmt.where(SourceListRecord.last_queried_at <= queried_before)
    return stmt.order_by(desc(SourceListRecord.last_queried_at), desc(SourceListRecord.id))


def iter_source_list_data(
    source_type: str | None = None,
    min_source_count: int | None = None,
    max_source_count: int | None = None,
    stale_seconds: int = 86400,
    limit: int | None = None,
    timeout: int = 30,
    database_url: str | None = None,
) -> Iterator[tuple[SourceListRecord, Any]]:
    """Yield updated source-list records and payloads for stale URLs ordered by last query time."""
    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)
    queried_before = utcnow() if stale_seconds <= 0 else utcnow() - timedelta(seconds=stale_seconds)

    with session_factory() as session:
        stmt = _build_source_list_query(
            source_type=source_type,
            min_source_count=min_source_count,
            max_source_count=max_source_count,
            queried_before=queried_before,
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        records: list[SourceListRecord] = session.execute(stmt).scalars().all()

    for record in records:
        queried_at = utcnow()
        try:
            payloads = fetch_source_list_data(record, timeout=timeout)
            source_count = count_source_payloads(payloads)
            updated_record = upsert_source_list_record(
                url=record.url,
                source_type=record.source_type,
                source_count=source_count,
                queried_at=queried_at,
                fetch_succeeded=True,
                database_url=database_url,
            )
            for source_data in payloads:
                yield updated_record, source_data
        except Exception as e:
            logger.warning(f"Failed to fetch source list from {record.url}: {e}")
            upsert_source_list_record(
                url=record.url,
                source_type=record.source_type,
                source_count=-1,
                queried_at=queried_at,
                fetch_succeeded=False,
                error=str(e),
                database_url=database_url,
            )


def list_source_detail_records(
    source_type: str | None = None,
    statuses: list[int] | None = None,
    database_url: str | None = None,
) -> list[SourceDetailRecord]:
    """List source-detail records ordered by id."""
    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    with session_factory() as session:
        stmt = select(SourceDetailRecord)
        if source_type:
            stmt = stmt.where(SourceDetailRecord.source_type == source_type)
        if statuses:
            stmt = stmt.where(
                SourceDetailRecord.status.in_(
                    [normalize_source_status(status) for status in statuses]
                )
            )
        return session.execute(stmt.order_by(SourceDetailRecord.id)).scalars().all()


def load_source_index_map(
    source_type: str | None = None,
    database_url: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Load md5 index metadata from source-index records."""
    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    with session_factory() as session:
        stmt = select(SourceIndexRecord)
        if source_type:
            stmt = stmt.where(SourceIndexRecord.source_type == source_type)
        records = session.execute(stmt).scalars().all()

    return {
        record.md5: {
            "md5": record.md5,
            "source_type": record.source_type,
            "url_id": record.url_id,
            "hostname": record.hostname,
            "cate1": record.cate1,
        }
        for record in records
    }


def upsert_source_index_records(
    records: list[dict[str, Any]],
    source_type: str,
    database_url: str | None = None,
) -> None:
    """Bulk upsert source-content index metadata."""
    if not source_type:
        raise ValueError("source_type is required")
    if not records:
        return

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)
    md5_list = [str(record["md5"]) for record in records if record.get("md5")]
    if not md5_list:
        return

    with session_factory() as session:
        existing_records = {
            record.md5: record
            for record in session.execute(
                select(SourceIndexRecord).where(SourceIndexRecord.md5.in_(md5_list))
            )
            .scalars()
            .all()
        }

        for payload in records:
            md5 = str(payload.get("md5") or "")
            hostname = str(payload.get("hostname") or "")
            url_id = payload.get("url_id")
            cate1 = payload.get("cate1")
            if not md5 or not hostname or url_id is None or cate1 is None:
                continue

            record = existing_records.get(md5)
            if record is None:
                session.add(
                    SourceIndexRecord(
                        md5=md5,
                        source_type=source_type,
                        url_id=int(url_id),
                        hostname=hostname,
                        cate1=int(cate1),
                    )
                )
                continue

            record.source_type = source_type
            record.url_id = int(url_id)
            record.hostname = hostname
            record.cate1 = int(cate1)

        session.commit()


#: 单条 INSERT 里最多塞多少个绑定参数。PostgreSQL 的硬上限是 65535，SQLite 是
#: 32766，取 30000 对两边都安全；每批行数由它除以列数反推。
_MAX_BIND_PARAMS = 30000


def _bulk_insert(session: Session, model: type, rows: list[dict[str, Any]]) -> None:
    """批量写入。PostgreSQL 走 COPY，其余方言走多值 INSERT。

    原先是 `session.add()` 一行一条，全量重建 source_index_records（68 万行）
    实测 604 秒。远程库上这件事几乎全是网络往返和索引维护的开销，跟机器无关。

    2 万行真实 RDS 实测：

        executemany          11.54s   1,733 行/秒
        多值 INSERT          11.14s   1,795 行/秒
        COPY                  4.11s   4,864 行/秒

    `session.execute(insert(m), [dict, ...])` 看着像批量，实际走 DBAPI 的
    `executemany` —— psycopg2 那边是逐条执行的，所以和多值 INSERT 打平、相对
    逐条 add 也省不下什么。COPY 是唯一有数量级差别的那条路。
    """
    if not rows:
        return
    columns = list(rows[0].keys())
    if session.bind is not None and session.bind.dialect.name == "postgresql":
        _copy_into(session, model, columns, rows)
        return
    per_chunk = max(1, _MAX_BIND_PARAMS // max(1, len(columns)))
    for start in range(0, len(rows), per_chunk):
        chunk = rows[start : start + per_chunk]
        if chunk:
            session.execute(insert(model).values(chunk))


def _copy_into(
    session: Session, model: type, columns: list[str], rows: list[dict[str, Any]]
) -> None:
    """PostgreSQL 的 COPY ... FROM STDIN。

    走 CSV 格式而不是默认的文本格式：源站 hostname 和 URL 里出现制表符、换行或
    反斜杠都是可能的，文本格式要自己转义，漏一处就是一行错位的数据。CSV 的引号
    规则交给 `csv.writer`，不手写。
    """
    import csv
    import io

    buffer = io.StringIO()
    writer = csv.writer(buffer)
    for row in rows:
        writer.writerow([row[name] for name in columns])
    buffer.seek(0)

    quoted = ", ".join(f'"{name}"' for name in columns)
    statement = f'COPY "{model.__tablename__}" ({quoted}) FROM STDIN WITH (FORMAT csv)'
    raw = session.connection().connection.dbapi_connection
    with raw.cursor() as cursor:
        cursor.copy_expert(statement, buffer)


def replace_source_index_records(
    records: list[dict[str, Any]],
    source_type: str,
    database_url: str | None = None,
) -> None:
    """Replace all source-index rows for a source type with the provided records."""
    if not source_type:
        raise ValueError("source_type is required")

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    now = utcnow()
    #  按主键收口而不是直接堆进列表：`md5` 是主键，而批量写入没有逐条 add 那种
    #  一行一条、后写覆盖先写的兜底 —— 重复键会让整个 chunk 失败。用 dict 收敛
    #  成「后出现的那条胜出」，与原先逐条写入的结果一致。
    deduped: dict[str, dict[str, Any]] = {}
    for payload in records:
        md5 = str(payload.get("md5") or "")
        hostname = str(payload.get("hostname") or "")
        url_id = payload.get("url_id")
        cate1 = payload.get("cate1")
        if not md5 or not hostname or url_id is None or cate1 is None:
            continue
        deduped[md5] = {
            "md5": md5,
            "source_type": source_type,
            "url_id": int(url_id),
            "hostname": hostname,
            "cate1": int(cate1),
            "created_at": now,
            "updated_at": now,
        }

    with session_factory() as session:
        session.execute(
            delete(SourceIndexRecord).where(SourceIndexRecord.source_type == source_type)
        )
        _bulk_insert(session, SourceIndexRecord, list(deduped.values()))
        session.commit()


def replace_source_index_records_for_url(
    records: list[dict[str, Any]],
    source_type: str,
    url_id: int,
    database_url: str | None = None,
) -> None:
    """Replace source-index rows for one source type/url_id pair."""
    if not source_type:
        raise ValueError("source_type is required")

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    with session_factory() as session:
        session.execute(
            delete(SourceIndexRecord).where(
                SourceIndexRecord.source_type == source_type,
                SourceIndexRecord.url_id == int(url_id),
            )
        )
        for payload in records:
            md5 = str(payload.get("md5") or "")
            hostname = str(payload.get("hostname") or "")
            record_url_id = payload.get("url_id")
            cate1 = payload.get("cate1")
            if not md5 or not hostname or record_url_id is None or cate1 is None:
                continue
            session.add(
                SourceIndexRecord(
                    md5=md5,
                    source_type=source_type,
                    url_id=int(record_url_id),
                    hostname=hostname,
                    cate1=int(cate1),
                )
            )
        session.commit()


def replace_source_detail_records(
    records: list[dict[str, Any]],
    source_type: str,
    database_url: str | None = None,
) -> None:
    """Replace all source-detail rows for a source type with the provided records."""
    if not source_type:
        raise ValueError("source_type is required")

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    now = utcnow()
    #  这张表有**两个**唯一性约束，批量写入时都会让整个 chunk 失败，所以两个都要
    #  在这里收敛：主键是 `(source_type, url_md5)`（本函数内 source_type 固定，
    #  等价于按 url_md5），另有 `uq_source_detail_records_id` 管着 `id`。
    deduped: dict[str, dict[str, Any]] = {}
    for payload in records:
        record_id = payload.get("id")
        url = str(payload.get("url") or "")
        version = payload.get("version", 0)
        status = normalize_source_status(payload.get("status"))
        if record_id is None or not url:
            continue
        deduped[compute_url_md5(url)] = {
            "id": int(record_id),
            "url": url,
            "url_md5": compute_url_md5(url),
            "source_type": source_type,
            "version": int(version),
            "status": status,
            "created_at": now,
            "updated_at": now,
        }

    rows: list[dict[str, Any]] = []
    seen_ids: set[int] = set()
    for row in deduped.values():
        if row["id"] in seen_ids:
            #  同一个 id 落在两个不同 URL 上。丢掉后来的并喊一声 —— 静默丢弃会让
            #  「这个源怎么在库里查不到」变成一桩无从查起的悬案。
            logger.warning(
                "source_detail_records: id={} 已被另一条 URL 占用，跳过 url={}",
                row["id"],
                row["url"],
            )
            continue
        seen_ids.add(row["id"])
        rows.append(row)

    with session_factory() as session:
        session.execute(
            delete(SourceDetailRecord).where(SourceDetailRecord.source_type == source_type)
        )
        _bulk_insert(session, SourceDetailRecord, rows)
        session.commit()


def load_source_detail_url_map(
    source_type: str | None = None,
    database_url: str | None = None,
) -> dict[str, int]:
    """Load URL to id mapping from source-detail records."""
    return {
        record.url: record.id
        for record in list_source_detail_records(source_type=source_type, database_url=database_url)
    }


def load_source_detail_status_map(
    source_type: str | None = None,
    database_url: str | None = None,
) -> dict[int, int]:
    """Load source-detail status keyed by source id."""
    return {
        record.id: record.status
        for record in list_source_detail_records(source_type=source_type, database_url=database_url)
    }


def _next_source_detail_id(session: Session) -> int:
    current_max = session.execute(select(func.max(SourceDetailRecord.id))).scalar_one_or_none()
    if current_max is None:
        return SOURCE_DETAIL_ID_START
    return max(int(current_max) + 1, SOURCE_DETAIL_ID_START)


def add_source_detail_url(
    url: str,
    source_type: str,
    source_id: int | None = None,
    version: int = 0,
    status: int = SOURCE_STATUS_PENDING,
    database_url: str | None = None,
) -> SourceDetailRecord:
    """Add or update a source-detail URL record."""
    return upsert_source_detail_record(
        url=url,
        source_type=source_type,
        source_id=source_id,
        version=version,
        status=status,
        database_url=database_url,
    )


def add_source_detail_urls_batch(
    urls: list[str],
    source_type: str,
    status: int = SOURCE_STATUS_PENDING,
    database_url: str | None = None,
) -> dict[str, int]:
    """Ensure all URLs exist in ``source_detail_records`` in one DB transaction.

    Replaces N sequential ``add_source_detail_url`` round-trips (which take ~80s for
    800 new domains against a remote PostgreSQL RDS) with 1 batch lookup + 1 bulk insert.
    """
    if not source_type:
        raise ValueError("source_type is required")
    if not urls:
        return {}

    normalized_status = normalize_source_status(status)
    md5_to_url: dict[str, str] = {}
    url_to_md5: dict[str, str] = {}
    for raw in urls:
        if not raw:
            continue
        md5 = compute_url_md5(raw)
        md5_to_url.setdefault(md5, raw)
        url_to_md5[raw] = md5

    if not md5_to_url:
        return {}

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    with session_factory() as session:
        existing_md5_to_id: dict[str, int] = {}
        all_md5s = list(md5_to_url.keys())
        for start in range(0, len(all_md5s), 500):
            chunk = all_md5s[start : start + 500]
            rows = session.execute(
                select(SourceDetailRecord.url_md5, SourceDetailRecord.id).where(
                    SourceDetailRecord.source_type == source_type,
                    SourceDetailRecord.url_md5.in_(chunk),
                )
            ).all()
            for url_md5, url_id in rows:
                existing_md5_to_id[str(url_md5)] = int(url_id)

        missing = [(url, md5) for md5, url in md5_to_url.items() if md5 not in existing_md5_to_id]
        if missing:
            next_id = _next_source_detail_id(session)
            now = utcnow()
            new_rows: list[dict[str, Any]] = []
            for offset, (url, md5) in enumerate(missing):
                assigned_id = next_id + offset
                existing_md5_to_id[md5] = assigned_id
                new_rows.append(
                    {
                        "source_type": source_type,
                        "url_md5": md5,
                        "url": url,
                        "id": assigned_id,
                        "version": 0,
                        "status": normalized_status,
                        "created_at": now,
                        "updated_at": now,
                    }
                )
            _bulk_insert(session, SourceDetailRecord, new_rows)
            session.commit()

    return {url: existing_md5_to_id[md5] for url, md5 in url_to_md5.items()}


def upsert_source_detail_record(
    url: str,
    source_type: str,
    source_id: int | None = None,
    version: int = 0,
    status: int = SOURCE_STATUS_PENDING,
    database_url: str | None = None,
) -> SourceDetailRecord:
    if not url:
        raise ValueError("url is required")
    if not source_type:
        raise ValueError("source_type is required")

    normalized_source_id = int(source_id) if source_id is not None else None
    normalized_status = normalize_source_status(status)
    url_md5 = compute_url_md5(url)

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    with session_factory() as session:
        stmt = select(SourceDetailRecord).where(
            SourceDetailRecord.source_type == source_type,
            SourceDetailRecord.url_md5 == url_md5,
        )
        record = session.execute(stmt).scalar_one_or_none()

        if record is None:
            if normalized_source_id is not None:
                conflict = session.execute(
                    select(SourceDetailRecord).where(SourceDetailRecord.id == normalized_source_id)
                ).scalar_one_or_none()
                if conflict is not None:
                    conflict.source_type = source_type
                    conflict.url = url
                    conflict.url_md5 = url_md5
                    conflict.version = int(version)
                    conflict.status = normalized_status
                    session.commit()
                    session.refresh(conflict)
                    return conflict
            record_id = (
                normalized_source_id
                if normalized_source_id is not None
                else _next_source_detail_id(session)
            )
            record = SourceDetailRecord(
                id=record_id,
                url=url,
                url_md5=url_md5,
                source_type=source_type,
            )
            session.add(record)
        else:
            if normalized_source_id is not None and record.id != normalized_source_id:
                record.id = normalized_source_id
            record.url = url
            record.url_md5 = url_md5
            record.source_type = source_type
        record.version = int(version)
        record.status = normalized_status

        session.commit()
        session.refresh(record)
        return record


def add_source_list_url(
    url: str,
    source_type: str,
    source_count: int = -1,
    queried_at: datetime | None = None,
    increment_start: int | None = None,
    increment_stop: int | None = None,
    database_url: str | None = None,
) -> SourceListRecord:
    """Add or update a source-list URL record with a default unknown count."""
    return upsert_source_list_record(
        url=url,
        source_type=source_type,
        source_count=source_count,
        queried_at=queried_at,
        increment_start=increment_start,
        increment_stop=increment_stop,
        database_url=database_url,
    )


def upsert_source_list_record(
    url: str,
    source_type: str,
    source_count: int,
    queried_at: datetime | None = None,
    fetch_succeeded: bool | None = None,
    error: str | None = None,
    increment_start: int | None = None,
    increment_stop: int | None = None,
    database_url: str | None = None,
) -> SourceListRecord:
    if not url:
        raise ValueError("url is required")
    if not source_type:
        raise ValueError("source_type is required")
    if increment_start is not None or increment_stop is not None:
        if (
            increment_start is None
            or increment_stop is None
            or increment_start >= increment_stop
            or "{id}" not in url
        ):
            raise ValueError("incrementing sources require {id} and a valid start/stop range")

    queried_at = queried_at or utcnow()
    normalized_count = int(source_count)

    init_source_db(database_url=database_url)
    session_factory = _get_session_factory(database_url=database_url)

    with session_factory() as session:
        record = session.execute(
            select(SourceListRecord).where(SourceListRecord.url == url)
        ).scalar_one_or_none()

        if record is None:
            record = SourceListRecord(
                url=url,
                source_type=source_type,
                source_count=normalized_count,
                last_queried_at=queried_at,
                increment_start=increment_start,
                increment_stop=increment_stop,
            )
            session.add(record)
        else:
            record.source_type = source_type
            record.source_count = normalized_count
            record.last_queried_at = queried_at
            if increment_start is not None:
                record.increment_start = increment_start
                record.increment_stop = increment_stop

        if fetch_succeeded is True:
            record.last_success_at = queried_at
            record.consecutive_failures = 0
            record.last_error = None
        elif fetch_succeeded is False:
            record.consecutive_failures += 1
            record.last_error = (error or "采集失败")[:2048]

        session.commit()
        session.refresh(record)
        return record
