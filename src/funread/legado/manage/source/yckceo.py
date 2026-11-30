"""YckCeo (`www.yckceo.com`) paginated index-page live-ID discovery & anti-CC helpers.

`yckceo.com` deletes old/broken entries so raw numeric IDs are sparse (30%-60% holes)
and its Tengine/WAF firewall drops TCP connections (`ConnectionResetError` /
`ConnectionRefusedError`) when a client bursts requests against missing IDs.

Each category exposes a static HTML index with 100 live items per page:
  - ``/yuedu/shuyuan/index.html?page={p}``  (book sources)
  - ``/yuedu/shuyuans/index.html?page={p}`` (book source collections)
  - ``/yuedu/rss/index.html?page={p}``      (RSS sources)
  - ``/yuedu/rsss/index.html?page={p}``     (RSS source collections)

Discovering live IDs from these index pages eliminates all wasted probes on deleted IDs
and lets two-phase collection (incremental frontier first, reverse history backfill
second) jump directly to the active cursor page via binary search.
"""

from __future__ import annotations

import math
import re
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlsplit

import requests

_YCKCEO_TEMPLATE_RE = re.compile(
    r"^(https?://(?:www\.)?yckceo\.com)/yuedu/(shuyuan|shuyuans|rss|rsss)/json/id/\{id\}\.json$",
    re.IGNORECASE,
)
_TOTAL_COUNT_RE = re.compile(r"共有\s*(\d+)\s*条数据")
_PAGE_LINK_RE = re.compile(r"[?&]page=(\d+)")

# Polite defaults tuned for yckceo.com's IP-level CC firewall.
YCKCEO_DEFAULT_WORKERS = 1
YCKCEO_DEFAULT_INTERVAL = 1.0
YCKCEO_DEFAULT_RETRIES = 3
YCKCEO_DEFAULT_BACKOFF_BASE = 5.0
YCKCEO_PAGE_SIZE = 100


@dataclass(frozen=True)
class YckceoTemplate:
    origin: str
    kind: str

    def index_url(self, page: int = 1) -> str:
        base = f"{self.origin}/yuedu/{self.kind}/index.html"
        return base if page <= 1 else f"{base}?page={page}"


@dataclass(frozen=True)
class YckceoIndexPage:
    page: int
    ids: tuple[int, ...]
    total_count: int | None
    total_pages: int

    @property
    def max_id(self) -> int | None:
        return max(self.ids) if self.ids else None

    @property
    def tail_min_id(self) -> int | None:
        """Lower boundary of the page, immune to recently-edited older items bumped to top."""
        if not self.ids:
            return None
        tail = self.ids[-5:] if len(self.ids) >= 5 else self.ids
        return min(tail)


@dataclass(frozen=True)
class YckceoDiscoveryPlan:
    template: YckceoTemplate
    new_ids: tuple[int, ...]
    history_ids: tuple[int, ...]
    reached_end_of_history: bool
    pages_fetched: int
    total_live_reported: int | None


class HostPacer:
    """Thread-safe minimum-interval rate pacer shared across all workers on one host."""

    def __init__(self, min_interval: float) -> None:
        self._interval = max(0.0, float(min_interval))
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    @property
    def min_interval(self) -> float:
        return self._interval

    def ensure_min_interval(self, min_interval: float) -> None:
        val = max(0.0, float(min_interval))
        with self._lock:
            if val > self._interval:
                self._interval = val

    def wait(self) -> None:
        if self._interval <= 0:
            return
        while True:
            with self._lock:
                now = time.monotonic()
                if now >= self._next_allowed:
                    self._next_allowed = now + self._interval
                    return
                # Reserve or wait until the cooldown/slot expires.
                sleep_for = self._next_allowed - now
            if sleep_for > 0:
                time.sleep(sleep_for)

    def penalize(self, cooldown_seconds: float) -> None:
        """Push back the shared schedule for ALL workers on this host after a reset/429."""
        if cooldown_seconds <= 0:
            return
        with self._lock:
            target = time.monotonic() + float(cooldown_seconds)
            if target > self._next_allowed:
                self._next_allowed = target


_HOST_PACERS: dict[str, HostPacer] = {}
_HOST_PACERS_LOCK = threading.Lock()


def normalize_pacer_host(url_or_host: str) -> str:
    """Extract a normalized host key (stripping leading ``www.``) for shared rate limiting."""
    raw = (url_or_host or "").strip()
    if "://" in raw:
        host = (urlsplit(raw).hostname or "").strip().lower().rstrip(".")
    else:
        host = raw.lower().rstrip(".")
    if host.startswith("www."):
        host = host[4:]
    return host


def get_host_pacer(url_or_host: str, min_interval: float) -> HostPacer:
    """Return the process-wide shared :class:`HostPacer` for ``url_or_host``.

    When ``min_interval <= 0`` (e.g. unit tests), returns a private no-op pacer so
    tests never mutate global state.
    """
    interval = max(0.0, float(min_interval))
    host = normalize_pacer_host(url_or_host)
    if interval <= 0 or not host:
        return HostPacer(0.0)
    with _HOST_PACERS_LOCK:
        pacer = _HOST_PACERS.get(host)
        if pacer is None:
            pacer = HostPacer(interval)
            _HOST_PACERS[host] = pacer
        else:
            pacer.ensure_min_interval(interval)
        return pacer


def reset_host_pacers() -> None:
    """Clear all process-wide host pacers (for tests)."""
    with _HOST_PACERS_LOCK:
        _HOST_PACERS.clear()


def parse_yckceo_template(url: str) -> YckceoTemplate | None:
    """Return a :class:`YckceoTemplate` when ``url`` matches a supported yckceo `{id}` URL."""
    match = _YCKCEO_TEMPLATE_RE.match((url or "").strip())
    if not match:
        return None
    return YckceoTemplate(origin=match.group(1), kind=match.group(2).lower())


def parse_yckceo_index_html(html: str, kind: str, page: int = 1) -> YckceoIndexPage:
    """Extract deduplicated live IDs and pagination metadata from a yckceo index HTML page."""
    id_pattern = re.compile(rf"/yuedu/{re.escape(kind)}/content/id/(\d+)\.html")
    seen: dict[int, None] = {}
    for raw_id in id_pattern.findall(html):
        seen.setdefault(int(raw_id), None)
    ids = tuple(seen.keys())

    total_match = _TOTAL_COUNT_RE.search(html)
    total_count = int(total_match.group(1)) if total_match else None

    page_nums = [int(p) for p in _PAGE_LINK_RE.findall(html)]
    total_pages = max([1, page, *page_nums])
    if total_count is not None and total_count > 0:
        total_pages = max(total_pages, math.ceil(total_count / YCKCEO_PAGE_SIZE))

    return YckceoIndexPage(
        page=page,
        ids=ids,
        total_count=total_count,
        total_pages=total_pages,
    )


def fetch_yckceo_index_page(
    template: YckceoTemplate,
    page: int,
    *,
    timeout: int = 30,
    session: requests.Session | None = None,
    pacer: HostPacer | None = None,
    max_retries: int = YCKCEO_DEFAULT_RETRIES,
    backoff_base: float = YCKCEO_DEFAULT_BACKOFF_BASE,
    validate_fn: Callable[[str], None] | None = None,
    headers: dict[str, str] | None = None,
) -> YckceoIndexPage:
    """Fetch and parse one yckceo HTML index page with polite pacing and CC cooldown retry."""
    url = template.index_url(page)
    if validate_fn is not None:
        validate_fn(url)

    getter = session.get if session is not None else requests.get
    attempt = 0
    while True:
        if pacer is not None:
            pacer.wait()
        try:
            kwargs: dict[str, Any] = {"timeout": timeout}
            if session is None and headers:
                kwargs["headers"] = headers
            with getter(url, **kwargs) as resp:
                resp.raise_for_status()
                html = resp.text
            return parse_yckceo_index_html(html, template.kind, page=page)
        except Exception as exc:
            retryable = isinstance(exc, (requests.Timeout, requests.ConnectionError)) or (
                isinstance(exc, requests.HTTPError)
                and exc.response is not None
                and exc.response.status_code in (408, 425, 429, 500, 502, 503, 504, 520, 521, 522)
            )
            if retryable and attempt < max_retries:
                attempt += 1
                cooldown = backoff_base * (2 ** (attempt - 1))
                if cooldown > 0:
                    if pacer is not None and pacer.min_interval > 0:
                        pacer.penalize(cooldown)
                    else:
                        time.sleep(cooldown)
                continue
            raise


def discover_yckceo_plan(
    template: YckceoTemplate,
    *,
    start_id: int,
    original_stop: int,
    history_start_cursor: int,
    run_incremental: bool,
    run_history: bool,
    history_limit: int,
    max_new_ids: int,
    fetch_page_fn: Callable[[int], YckceoIndexPage],
    on_progress: Callable[[int, int, str], None] | None = None,
) -> YckceoDiscoveryPlan:
    """Discover exact live IDs for Phase 1 (incremental) and Phase 2 (history backfill).

    Uses ``page=1`` for fresh incremental IDs and binary search over ``[2, total_pages]``
    to jump directly to ``history_start_cursor`` without crawling intermediate pages.
    """
    cache: dict[int, YckceoIndexPage] = {}

    def _get_page(p: int) -> YckceoIndexPage:
        if p not in cache:
            cache[p] = fetch_page_fn(p)
            if on_progress is not None:
                pg = cache[p]
                total_hint = (
                    f"，站点共 {pg.total_count} 个存活源" if pg.total_count is not None else ""
                )
                on_progress(
                    0,
                    max(1, history_limit if history_limit > 0 else 100),
                    f"正在从源仓库列表页发现存活 ID（第 {p}/{pg.total_pages} 页{total_hint}）…",
                )
        return cache[p]

    first = _get_page(1)
    total_pages = first.total_pages
    total_reported = first.total_count

    # ---- Phase 1 discovery: live IDs >= original_stop ----
    new_ids_set: set[int] = set()
    if run_incremental and max_new_ids > 0:
        p = 1
        while p <= total_pages:
            pg = _get_page(p)
            for sid in pg.ids:
                if sid >= original_stop:
                    new_ids_set.add(sid)
            if len(new_ids_set) >= max_new_ids:
                break
            # Stop once the page's lower boundary drops below original_stop.
            if pg.tail_min_id is None or pg.tail_min_id < original_stop:
                break
            p += 1

    new_ids = tuple(sorted(new_ids_set)[:max_new_ids]) if new_ids_set else ()

    # ---- Phase 2 discovery: live IDs in [start_id, history_start_cursor) ----
    history_ids_set: set[int] = set()
    reached_end = False

    if run_history:
        if history_start_cursor <= start_id:
            reached_end = True
        else:
            # Seed with any matching IDs already seen on cached pages (e.g. bumped items on page 1)
            for pg in cache.values():
                for sid in pg.ids:
                    if start_id <= sid < history_start_cursor:
                        history_ids_set.add(sid)

            # Locate the first page whose tail_min_id drops below history_start_cursor
            if total_pages == 1 or (
                first.tail_min_id is not None and first.tail_min_id < history_start_cursor
            ):
                start_page = 1
            elif total_pages <= 5:
                start_page = 2
                while start_page < total_pages:
                    pg = _get_page(start_page)
                    for sid in pg.ids:
                        if start_id <= sid < history_start_cursor:
                            history_ids_set.add(sid)
                    if pg.tail_min_id is None or pg.tail_min_id < history_start_cursor:
                        break
                    start_page += 1
            else:
                lo, hi = 2, total_pages
                while lo < hi:
                    mid = (lo + hi) // 2
                    mid_pg = _get_page(mid)
                    for sid in mid_pg.ids:
                        if start_id <= sid < history_start_cursor:
                            history_ids_set.add(sid)
                    if (
                        mid_pg.tail_min_id is not None
                        and mid_pg.tail_min_id >= history_start_cursor
                    ):
                        lo = mid + 1
                    else:
                        hi = mid
                start_page = lo
                # Include one previous page if boundary page max_id is already below cursor
                boundary_pg = _get_page(start_page)
                if (
                    start_page > 1
                    and boundary_pg.max_id is not None
                    and boundary_pg.max_id < history_start_cursor
                ):
                    prev_pg = _get_page(start_page - 1)
                    for sid in prev_pg.ids:
                        if start_id <= sid < history_start_cursor:
                            history_ids_set.add(sid)

            cur_page = start_page
            last_pg = _get_page(cur_page)
            while cur_page <= total_pages:
                pg = _get_page(cur_page)
                last_pg = pg
                for sid in pg.ids:
                    if start_id <= sid < history_start_cursor:
                        history_ids_set.add(sid)

                if not pg.ids:
                    reached_end = True
                    break
                if pg.max_id is not None and pg.max_id < start_id:
                    reached_end = True
                    break
                if history_limit > 0 and len(history_ids_set) >= history_limit:
                    top_k = sorted(history_ids_set, reverse=True)[:history_limit]
                    if pg.tail_min_id is None or pg.tail_min_id <= top_k[-1]:
                        break
                if cur_page >= total_pages:
                    reached_end = True
                    break
                cur_page += 1

            sorted_hist = sorted(history_ids_set, reverse=True)
            if history_limit > 0 and len(sorted_hist) > history_limit:
                history_ids = tuple(sorted_hist[:history_limit])
                reached_end = False
            else:
                history_ids = tuple(sorted_hist)
                if not reached_end:
                    reached_end = cur_page >= total_pages or (
                        last_pg.max_id is not None and last_pg.max_id < start_id
                    )
    else:
        history_ids = ()

    return YckceoDiscoveryPlan(
        template=template,
        new_ids=new_ids,
        history_ids=history_ids if run_history and history_start_cursor > start_id else (),
        reached_end_of_history=reached_end,
        pages_fetched=len(cache),
        total_live_reported=total_reported,
    )
