"""候选源池：运行时只从数据库加载规则，本地归档仅供显式迁移。

**不要把采集侧的 `status==2` 当作可用性依据。** 那个标记只代表某次 GET 过站点首页
（`source/check/task.py` 从头到尾不碰 `searchUrl`），实测 150 个 `status==2` 的源
里只有 6 个能从搜索走到正文。这里只拿它当一个很弱的排序加分项，真正的筛选靠
`record_source_result()` 积累出来的实跑结果。
"""

import os
import threading
import time
from collections import OrderedDict
from typing import Any, Dict, Iterator, List, Optional, Tuple
from urllib.parse import urlsplit, urlunsplit

from farlog import getLogger

from ..engine import SourceSpec, load_source
from ..engine.js import default_js_runtime
from ..manage.download.core.store import LocalSourceStore
from ..manage.source.storage import add_source_detail_urls_batch, load_source_detail_url_map
from ..manage.utils import url_to_hostname
from .merge import (
    compute_candidate_quality,
    compute_semantic_md5,
    strip_storage_bloat,
)
from .storage import (
    ReaderSourceCandidate,
    ReaderSourceMaster,
    ReaderSourcePref,
    get_session_factory,
    get_source_json,
    get_source_json_batch,
    iter_source_json,
    list_source_prefs,
    upsert_source_candidates,
    upsert_source_prefs,
)

logger = getLogger("funread")

#  采集侧「首页可达」的标记值。只当排序加分，不当过滤条件。
SOURCE_STATUS_AVAILABLE = 2

#  一次写库的批大小。全量扫描有上万条，攒批比逐条 commit 快一个数量级。
SCAN_BATCH_SIZE = 500
_INGEST_LOCK = threading.Lock()
SPEC_CACHE_SECONDS = 60
MAX_SPEC_CACHE = 512


def _rss_identity(url: str) -> str:
    parsed = urlsplit(url.strip())
    return urlunsplit(
        (parsed.scheme.lower(), parsed.netloc.lower(), parsed.path.rstrip("/"), parsed.query, "")
    )


class SourceRegistry:
    """按 url_id 装载源，并维护候选池。

    `source_type` 是 `"book"` 或 `"rss"`，决定数据库分区及旧归档子目录。
    """

    def __init__(
        self,
        cache_root: Optional[str] = None,
        source_type: str = "book",
        database_url: Optional[str] = None,
    ):
        if cache_root is None:
            from funread.base.config import resolve_cache_root

            cache_root = resolve_cache_root()
        self.cache_root = cache_root
        self.source_type = source_type
        self.database_url = database_url
        self._store: Optional[LocalSourceStore] = None
        self._spec_lock = threading.Lock()
        self._specs: "OrderedDict[int, Tuple[float, SourceSpec]]" = OrderedDict()

    @property
    def store(self) -> LocalSourceStore:
        if self._store is None:
            self._store = LocalSourceStore(path=self.cache_root, cate1=self.source_type)
        return self._store

    # ------------------------------------------------------------------ 装载

    def load_spec(self, url_id: int) -> Optional[SourceSpec]:
        """按 url_id 取归一化后的源。取不到 / 解析不了都返回 None。

        成功结果短时 LRU 缓存（线程安全、容量有界）；缺失不缓存，其他服务器入库后即可被看见。
        """
        key = int(url_id)
        now = time.monotonic()
        with self._spec_lock:
            cached = self._specs.get(key)
            if cached is not None:
                if now - cached[0] < SPEC_CACHE_SECONDS:
                    self._specs.move_to_end(key)
                    return cached[1]
                self._specs.pop(key, None)

        spec = self._load_spec_uncached(key)
        with self._spec_lock:
            if spec is not None:
                self._specs[key] = (time.monotonic(), spec)
                self._specs.move_to_end(key)
                while len(self._specs) > MAX_SPEC_CACHE:
                    self._specs.popitem(last=False)
            else:
                self._specs.pop(key, None)
        return spec

    def _load_spec_uncached(self, url_id: int) -> Optional[SourceSpec]:
        data = get_source_json(self.source_type, url_id, self.database_url)
        if data is None:
            return None
        try:
            return load_source(data, source_type=self.source_type)
        except Exception as exc:
            logger.debug(f"Failed to load source {self.source_type}/{url_id}: {exc}")
            return None

    def invalidate(self, url_id: Optional[int] = None) -> None:
        """丢掉内存缓存。`url_id` 为空时整体丢。"""
        with self._spec_lock:
            if url_id is None:
                self._specs.clear()
            else:
                self._specs.pop(int(url_id), None)

    # ------------------------------------------------------------------ 扫描

    def iter_archive(self) -> Iterator[Tuple[int, Dict[str, Any]]]:
        """遍历归档，产出 `(url_id, 包装对象)`。坏文件跳过。"""
        root = os.path.join(self.cache_root, self.source_type, "source")
        if not os.path.isdir(root):
            return
        for dir_path, _, files in os.walk(root):
            for name in sorted(files):
                if not name.endswith(".json"):
                    continue
                stem = name[:-5]
                if not stem.isdigit():
                    continue
                url_id = int(stem)
                data = self.store.load_by_url_id(url_id)
                if data is None:
                    continue
                yield url_id, data

    def _verdict(
        self, url_id: int, data: Dict[str, Any], stats: Dict[str, int]
    ) -> Optional[Dict[str, Any]]:
        try:
            spec = load_source(data, source_type=self.source_type)
        except Exception as exc:
            logger.debug(f"Failed to load source {self.source_type}/{url_id}: {exc}")
            return None
        is_complete = spec.is_complete
        needs_js = spec.needs_js()
        web_view = spec.is_web_view
        has_explore = bool(
            any(kind.url for kind in spec.explore_kinds())
            and (
                spec.has_rule("ruleExplore", "bookList") or spec.has_rule("ruleSearch", "bookList")
            )
        )
        js_available = self.source_type == "book" and default_js_runtime().available()
        enabled = bool(is_complete and (not needs_js or js_available) and not web_view)
        for field, present in (
            ("complete", is_complete),
            ("needs_js", needs_js),
            ("web_view", web_view),
            ("has_explore", has_explore and enabled),
            ("enabled", enabled),
        ):
            stats[field] += int(present)
        return {
            "source_type": self.source_type,
            "url_id": url_id,
            "name": (spec.name or "")[:255],
            # 归档可能含数百份重复候选；只保存解析器选中的那份规则。
            "source_json": {
                key: value
                for key, value in spec.raw.items()
                if key not in ("bookSourceComment", "sourceComment")
            },
            "enabled": enabled,
            "weight": 1 if data.get("status") == SOURCE_STATUS_AVAILABLE else 0,
            "is_complete": is_complete,
            "needs_js": needs_js,
            "has_explore": has_explore,
        }

    def ingest(
        self,
        payloads: List[Any],
        *,
        origin_label: str = "collect",
        protect_active: bool = True,
        auto_consolidate: bool = True,
    ) -> int:
        """Persist rules from downloaded Legado lists using existing source IDs.

        采集后的候选处理遵循三条铁律：
        1. L0 语义去重后，同一站点的所有实质不同版本都会保留在 `reader_source_candidates`，
           不再只留 1 条、丢掉其余版本；
        2. 若当前生效规则已人工锁定（`manual_locked`）或近期实测可用（`last_test_ok=True`
           或有 `last_ok_at` 且 `fail_count==0`），新版本只进候选池等待合并，绝不盲目覆盖；
        3. `auto_consolidate=True`（默认）时，对本次新增候选且命中多候选或已有主源的站点，
           自动执行纯本地的主源/副源字段收敛（零网络请求）：等价变体当场吸收淘汰，新发现页
           分类与去广告正则自动并入主源，仅真正的核心规则差异留在冲突队列等待巡检测活。
        """
        with _INGEST_LOCK:
            return self._ingest_locked(
                payloads,
                origin_label=origin_label,
                protect_active=protect_active,
                auto_consolidate=auto_consolidate,
            )

    def _ingest_locked(
        self,
        payloads: List[Any],
        *,
        origin_label: str = "collect",
        protect_active: bool = True,
        auto_consolidate: bool = True,
    ) -> int:
        from sqlalchemy import func, select

        url_key = "bookSourceUrl" if self.source_type == "book" else "sourceUrl"
        url_map = load_source_detail_url_map(self.source_type, self.database_url)
        if self.source_type == "rss":
            for url_id, saved in iter_source_json("rss", self.database_url):
                raw_url = saved.get("sourceUrl")
                if isinstance(raw_url, str):
                    url_map.setdefault(_rss_identity(raw_url), url_id)

        # identity -> {semantic_md5: (quality_tuple, quality_score, cleaned_source, spec)}
        grouped: Dict[
            str,
            Dict[
                str,
                Tuple[Tuple[bool, bool, bool, bool, int], int, Dict[str, Any], SourceSpec],
            ],
        ] = {}
        stats = dict.fromkeys(("complete", "needs_js", "web_view", "has_explore", "enabled"), 0)

        for payload in payloads:
            if isinstance(payload, list):
                items = payload
            elif isinstance(payload, dict):
                items = next(
                    (
                        payload[key]
                        for key in ("list", "data")
                        if isinstance(payload.get(key), list)
                    ),
                    [payload],
                )
            else:
                continue
            for source in items:
                if not isinstance(source, dict):
                    continue
                raw_url = source.get(url_key)
                hostname = url_to_hostname(raw_url) if isinstance(raw_url, str) else None
                if not hostname:
                    continue
                identity = _rss_identity(raw_url) if self.source_type == "rss" else hostname
                try:
                    spec = load_source(source, source_type=self.source_type)
                except Exception:
                    continue
                cleaned = strip_storage_bloat(spec.raw)
                md5 = compute_semantic_md5(cleaned, source_type=self.source_type)
                quality_tuple = (
                    spec.is_complete,
                    not spec.is_web_view,
                    not spec.needs_js(),
                    bool(
                        any(kind.url for kind in spec.explore_kinds())
                        and spec.has_rule("ruleExplore", "bookList")
                    ),
                    len(spec.raw),
                )
                quality_score = compute_candidate_quality(spec)
                bucket = grouped.setdefault(identity, {})
                if md5 not in bucket or quality_tuple > bucket[md5][0]:
                    bucket[md5] = (quality_tuple, quality_score, cleaned, spec)

        if not grouped:
            return 0

        missing_identities = [identity for identity in grouped if identity not in url_map]
        if missing_identities:
            created_map = add_source_detail_urls_batch(
                missing_identities, self.source_type, database_url=self.database_url
            )
            url_map.update(created_map)
        identity_to_id: Dict[str, int] = {
            identity: int(url_map[identity]) for identity in grouped if identity in url_map
        }

        # 读取已有生效规则、已建主源集合与活跃候选计数，用于保护生效源与避免主源重复快照
        existing_prefs: Dict[int, ReaderSourcePref] = {}
        existing_masters: set[int] = set()
        existing_active_counts: Dict[int, int] = {}
        all_ids = list(identity_to_id.values())
        session_factory = get_session_factory(self.database_url)
        with session_factory() as session:
            for start in range(0, len(all_ids), 500):
                chunk = all_ids[start : start + 500]
                for pref in session.execute(
                    select(ReaderSourcePref).where(
                        ReaderSourcePref.source_type == self.source_type,
                        ReaderSourcePref.url_id.in_(chunk),
                    )
                ).scalars():
                    existing_prefs[int(pref.url_id)] = pref
                for mid in session.execute(
                    select(ReaderSourceMaster.url_id).where(
                        ReaderSourceMaster.source_type == self.source_type,
                        ReaderSourceMaster.url_id.in_(chunk),
                    )
                ).scalars():
                    existing_masters.add(int(mid))
                for uid_val, cnt_val in session.execute(
                    select(ReaderSourceCandidate.url_id, func.count(ReaderSourceCandidate.id))
                    .where(
                        ReaderSourceCandidate.source_type == self.source_type,
                        ReaderSourceCandidate.url_id.in_(chunk),
                        ReaderSourceCandidate.status.notin_(("rejected", "merged")),
                    )
                    .group_by(ReaderSourceCandidate.url_id)
                ).all():
                    existing_active_counts[int(uid_val)] = int(cnt_val)

        rows: Dict[int, Dict[str, Any]] = {}
        candidate_records: List[Dict[str, Any]] = []
        protected_by_uid: Dict[int, bool] = {}

        for identity, variants in grouped.items():
            url_id = identity_to_id[identity]
            sorted_variants = sorted(variants.items(), key=lambda kv: kv[1][0], reverse=True)
            best_md5, (_, _, best_source, _) = sorted_variants[0]
            existing = existing_prefs.get(url_id)
            has_master = url_id in existing_masters

            is_protected = bool(
                protect_active
                and existing is not None
                and existing.source_json is not None
                and (
                    existing.manual_locked
                    or existing.last_test_ok is True
                    or (existing.last_ok_at is not None and int(existing.fail_count or 0) == 0)
                )
            )
            protected_by_uid[url_id] = is_protected
            # 已有主源且启用自动收敛时，禁止用单条新采集的原始规则直接冲掉主源拼装出的生效规则，
            # 交由随后的 consolidate_site_candidates 将新旧规则安全合并后再回写生效源。
            skip_raw_pref_overwrite = is_protected or (
                auto_consolidate and has_master and existing is not None
            )

            # 已有主源且仍有活跃候选时，不再把拼装后的 pref 重复回插为 snapshot:previous 幽灵候选
            if (
                existing is not None
                and existing.source_json is not None
                and not (has_master and existing_active_counts.get(url_id, 0) > 0)
            ):
                prev_cleaned = strip_storage_bloat(existing.source_json)
                prev_md5 = compute_semantic_md5(prev_cleaned, source_type=self.source_type)
                try:
                    prev_spec = load_source(prev_cleaned, source_type=self.source_type)
                    prev_quality = compute_candidate_quality(prev_spec)
                except Exception:
                    prev_quality = 0
                candidate_records.append(
                    {
                        "source_type": self.source_type,
                        "url_id": url_id,
                        "semantic_md5": prev_md5,
                        "name": (existing.name or "")[:255],
                        "origin_label": "active:protected" if is_protected else "snapshot:previous",
                        "source_json": prev_cleaned,
                        "is_complete": bool(existing.is_complete),
                        "needs_js": bool(existing.needs_js),
                        "has_explore": bool(existing.has_explore),
                        "quality_score": prev_quality,
                        "status": "promoted" if is_protected else "pending",
                    }
                )

            if not skip_raw_pref_overwrite:
                row = self._verdict(url_id, best_source, stats)
                if row is not None:
                    rows[url_id] = row

            for md5, (_, quality_score, cleaned, spec) in sorted_variants:
                has_explore = bool(
                    any(kind.url for kind in spec.explore_kinds())
                    and (
                        spec.has_rule("ruleExplore", "bookList")
                        or spec.has_rule("ruleSearch", "bookList")
                    )
                )
                candidate_records.append(
                    {
                        "source_type": self.source_type,
                        "url_id": url_id,
                        "semantic_md5": md5,
                        "name": (spec.name or "")[:255],
                        "origin_label": origin_label,
                        "source_json": cleaned,
                        "is_complete": bool(spec.is_complete),
                        "needs_js": bool(spec.needs_js()),
                        "has_explore": has_explore,
                        "quality_score": quality_score,
                        "status": "promoted"
                        if (not skip_raw_pref_overwrite and md5 == best_md5)
                        else "pending",
                    }
                )

        values = list(rows.values())
        for start in range(0, len(values), SCAN_BATCH_SIZE):
            upsert_source_prefs(
                values[start : start + SCAN_BATCH_SIZE], database_url=self.database_url
            )
        inserted_url_ids: set[int] = set()
        for start in range(0, len(candidate_records), SCAN_BATCH_SIZE):
            res = upsert_source_candidates(
                candidate_records[start : start + SCAN_BATCH_SIZE],
                database_url=self.database_url,
            )
            inserted_url_ids.update(int(uid) for uid in res.get("inserted_url_ids", ()))

        # 对本次有新候选写入且存在多候选或已有主源的站点，自动执行纯本地增量收敛
        if auto_consolidate and inserted_url_ids:
            to_consolidate: list[int] = []
            touched_list = sorted(inserted_url_ids)
            with session_factory() as session:
                for start in range(0, len(touched_list), 500):
                    chunk = touched_list[start : start + 500]
                    for uid_val, cnt_val in session.execute(
                        select(ReaderSourceCandidate.url_id, func.count(ReaderSourceCandidate.id))
                        .where(
                            ReaderSourceCandidate.source_type == self.source_type,
                            ReaderSourceCandidate.url_id.in_(chunk),
                            ReaderSourceCandidate.status.notin_(("rejected", "merged")),
                        )
                        .group_by(ReaderSourceCandidate.url_id)
                    ).all():
                        uid_i = int(uid_val)
                        if int(cnt_val) >= 2 or uid_i in existing_masters:
                            to_consolidate.append(uid_i)

            if to_consolidate:
                from concurrent.futures import ThreadPoolExecutor

                from ...base.config import is_sqlite_url, resolve_database_url
                from .consolidate import consolidate_site_candidates

                def _consolidate_one(uid_i: int) -> None:
                    try:
                        consolidate_site_candidates(
                            self.source_type,
                            uid_i,
                            dry_run=False,
                            apply_to_active=not protected_by_uid.get(uid_i, False),
                            database_url=self.database_url,
                        )
                    except Exception as exc:
                        logger.warning(
                            f"Auto-consolidate skipped for {self.source_type}/{uid_i}: {exc}"
                        )

                resolved_db = self.database_url or resolve_database_url()
                if len(to_consolidate) > 1 and not is_sqlite_url(resolved_db):
                    # 远端 PG/MySQL 单次 RTT 较高，并发归并独立站点可降耗时约 8x；SQLite 保持串行避免写锁冲突
                    max_workers = min(8, len(to_consolidate))
                    with ThreadPoolExecutor(max_workers=max_workers) as pool:
                        list(pool.map(_consolidate_one, to_consolidate))
                else:
                    for uid_i in to_consolidate:
                        _consolidate_one(uid_i)

        self.invalidate()
        return len(grouped)

    def scan(self, limit: Optional[int] = None) -> Dict[str, int]:
        """只重算数据库里已有的规则，不读取本机归档。

        只写静态字段（`name`/`enabled`/`weight`/`is_complete`/`needs_js`），
        **不碰** `fail_count`/`last_ok_at`/`last_error` —— 那些是实跑积累下来的，
        重扫一次不该把它们抹掉。
        """
        with _INGEST_LOCK:
            return self._scan_locked(limit, archive=False)

    def import_archive(self, limit: Optional[int] = None) -> Dict[str, int]:
        """一次性迁移旧归档；服务接口不会调用。"""
        with _INGEST_LOCK:
            return self._scan_locked(limit, archive=True)

    def _scan_locked(self, limit: Optional[int], *, archive: bool) -> Dict[str, int]:
        stats = {
            "scanned": 0,
            "complete": 0,
            "needs_js": 0,
            "web_view": 0,
            "has_explore": 0,
            "enabled": 0,
        }
        batch: List[Dict[str, Any]] = []
        seen: set[int] = set()
        source_rows = (
            self.iter_archive()
            if archive
            else iter_source_json(self.source_type, self.database_url)
        )
        for url_id, data in source_rows:
            if limit is not None and stats["scanned"] >= limit:
                break
            if url_id in seen:
                continue
            seen.add(url_id)
            stats["scanned"] += 1
            row = self._verdict(url_id, data, stats)
            if row is None:
                continue
            batch.append(row)
            if len(batch) >= SCAN_BATCH_SIZE:
                upsert_source_prefs(batch, database_url=self.database_url)
                batch = []

        if batch:
            upsert_source_prefs(batch, database_url=self.database_url)
        self.invalidate()
        logger.info(f"Reader registry scan finished: {stats}")
        return stats

    # ------------------------------------------------------------------ 选源

    def prefs(
        self,
        limit: Optional[int] = None,
        explore_only: bool = False,
    ) -> List[ReaderSourcePref]:
        return list_source_prefs(
            source_type=self.source_type,
            enabled_only=True,
            limit=limit,
            explore_only=explore_only,
            with_rules_only=True,
            database_url=self.database_url,
        )

    def candidates(self, limit: int = 20) -> List[Tuple[int, SourceSpec]]:
        """取前 `limit` 个真能装载的源。"""
        picked: List[Tuple[int, SourceSpec]] = []
        for item in self.iter_candidates():
            picked.append(item)
            if len(picked) >= limit:
                break
        return picked

    def iter_candidates(self) -> Iterator[Tuple[int, SourceSpec]]:
        """按候选池顺序惰性产出 `(url_id, spec)`，跳过装载不出来的。

        按 64 条为一批预加载未命中缓存的规则 JSON（消除冷缓存下数百次 N+1 查库），
        同时避免一次性把全库上万条规则读进内存。

        顺序来自 `list_source_prefs` 的 ORDER BY：**实跑成功过的排最前**。所以用得
        越久，搜索命中得越快 —— 能用的源会浮到池子顶部。
        """
        prefs = self.prefs(limit=None)
        batch_size = 64
        for start in range(0, len(prefs), batch_size):
            chunk = prefs[start : start + batch_size]
            now = time.monotonic()
            missing_ids: list[int] = []
            with self._spec_lock:
                for pref in chunk:
                    uid = int(pref.url_id)
                    cached = self._specs.get(uid)
                    if cached is None or now - cached[0] >= SPEC_CACHE_SECONDS:
                        missing_ids.append(uid)
            if missing_ids:
                raw_map = get_source_json_batch(
                    self.source_type, missing_ids, database_url=self.database_url
                )
                loaded_now = time.monotonic()
                with self._spec_lock:
                    for uid in missing_ids:
                        data = raw_map.get(uid)
                        if data is None:
                            self._specs.pop(uid, None)
                            continue
                        try:
                            spec = load_source(data, source_type=self.source_type)
                        except Exception as exc:
                            logger.debug(f"Failed to load source {self.source_type}/{uid}: {exc}")
                            self._specs.pop(uid, None)
                            continue
                        self._specs[uid] = (loaded_now, spec)
                        self._specs.move_to_end(uid)
                    while len(self._specs) > MAX_SPEC_CACHE:
                        self._specs.popitem(last=False)

            for pref in chunk:
                uid = int(pref.url_id)
                with self._spec_lock:
                    cached = self._specs.get(uid)
                    spec = cached[1] if cached is not None else None
                if spec is None:
                    continue
                yield uid, spec


__all__ = ["SCAN_BATCH_SIZE", "SOURCE_STATUS_AVAILABLE", "SourceRegistry"]
