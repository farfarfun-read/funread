"""独立并发源池巡检与冲突赛马引擎（离线调度 / CLI 专用，不占用 API HTTP 线程池）。

支持两类可断点续跑的批量巡检任务：
1. `patrol_source_pool`：按域名限速并发测活 `reader_source_prefs` 中未测（`last_test_ok IS NULL`）
   或最久未测的启用源，结果实时写回 `record_source_test`，可选连续失败自动停用；
2. `patrol_conflict_sites`：针对合并工作台剩余的核心冲突站点（活跃候选 ≥ 2 且未人工锁定），
   执行主源+增量拼装后的 L1 并发赛马、自动晋升最快可用胜者并淘汰失败候选。
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

from farlog import getLogger
from sqlalchemy import select, update

from ..engine import load_source
from .consolidate import consolidate_site_candidates, materialize_candidate_rules
from .merge import (
    compute_candidate_quality,
    compute_semantic_md5,
    probe_source_rules,
    race_candidate_rules,
)
from .storage import (
    ReaderSourcePref,
    get_session_factory,
    get_source_json_batch,
    get_source_master,
    list_source_candidates,
    promote_source_rules,
    query_merge_queue,
    record_candidate_probe,
    record_source_test,
    set_candidate_status,
)

logger = getLogger("funread")


@dataclass
class PatrolPoolReport:
    source_type: str
    probed: int = 0
    passed: int = 0
    failed: int = 0
    disabled: int = 0
    elapsed_s: float = 0.0


@dataclass
class PatrolConflictsReport:
    source_type: str
    sites_processed: int = 0
    resolved_l1: int = 0
    unresolved: int = 0
    skipped_locked: int = 0
    rejected_candidates: int = 0
    elapsed_s: float = 0.0


class _DomainCooldown:
    """线程安全的按域名最小间隔控制器，防止并发探测打爆同一目标站。"""

    def __init__(self, min_interval_s: float = 3.0) -> None:
        self._min_interval = max(0.0, float(min_interval_s))
        self._lock = threading.Lock()
        self._next_allowed: dict[str, float] = {}

    def wait(self, domain: str) -> None:
        if self._min_interval <= 0 or not domain:
            return
        with self._lock:
            now = time.monotonic()
            ready_at = self._next_allowed.get(domain, 0.0)
            wait_s = max(0.0, ready_at - now)
            self._next_allowed[domain] = max(now, ready_at) + self._min_interval
        if wait_s > 0:
            time.sleep(wait_s)


def _extract_domain(raw: dict[str, Any], source_type: str) -> str:
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    raw_url = str(raw.get(url_key) or "").strip()
    if not raw_url:
        return ""
    try:
        return (urlsplit(raw_url).hostname or "").lower()
    except Exception:
        return ""


def patrol_source_pool(
    source_type: str = "book",
    *,
    limit: int = 100,
    workers: int = 12,
    untested_only: bool = True,
    keyword: str = "斗破",
    domain_cooldown_s: float = 3.0,
    disable_after_failures: Optional[int] = None,
    database_url: Optional[str] = None,
    on_progress: Optional[Callable[[int, int, PatrolPoolReport], None]] = None,
) -> PatrolPoolReport:
    """每批优先测新源，开启复巡时为最久未测的已测源预留约两成名额。"""
    t0 = time.monotonic()
    report = PatrolPoolReport(source_type=source_type)
    session_factory = get_session_factory(database_url)

    with session_factory() as session:
        stmt = (
            select(
                ReaderSourcePref.url_id,
                ReaderSourcePref.manual_locked,
                ReaderSourcePref.test_count,
                ReaderSourcePref.test_ok_count,
            )
            .where(
                ReaderSourcePref.source_type == source_type,
                ReaderSourcePref.enabled.is_(True),
                ReaderSourcePref.source_json.is_not(None),
            )
            .order_by(
                ReaderSourcePref.last_test_at.is_(None).desc(),
                ReaderSourcePref.last_test_at.asc(),
                ReaderSourcePref.url_id.asc(),
            )
        )
        capacity = max(1, int(limit))
        if untested_only:
            rows = session.execute(
                stmt.where(ReaderSourcePref.last_test_at.is_(None)).limit(capacity)
            ).all()
        else:
            revisits = session.execute(
                stmt.where(ReaderSourcePref.last_test_at.is_not(None)).limit(capacity // 5)
            ).all()
            rows = (
                revisits
                + session.execute(
                    stmt.where(
                        ReaderSourcePref.url_id.not_in([row.url_id for row in revisits])
                    ).limit(capacity - len(revisits))
                ).all()
            )

    if not rows:
        report.elapsed_s = round(time.monotonic() - t0, 2)
        return report

    meta_by_uid = {
        int(r[0]): {
            "manual_locked": bool(r[1]),
            "test_count": int(r[2] or 0),
            "test_ok_count": int(r[3] or 0),
        }
        for r in rows
    }
    url_ids = [int(r[0]) for r in rows]
    raw_map = get_source_json_batch(source_type, url_ids, database_url=database_url)
    limiter = _DomainCooldown(min_interval_s=domain_cooldown_s)
    total = len(url_ids)

    def _probe_one(uid: int) -> tuple[int, bool, str]:
        raw = raw_map.get(uid)
        if not isinstance(raw, dict):
            return uid, False, "缺少有效规则 JSON"
        domain = _extract_domain(raw, source_type)
        limiter.wait(domain)
        res = probe_source_rules(raw, source_type=source_type, keyword=keyword)
        err = res.error or ("" if res.ok else f"stage={res.stage}")
        record_source_test(source_type, uid, ok=res.ok, error=err, database_url=database_url)
        return uid, res.ok, err

    disable_uids: list[int] = []
    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as pool:
        futures = [pool.submit(_probe_one, uid) for uid in url_ids]
        for fut in as_completed(futures):
            try:
                uid, ok, _ = fut.result()
            except Exception as exc:
                logger.warning(f"patrol_source_pool worker error: {exc}")
                report.probed += 1
                report.failed += 1
                continue
            report.probed += 1
            if ok:
                report.passed += 1
            else:
                report.failed += 1
                meta = meta_by_uid.get(uid) or {}
                if (
                    disable_after_failures is not None
                    and not meta.get("manual_locked")
                    and int(meta.get("test_ok_count", 0)) == 0
                    and int(meta.get("test_count", 0)) + 1 >= int(disable_after_failures)
                ):
                    disable_uids.append(uid)
            if on_progress is not None:
                on_progress(report.probed, total, report)

    if disable_uids:
        with session_factory() as session:
            session.execute(
                update(ReaderSourcePref)
                .where(
                    ReaderSourcePref.source_type == source_type,
                    ReaderSourcePref.url_id.in_(disable_uids),
                    ReaderSourcePref.manual_locked.is_(False),
                )
                .values(enabled=False)
            )
            session.commit()
        report.disabled = len(disable_uids)

    report.elapsed_s = round(time.monotonic() - t0, 2)
    return report


def patrol_conflict_sites(
    source_type: str = "book",
    *,
    limit: int = 50,
    workers: int = 4,
    keyword: str = "斗破",
    reject_failed: bool = True,
    lock_winners: bool = False,
    database_url: Optional[str] = None,
    on_progress: Optional[Callable[[int, int, PatrolConflictsReport], None]] = None,
) -> PatrolConflictsReport:
    """对剩余核心冲突站（活跃候选 >= 2）执行 L1 并发赛马、晋升最快胜者并自动淘汰失败候选。"""
    t0 = time.monotonic()
    report = PatrolConflictsReport(source_type=source_type)
    items, _ = query_merge_queue(
        source_type=source_type,
        only_conflicts=True,
        limit=max(1, int(limit)),
        offset=0,
        database_url=database_url,
    )
    url_ids = [int(it["url_id"]) for it in items]
    if not url_ids:
        report.elapsed_s = round(time.monotonic() - t0, 2)
        return report

    session_factory = get_session_factory(database_url)
    total = len(url_ids)

    for idx, uid in enumerate(url_ids, start=1):
        with session_factory() as session:
            is_locked = bool(
                session.scalar(
                    select(ReaderSourcePref.manual_locked).where(
                        ReaderSourcePref.source_type == source_type,
                        ReaderSourcePref.url_id == uid,
                    )
                )
            )
        if is_locked:
            report.skipped_locked += 1
            report.sites_processed += 1
            if on_progress is not None:
                on_progress(idx, total, report)
            continue

        cands = list_source_candidates(
            source_type, uid, include_rejected=False, database_url=database_url
        )
        if len(cands) < 2:
            report.sites_processed += 1
            if on_progress is not None:
                on_progress(idx, total, report)
            continue

        master_row = get_source_master(source_type, uid, database_url=database_url)
        master_json = (
            master_row.master_json
            if (master_row is not None and isinstance(master_row.master_json, dict))
            else None
        )
        pool_cands = cands[:6]
        mat_by_id: dict[int, dict[str, Any]] = {}
        for c in pool_cands:
            raw = c.source_json if isinstance(c.source_json, dict) else {}
            mat_by_id[int(c.id)] = (
                materialize_candidate_rules(master_json, raw)
                if (c.is_delta and master_json)
                else raw
            )

        ranked = race_candidate_rules(
            [(int(c.id), mat_by_id[int(c.id)], int(c.quality_score or 0)) for c in pool_cands],
            source_type=source_type,
            keyword=keyword,
            max_workers=max(1, int(workers)),
        )
        for cid, probe in ranked:
            record_candidate_probe(
                cid,
                ok=probe.ok,
                stage=probe.stage,
                elapsed_ms=probe.elapsed_ms,
                summary=probe.summary,
                error=probe.error,
                database_url=database_url,
            )

        winner_pair = next(((cid, probe) for cid, probe in ranked if probe.ok), None)
        if winner_pair is None:
            report.unresolved += 1
            report.sites_processed += 1
            if on_progress is not None:
                on_progress(idx, total, report)
            continue

        win_cid, _ = winner_pair
        win_rules = mat_by_id[win_cid]
        spec = load_source(win_rules, source_type=source_type)
        has_explore = bool(
            any(kind.url for kind in spec.explore_kinds())
            and (
                spec.has_rule("ruleExplore", "bookList") or spec.has_rule("ruleSearch", "bookList")
            )
        )
        promote_source_rules(
            source_type,
            uid,
            win_rules,
            name=(spec.name or "")[:255],
            is_complete=bool(spec.is_complete),
            needs_js=bool(spec.needs_js()),
            has_explore=has_explore,
            quality_score=compute_candidate_quality(spec),
            semantic_md5=compute_semantic_md5(win_rules, source_type=source_type),
            lock=True if lock_winners else None,
            origin_label="patrol:L1",
            database_url=database_url,
        )
        record_source_test(source_type, uid, ok=True, error="", database_url=database_url)

        if reject_failed:
            for cid, probe in ranked:
                if cid != win_cid and not probe.ok:
                    set_candidate_status(cid, "rejected", database_url=database_url)
                    report.rejected_candidates += 1

        try:
            consolidate_site_candidates(
                source_type,
                uid,
                dry_run=False,
                apply_to_active=not lock_winners,
                database_url=database_url,
            )
        except Exception as exc:
            logger.warning(f"Post-patrol consolidate skipped for {source_type}/{uid}: {exc}")

        report.resolved_l1 += 1
        report.sites_processed += 1
        if on_progress is not None:
            on_progress(idx, total, report)

    report.elapsed_s = round(time.monotonic() - t0, 2)
    return report


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m funread.legado.reader.patrol",
        description="FunRead 独立并发源池巡检与冲突站 L1 赛马工具",
    )
    parser.add_argument(
        "--mode",
        choices=("pool", "conflicts", "all"),
        default="pool",
        help="巡检模式：pool(源池测活) / conflicts(冲突站赛马) / all(两者依次执行)",
    )
    parser.add_argument(
        "--source-type",
        choices=("book", "rss", "all"),
        default="book",
        help="目标源类型",
    )
    parser.add_argument("--limit", type=int, default=100, help="单轮最多处理的源/冲突站数量")
    parser.add_argument("--workers", type=int, default=12, help="并发线程数")
    parser.add_argument("--keyword", default="斗破", help="书源探测搜索关键词")
    parser.add_argument(
        "--include-tested",
        action="store_true",
        help="pool 模式下连同最久未复测的已测源一起复巡（默认仅测未测源）",
    )
    parser.add_argument(
        "--disable-after",
        type=int,
        default=None,
        help="pool 模式下连续测试均失败达到 N 次且从未成功时自动停用（跳过人工锁定源）",
    )
    parser.add_argument(
        "--keep-failed",
        action="store_true",
        help="conflicts 模式下保留失败候选（默认自动标记为 rejected）",
    )
    parser.add_argument(
        "--lock-winners",
        action="store_true",
        help="conflicts 模式下晋升胜者后自动加人工锁",
    )
    args = parser.parse_args(argv)

    types = ("book", "rss") if args.source_type == "all" else (args.source_type,)
    summary: dict[str, Any] = {}

    for st in types:
        st_out: dict[str, Any] = {}
        if args.mode in ("pool", "all"):
            rep = patrol_source_pool(
                st,
                limit=args.limit,
                workers=args.workers,
                untested_only=not args.include_tested,
                keyword=args.keyword,
                disable_after_failures=args.disable_after,
            )
            st_out["pool"] = asdict(rep)
        if args.mode in ("conflicts", "all"):
            crep = patrol_conflict_sites(
                st,
                limit=args.limit,
                workers=min(args.workers, 6),
                keyword=args.keyword,
                reject_failed=not args.keep_failed,
                lock_winners=args.lock_winners,
            )
            st_out["conflicts"] = asdict(crep)
        summary[st] = st_out

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "PatrolConflictsReport",
    "PatrolPoolReport",
    "patrol_conflict_sites",
    "patrol_source_pool",
]
