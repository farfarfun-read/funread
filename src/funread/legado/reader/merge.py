"""B 端采集后的候选去重（L0）、实测赛马（L1）与安全字段补全合并（L2）。

设计原则：
1. 确定性优先，零 LLM 幻觉：先靠语义指纹消灭假重复，再靠真实引擎探测赛马择优，
   最后只在 Base 缺失的非破坏性扩展字段上做安全补全。
2. 绝不直接污染生效源池：探测与合并都在内存中基于独立 `SourceSpec` 完成，通过验收后
   才由上层显式晋升到 `reader_source_prefs`。
"""

from __future__ import annotations

import copy
import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from urllib.parse import urlsplit, urlunsplit

from ..engine import BookSourceEngine, RssSourceEngine, SourceSpec, load_source

#: 非执行元数据字段：仅注释、排序、时间戳等不同不算实质规则差异。
NON_SEMANTIC_FIELDS: frozenset[str] = frozenset(
    {
        "bookSourceComment",
        "sourceComment",
        "lastUpdateTime",
        "customOrder",
        "respondTime",
        "weight",
        "enabled",
        "enabledExplore",
        "enabledCookieJar",
        "bookSourceGroup",
        "sourceGroup",
        "enabledReview",
        "variableComment",
    }
)

#: 书源核心比对字段（顺序即 B 端 Diff 展示优先级）。
BOOK_CORE_FIELDS: tuple[str, ...] = (
    "bookSourceName",
    "bookSourceUrl",
    "searchUrl",
    "ruleSearch",
    "ruleBookInfo",
    "ruleToc",
    "ruleContent",
    "exploreUrl",
    "ruleExplore",
    "header",
    "loginUrl",
    "jsLib",
)

#: RSS 源核心比对字段。
RSS_CORE_FIELDS: tuple[str, ...] = (
    "sourceName",
    "sourceUrl",
    "sortUrl",
    "ruleArticles",
    "ruleNextPage",
    "ruleTitle",
    "ruleLink",
    "ruleContent",
    "ruleDescription",
    "ruleImage",
    "rulePubDate",
    "header",
    "jsLib",
)

#: L2 安全补全允许补充的非破坏性展示字段（绝不触碰搜索/目录/正文主抓取链）。
_BOOK_SAFE_SEARCH_FIELDS: tuple[str, ...] = (
    "coverUrl",
    "intro",
    "kind",
    "wordCount",
    "lastChapter",
    "author",
)
_BOOK_SAFE_INFO_FIELDS: tuple[str, ...] = (
    "coverUrl",
    "intro",
    "kind",
    "wordCount",
    "lastChapter",
    "author",
)
_RSS_SAFE_EXTRA_FIELDS: tuple[str, ...] = (
    "sourceIcon",
    "sortUrl",
    "ruleDescription",
    "ruleImage",
    "rulePubDate",
)


def _normalize_url_identity(raw_url: str) -> str:
    text = raw_url.strip()
    if not text:
        return ""
    try:
        parsed = urlsplit(text)
    except ValueError:
        return text
    if not parsed.scheme or not parsed.netloc:
        return text
    return urlunsplit(
        (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path.rstrip("/"),
            parsed.query,
            "",
        )
    )


def _clean_value(value: Any) -> Any:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, item in value.items():
            norm = _clean_value(item)
            if norm is None or norm == "" or norm == {} or norm == []:
                continue
            cleaned[str(key)] = norm
        return cleaned
    if isinstance(value, list):
        return [_clean_value(item) for item in value]
    return value


def strip_storage_bloat(raw: dict[str, Any]) -> dict[str, Any]:
    """清理落库前无需保留的超大注释字段，保持规则本身完整。"""
    return {
        key: copy.deepcopy(value)
        for key, value in raw.items()
        if key not in ("bookSourceComment", "sourceComment")
    }


def canonicalize_source_rules(raw: dict[str, Any], source_type: str = "book") -> dict[str, Any]:
    """生成用于 L0 语义去重的规范化规则对象（剥离注释、时间戳、权重等噪声）。"""
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    cleaned: dict[str, Any] = {}
    for key, value in raw.items():
        if key in NON_SEMANTIC_FIELDS:
            continue
        norm = _clean_value(value)
        if norm is None or norm == "" or norm == {} or norm == []:
            continue
        if key == url_key and isinstance(norm, str):
            norm = _normalize_url_identity(norm)
        cleaned[str(key)] = norm
    return cleaned


def compute_semantic_md5(raw: dict[str, Any], source_type: str = "book") -> str:
    """计算 L0 语义指纹：仅注释/权重/排序/尾部斜杠/锚点不同的源产生同一指纹。"""
    canonical = canonicalize_source_rules(raw, source_type=source_type)
    payload = json.dumps(canonical, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.md5(payload.encode("utf-8")).hexdigest()


def compute_candidate_quality(spec: SourceSpec) -> int:
    """将静态判定压缩为可排序的整数分，用于未实测前的默认排序。"""
    has_explore = bool(
        any(kind.url for kind in spec.explore_kinds())
        and (spec.has_rule("ruleExplore", "bookList") or spec.has_rule("ruleSearch", "bookList"))
    )
    return (
        (1000 if spec.is_complete else 0)
        + (400 if not spec.is_web_view else 0)
        + (200 if not spec.needs_js() else 0)
        + (100 if has_explore else 0)
        + min(len(spec.raw), 99)
    )


def compute_candidate_diff(
    rules_list: list[dict[str, Any]], source_type: str = "book"
) -> list[str]:
    """返回多个候选版本之间真正存在差异的核心字段名列表。"""
    if len(rules_list) < 2:
        return []
    canonical_list = [canonicalize_source_rules(r, source_type=source_type) for r in rules_list]
    preferred = BOOK_CORE_FIELDS if source_type == "book" else RSS_CORE_FIELDS
    all_keys: list[str] = list(preferred)
    seen = set(all_keys)
    for item in canonical_list:
        for key in sorted(item.keys()):
            if key not in seen:
                seen.add(key)
                all_keys.append(key)

    differing: list[str] = []
    for key in all_keys:
        serialized = {
            json.dumps(item.get(key), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
            for item in canonical_list
        }
        if len(serialized) > 1:
            differing.append(key)
    return differing


def safe_merge_rules(
    base_rules: dict[str, Any],
    donors: list[dict[str, Any]],
    source_type: str = "book",
) -> tuple[dict[str, Any], list[str]]:
    """L2 安全字段级补全：以 `base_rules` 为基准，只补齐缺失的非破坏性扩展字段。

    绝不修改 `base_rules` 已经存在的核心抓取规则（searchUrl/ruleToc/ruleContent 等），
    确保不会把一个能跑通的源合坏。

    Returns:
        `(merged_rules, filled_fields)`
    """
    merged = copy.deepcopy(strip_storage_bloat(base_rules))
    filled: list[str] = []

    if source_type == "book":
        # 1. 补齐发现页规则对（exploreUrl + ruleExplore 必须成对补齐）
        base_explore_url = str(merged.get("exploreUrl") or "").strip()
        base_rule_explore = merged.get("ruleExplore")
        base_has_explore = bool(
            base_explore_url
            and isinstance(base_rule_explore, dict)
            and str(base_rule_explore.get("bookList") or "").strip()
        )
        if not base_has_explore:
            for donor in donors:
                donor_url = str(donor.get("exploreUrl") or "").strip()
                donor_rule = donor.get("ruleExplore")
                if (
                    donor_url
                    and isinstance(donor_rule, dict)
                    and str(donor_rule.get("bookList") or "").strip()
                ):
                    merged["exploreUrl"] = donor_url
                    merged["ruleExplore"] = copy.deepcopy(donor_rule)
                    filled.append("exploreUrl+ruleExplore")
                    break

        # 2. 补齐 ruleSearch / ruleBookInfo 中缺失的展示元数据字段
        for section, safe_fields in (
            ("ruleSearch", _BOOK_SAFE_SEARCH_FIELDS),
            ("ruleBookInfo", _BOOK_SAFE_INFO_FIELDS),
        ):
            target = merged.get(section)
            if not isinstance(target, dict):
                continue
            for field_name in safe_fields:
                if str(target.get(field_name) or "").strip():
                    continue
                for donor in donors:
                    donor_section = donor.get(section)
                    if not isinstance(donor_section, dict):
                        continue
                    candidate_val = donor_section.get(field_name)
                    if isinstance(candidate_val, str) and candidate_val.strip():
                        target[field_name] = candidate_val.strip()
                        filled.append(f"{section}.{field_name}")
                        break
    else:
        # RSS 源安全补全展示与分类字段
        for field_name in _RSS_SAFE_EXTRA_FIELDS:
            if str(merged.get(field_name) or "").strip():
                continue
            for donor in donors:
                candidate_val = donor.get(field_name)
                if isinstance(candidate_val, str) and candidate_val.strip():
                    merged[field_name] = candidate_val.strip()
                    filled.append(field_name)
                    break

    return merged, filled


@dataclass(frozen=True)
class ProbeStep:
    stage: str
    ok: bool
    elapsed_ms: int
    summary: str = ""
    error: str = ""


@dataclass(frozen=True)
class CandidateProbeResult:
    ok: bool
    stage: str
    elapsed_ms: int
    summary: str = ""
    error: str = ""
    steps: list[ProbeStep] = field(default_factory=list)
    stages_passed: int = 0


def probe_source_rules(
    raw_rules: dict[str, Any],
    source_type: str = "book",
    keyword: str = "斗破",
    fetcher: Optional[Any] = None,
) -> CandidateProbeResult:
    """L1 单候选规则实测探测（内存隔离，不写源池）。

    - 书源：依次验证 `search → book_info → toc → content` 四步全链路；
    - RSS 源：验证文章列表抓取（`articles`）。
    """
    started = time.monotonic()
    try:
        spec = load_source(raw_rules, source_type=source_type)
    except Exception as exc:  # noqa: BLE001
        return CandidateProbeResult(
            ok=False,
            stage="load",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            error=f"规则解析失败：{exc}",
        )

    if source_type == "rss":
        engine = RssSourceEngine(fetcher=fetcher)
        try:
            page = engine.articles(spec)
            elapsed = int((time.monotonic() - started) * 1000)
            count = len(page.items)
            ok = count > 0
            summary = f"解析到 {count} 篇文章" if ok else "文章列表为空"
            error = "" if ok else "未解析到任何文章"
            step = ProbeStep(
                stage="rss",
                ok=ok,
                elapsed_ms=elapsed,
                summary=summary,
                error=error,
            )
            return CandidateProbeResult(
                ok=ok,
                stage="rss",
                elapsed_ms=elapsed,
                summary=summary,
                error=error,
                steps=[step],
                stages_passed=1 if ok else 0,
            )
        except Exception as exc:  # noqa: BLE001
            elapsed = int((time.monotonic() - started) * 1000)
            step = ProbeStep(stage="rss", ok=False, elapsed_ms=elapsed, error=str(exc))
            return CandidateProbeResult(
                ok=False,
                stage="rss",
                elapsed_ms=elapsed,
                error=str(exc),
                steps=[step],
                stages_passed=0,
            )

    engine = BookSourceEngine(fetcher=fetcher)
    steps: list[ProbeStep] = []

    # 1. search
    t0 = time.monotonic()
    try:
        hits = engine.search(spec, keyword)
    except Exception as exc:  # noqa: BLE001
        elapsed_step = int((time.monotonic() - t0) * 1000)
        steps.append(ProbeStep(stage="search", ok=False, elapsed_ms=elapsed_step, error=str(exc)))
        return CandidateProbeResult(
            ok=False,
            stage="search",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            error=str(exc),
            steps=steps,
            stages_passed=0,
        )
    if not hits:
        elapsed_step = int((time.monotonic() - t0) * 1000)
        steps.append(
            ProbeStep(
                stage="search",
                ok=False,
                elapsed_ms=elapsed_step,
                summary="0 条结果",
                error="搜索返回空列表",
            )
        )
        return CandidateProbeResult(
            ok=False,
            stage="search",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            summary="0 条结果",
            error="搜索返回空列表",
            steps=steps,
            stages_passed=0,
        )
    first = hits[0]
    steps.append(
        ProbeStep(
            stage="search",
            ok=True,
            elapsed_ms=int((time.monotonic() - t0) * 1000),
            summary=f"命中 {len(hits)} 本，首条：{first.name}",
        )
    )

    # 2. book_info
    t1 = time.monotonic()
    try:
        info = engine.book_info(spec, first.book_url, book=first)
        steps.append(
            ProbeStep(
                stage="book_info",
                ok=True,
                elapsed_ms=int((time.monotonic() - t1) * 1000),
                summary=f"书名：{info.name}",
            )
        )
    except Exception as exc:  # noqa: BLE001
        steps.append(
            ProbeStep(
                stage="book_info",
                ok=False,
                elapsed_ms=int((time.monotonic() - t1) * 1000),
                error=str(exc),
            )
        )
        return CandidateProbeResult(
            ok=False,
            stage="book_info",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            summary=steps[0].summary,
            error=str(exc),
            steps=steps,
            stages_passed=1,
        )

    # 3. toc
    t2 = time.monotonic()
    try:
        chapters = engine.toc(spec, info)
    except Exception as exc:  # noqa: BLE001
        steps.append(
            ProbeStep(
                stage="toc",
                ok=False,
                elapsed_ms=int((time.monotonic() - t2) * 1000),
                error=str(exc),
            )
        )
        return CandidateProbeResult(
            ok=False,
            stage="toc",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            summary=steps[-2].summary,
            error=str(exc),
            steps=steps,
            stages_passed=2,
        )
    if not chapters:
        steps.append(
            ProbeStep(
                stage="toc",
                ok=False,
                elapsed_ms=int((time.monotonic() - t2) * 1000),
                summary="0 章",
                error="目录解析为空",
            )
        )
        return CandidateProbeResult(
            ok=False,
            stage="toc",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            summary="目录为空",
            error="目录解析为空",
            steps=steps,
            stages_passed=2,
        )
    steps.append(
        ProbeStep(
            stage="toc",
            ok=True,
            elapsed_ms=int((time.monotonic() - t2) * 1000),
            summary=f"共 {len(chapters)} 章，首章：{chapters[0].name}",
        )
    )

    # 4. content
    t3 = time.monotonic()
    try:
        content = engine.content(spec, chapters[0], book=info)
        preview = (content.text or "").strip().replace("\n", " ")[:100]
        ok = bool(preview)
        steps.append(
            ProbeStep(
                stage="content",
                ok=ok,
                elapsed_ms=int((time.monotonic() - t3) * 1000),
                summary=f"正文 {len(content.text or '')} 字：{preview}" if ok else "正文为空",
                error="" if ok else "正文解析为空",
            )
        )
        total_ms = int((time.monotonic() - started) * 1000)
        return CandidateProbeResult(
            ok=ok,
            stage="content",
            elapsed_ms=total_ms,
            summary=steps[-1].summary,
            error="" if ok else "正文解析为空",
            steps=steps,
            stages_passed=4 if ok else 3,
        )
    except Exception as exc:  # noqa: BLE001
        steps.append(
            ProbeStep(
                stage="content",
                ok=False,
                elapsed_ms=int((time.monotonic() - t3) * 1000),
                error=str(exc),
            )
        )
        return CandidateProbeResult(
            ok=False,
            stage="content",
            elapsed_ms=int((time.monotonic() - started) * 1000),
            summary=steps[-2].summary,
            error=str(exc),
            steps=steps,
            stages_passed=3,
        )


def race_candidate_rules(
    candidates: list[tuple[int, dict[str, Any], int]],
    source_type: str = "book",
    keyword: str = "斗破",
    max_workers: int = 4,
    probe_fn: Optional[Callable[[dict[str, Any], str, str], CandidateProbeResult]] = None,
) -> list[tuple[int, CandidateProbeResult]]:
    """L1 并发候选赛马。

    Args:
        candidates: `[(candidate_id, source_json, quality_score), ...]`
    Returns:
        按 `(ok desc, stages_passed desc, elapsed_ms asc, quality_score desc)` 排好序的结果列表。
    """
    if not candidates:
        return []
    runner = probe_fn or (lambda raw, st, kw: probe_source_rules(raw, source_type=st, keyword=kw))
    quality_by_id = {cid: quality for cid, _, quality in candidates}
    results: dict[int, CandidateProbeResult] = {}

    worker_count = max(1, min(int(max_workers), len(candidates)))
    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        future_to_id = {
            pool.submit(runner, raw, source_type, keyword): cid for cid, raw, _ in candidates
        }
        for future in as_completed(future_to_id):
            cid = future_to_id[future]
            try:
                results[cid] = future.result()
            except Exception as exc:  # noqa: BLE001
                results[cid] = CandidateProbeResult(
                    ok=False,
                    stage="error",
                    elapsed_ms=0,
                    error=str(exc),
                )

    ranked = list(results.items())
    ranked.sort(
        key=lambda item: (
            0 if item[1].ok else 1,
            -item[1].stages_passed,
            item[1].elapsed_ms,
            -quality_by_id.get(item[0], 0),
            item[0],
        )
    )
    return ranked


__all__ = [
    "BOOK_CORE_FIELDS",
    "CandidateProbeResult",
    "NON_SEMANTIC_FIELDS",
    "ProbeStep",
    "RSS_CORE_FIELDS",
    "canonicalize_source_rules",
    "compute_candidate_diff",
    "compute_candidate_quality",
    "compute_semantic_md5",
    "probe_source_rules",
    "race_candidate_rules",
    "safe_merge_rules",
    "strip_storage_bloat",
]
