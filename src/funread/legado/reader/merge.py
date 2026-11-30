"""B 端采集后的候选去重（L0）、实测赛马（L1）、安全字段补全（L2）与诊断式 AI 合并（L3）。

设计原则：
1. 确定性优先，零 LLM 幻觉：先靠语义指纹消灭假重复，再靠真实引擎探测赛马择优，
   接着只在 Base 缺失的非破坏性扩展字段上做安全补全。
2. L3 AI 诊断合并仅在全员残缺时按需触发：把核心 Diff 与各候选的 L1 实测诊断日志
   喂给模型，并对产出的合并规则施加**强制实测验收门禁**，不通过绝不晋升。
3. 绝不直接污染生效源池：探测与合并都在内存中基于独立 `SourceSpec` 完成，通过验收后
   才由上层显式晋升到 `reader_source_prefs`。
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from urllib.parse import urlsplit, urlunsplit

import requests

from funread.base import config

from ..engine import BookSourceEngine, RssSourceEngine, SourceSpec, load_source
from ..manage.utils import url_to_hostname
from ..net import RequestsFetcher
from .storage import sanitize_json_value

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
        return sanitize_json_value(value).strip()
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, item in value.items():
            norm = _clean_value(item)
            if norm is None or norm == "" or norm == {} or norm == []:
                continue
            cleaned[sanitize_json_value(str(key))] = norm
        return cleaned
    if isinstance(value, list):
        return [_clean_value(item) for item in value]
    return value


def strip_storage_bloat(raw: dict[str, Any]) -> dict[str, Any]:
    """清理落库前无需保留的超大注释字段，剔除非法 NUL/代理项并紧凑化 `exploreUrl`。"""
    cleaned = {
        sanitize_json_value(key) if isinstance(key, str) else key: sanitize_json_value(
            copy.deepcopy(value)
        )
        for key, value in raw.items()
        if key not in ("bookSourceComment", "sourceComment")
    }
    raw_explore = cleaned.get("exploreUrl")
    if isinstance(raw_explore, str) and raw_explore.strip():
        base_url = str(cleaned.get("bookSourceUrl") or "").strip()
        cleaned["exploreUrl"] = compact_explore_url(raw_explore, base_url=base_url)
    return cleaned


def canonicalize_source_rules(raw: dict[str, Any], source_type: str = "book") -> dict[str, Any]:
    """生成用于 L0 语义去重的规范化规则对象（剥离注释、时间戳、权重等噪声）。"""
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    base_url = str(raw.get(url_key) or "").strip()
    cleaned: dict[str, Any] = {}
    for key, value in raw.items():
        if key in NON_SEMANTIC_FIELDS:
            continue
        if key == "bookSourceType" and (value is None or value == 0 or value == "0"):
            continue
        norm = _clean_value(value)
        if norm is None or norm == "" or norm == {} or norm == []:
            continue
        if key == url_key and isinstance(norm, str):
            norm = _normalize_url_identity(norm)
        elif key == "exploreUrl" and isinstance(norm, str):
            norm = compact_explore_url(norm, base_url=base_url)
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


def _normalize_explore_item_url(url: str, base_url: str = "") -> str:
    """归一化发现页条目 URL，用于去重比对（保留 {{page}} 与请求选项）。"""
    text = url.strip()
    if not text:
        return ""
    head, sep, tail = text.partition(",{")
    norm_head = _normalize_url_identity(head)
    if base_url:
        norm_base = _normalize_url_identity(base_url)
        if norm_base and norm_head.startswith(norm_base):
            rel = norm_head[len(norm_base) :]
            if not rel or rel.startswith("/") or rel.startswith("?"):
                norm_head = rel or "/"
    return f"{norm_head},{{{tail.strip()}" if sep else norm_head


def _is_dynamic_explore_url(raw: str) -> bool:
    stripped = raw.lstrip()
    if not stripped:
        return False
    lower = stripped.lower()
    return (
        lower.startswith("@js:") or lower.startswith("<js>") or "<js>" in lower or "\n@js:" in lower
    )


def _parse_explore_entries(raw: str) -> tuple[Optional[list[dict[str, Any]]], bool]:
    """解析静态 `exploreUrl` 为标准化条目列表 `(entries, is_json_format)`。

    返回 `(None, False)` 表示动态 JS 或非标准单引号 JSON（原样保留，绝不破坏）。
    """
    text = raw.strip()
    if not text or _is_dynamic_explore_url(text):
        return None, False

    if text.startswith("["):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return None, False
        if not isinstance(parsed, list):
            return None, False
        entries: list[dict[str, Any]] = []
        for item in parsed:
            if not isinstance(item, dict):
                return None, False
            title = str(item.get("title") or item.get("name") or "").strip()
            url = str(item.get("url") or "").strip()
            raw_style = item.get("style")
            style = (
                {k: v for k, v in raw_style.items() if v is not None and v != ""}
                if isinstance(raw_style, dict)
                else None
            )
            if not title and not url:
                continue
            entry: dict[str, Any] = {"title": title, "url": url}
            if style:
                entry["style"] = style
            entries.append(entry)
        return entries, True

    # 多行 `标题::URL` 格式
    entries = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        title, sep, url = line.partition("::")
        if sep:
            title_s, url_s = title.strip(), url.strip()
            if title_s or url_s:
                entries.append({"title": title_s, "url": url_s})
        else:
            entries.append({"title": "", "url": line})
    return entries, False


def _serialize_explore_entries(entries: list[dict[str, Any]], *, prefer_json: bool) -> str:
    if not entries:
        return ""
    has_style = any(bool(item.get("style")) for item in entries)
    has_header = any(not item.get("url") for item in entries)
    can_plain = (
        not has_style
        and not has_header
        and all(
            "\n" not in item["title"]
            and "::" not in item["title"]
            and "\n" not in item["url"]
            and "::" not in item["url"]
            for item in entries
        )
    )
    if can_plain:
        return "\n".join(
            f"{item['title']}::{item['url']}" if item["title"] else item["url"] for item in entries
        )
    if prefer_json or has_style or has_header:
        return json.dumps(entries, ensure_ascii=False, separators=(",", ":"))
    return "\n".join(
        f"{item['title']}::{item['url']}" if item["title"] else item["url"] for item in entries
    )


def compact_explore_url(raw: str, *, base_url: str = "") -> str:
    """对单条静态 `exploreUrl` 去重、去掉缩进与空 `style`，保持语义等价。

    动态 `@js:` / `<js>` 脚本或非标准单引号 JSON 原样返回。
    """
    entries, is_json = _parse_explore_entries(raw)
    if entries is None:
        return raw.strip()
    deduped: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    seen_headers: set[str] = set()
    for item in entries:
        url = item["url"]
        if url:
            key = _normalize_explore_item_url(url, base_url=base_url)
            if key in seen_urls:
                continue
            seen_urls.add(key)
            deduped.append(item)
        else:
            hdr = item["title"]
            if hdr in seen_headers:
                continue
            seen_headers.add(hdr)
            deduped.append(item)
    compacted = _serialize_explore_entries(deduped, prefer_json=is_json)
    # 绝不让压缩结果反而比原始文本更长
    return (
        compacted
        if len(compacted.encode("utf-8")) <= len(raw.strip().encode("utf-8"))
        else raw.strip()
    )


def merge_explore_urls(
    base_explore: str,
    donor_explores: list[str],
    *,
    base_url: str = "",
) -> tuple[str, int, int]:
    """将基准 `exploreUrl` 与兼容 donor 的 `exploreUrl` 按 URL 去重合并并紧凑化。

    Returns:
        `(merged_explore_url, added_item_count, saved_bytes)`
    """
    base_text = (base_explore or "").strip()
    if _is_dynamic_explore_url(base_text):
        return base_text, 0, 0

    base_entries, base_is_json = _parse_explore_entries(base_text)
    if base_text and base_entries is None:
        # 基准是非标准 JSON / 不可解析格式，原样保留避免破坏
        return base_text, 0, 0

    merged: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    seen_headers: set[str] = set()
    prefer_json = base_is_json

    def _append_entries(items: list[dict[str, Any]], *, count_new: bool) -> int:
        added = 0
        for item in items:
            url = item["url"]
            if url:
                key = _normalize_explore_item_url(url, base_url=base_url)
                if key in seen_urls:
                    continue
                seen_urls.add(key)
                merged.append(item)
                if count_new:
                    added += 1
            else:
                hdr = item["title"]
                if hdr in seen_headers:
                    continue
                seen_headers.add(hdr)
                merged.append(item)
        return added

    if base_entries:
        _append_entries(base_entries, count_new=False)

    added_total = 0
    for donor_raw in donor_explores:
        donor_text = (donor_raw or "").strip()
        if not donor_text:
            continue
        donor_entries, donor_is_json = _parse_explore_entries(donor_text)
        if not donor_entries:
            continue
        if donor_is_json and any(item.get("style") for item in donor_entries):
            prefer_json = True
        added_total += _append_entries(donor_entries, count_new=True)

    if not merged:
        return base_text, 0, 0

    serialized = _serialize_explore_entries(merged, prefer_json=prefer_json)
    orig_bytes = len(base_text.encode("utf-8"))
    new_bytes = len(serialized.encode("utf-8"))
    if added_total == 0 and new_bytes >= orig_bytes:
        return base_text, 0, 0
    return serialized, added_total, max(0, orig_bytes - new_bytes)


def _canonical_rule_explore(raw: dict[str, Any]) -> str:
    val = _clean_value(raw.get("ruleExplore"))
    if not isinstance(val, dict) or not val:
        return ""
    return json.dumps(val, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def safe_merge_rules(
    base_rules: dict[str, Any],
    donors: list[dict[str, Any]],
    source_type: str = "book",
) -> tuple[dict[str, Any], list[str]]:
    """L2 安全字段级补全：以 `base_rules` 为基准，补齐缺失字段并合并兼容发现页。

    绝不修改 `base_rules` 已经存在的核心抓取规则（searchUrl/ruleToc/ruleContent 等），
    确保不会把一个能跑通的源合坏。

    Returns:
        `(merged_rules, filled_fields)`
    """
    merged = copy.deepcopy(strip_storage_bloat(base_rules))
    filled: list[str] = []

    if source_type == "book":
        base_url = str(merged.get("bookSourceUrl") or "").strip()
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
                    merged["exploreUrl"] = compact_explore_url(donor_url, base_url=base_url)
                    merged["ruleExplore"] = copy.deepcopy(donor_rule)
                    filled.append("exploreUrl+ruleExplore")
                    base_explore_url = merged["exploreUrl"]
                    base_rule_explore = merged["ruleExplore"]
                    base_has_explore = True
                    break

        if base_has_explore:
            base_explore_sig = _canonical_rule_explore(merged)
            compatible_explores = [
                str(donor.get("exploreUrl") or "").strip()
                for donor in donors
                if str(donor.get("exploreUrl") or "").strip()
                and _canonical_rule_explore(donor) == base_explore_sig
            ]
            merged_explore, added_cnt, saved_bytes = merge_explore_urls(
                base_explore_url,
                compatible_explores,
                base_url=base_url,
            )
            if merged_explore != base_explore_url:
                merged["exploreUrl"] = merged_explore
                if added_cnt > 0 and "exploreUrl+ruleExplore" not in filled:
                    filled.append(f"exploreUrl(+{added_cnt}项)")
                elif saved_bytes > 0 and "exploreUrl+ruleExplore" not in filled:
                    filled.append(f"exploreUrl(压缩-{saved_bytes}B)")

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

    cm = nullcontext(fetcher) if fetcher is not None else RequestsFetcher(timeout=(6, 18))
    with cm as active_fetcher:
        if source_type == "rss":
            engine = RssSourceEngine(spec, active_fetcher)
            try:
                page = engine.articles(None)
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

        engine = BookSourceEngine(spec, active_fetcher)
        steps: list[ProbeStep] = []

        # 1. search
        t0 = time.monotonic()
        try:
            hits = engine.search(keyword)
        except Exception as exc:  # noqa: BLE001
            elapsed_step = int((time.monotonic() - t0) * 1000)
            steps.append(
                ProbeStep(stage="search", ok=False, elapsed_ms=elapsed_step, error=str(exc))
            )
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
            info = engine.book_info(first)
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
            chapters = engine.toc(info)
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
            content = engine.content(chapters[0], info=info)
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


# ------------------------------------------------------------------ L3 诊断式 AI 合并


def resolve_llm_merge_config(
    *,
    api_key: Optional[str] = None,
    base_url: Optional[str] = None,
    model: Optional[str] = None,
) -> tuple[str, str, str]:
    """解析 L3 AI 合并的模型配置：显式参数 > config.toml [llm]/[merge] > funsecret > env。"""
    resolved_key = (
        api_key
        or config.resolve_setting(
            "llm_api_key",
            candidates=(("llm", "api_key"), ("merge", "api_key")),
            secret=("source", "merge", "api_key"),
        )
        or os.getenv("FUNREAD_LLM_API_KEY")
        or ""
    )
    resolved_base = (
        base_url
        or config.resolve_setting(
            "llm_base_url",
            candidates=(("llm", "base_url"), ("merge", "base_url")),
            secret=("source", "merge", "base_url"),
        )
        or os.getenv("FUNREAD_LLM_BASE_URL")
        or ""
    )
    resolved_model = (
        model
        or config.resolve_setting(
            "llm_model",
            candidates=(("llm", "model"), ("merge", "model")),
            secret=("source", "merge", "model"),
        )
        or os.getenv("FUNREAD_LLM_MODEL")
        or ""
    )
    return (
        str(resolved_key).strip(),
        str(resolved_base).strip().rstrip("/"),
        str(resolved_model).strip(),
    )


def is_ai_merge_configured() -> bool:
    key, base, model = resolve_llm_merge_config()
    return bool(key and base and model)


def _extract_json_object(content: str) -> dict[str, Any]:
    text = (content or "").strip()
    if text.startswith("```"):
        match = re.search(r"```(?:json)?\s*(\{.*\})\s*```", text, re.DOTALL)
        if match:
            text = match.group(1)
    start = text.find("{")
    end = text.rfind("}")
    if start < 0 or end < start:
        raise ValueError("模型返回内容中未找到 JSON 对象")
    parsed = json.loads(text[start : end + 1])
    if not isinstance(parsed, dict):
        raise ValueError("模型返回内容不是 JSON 对象")
    return parsed


@dataclass(frozen=True)
class AiMergeResult:
    ok: bool
    verified: bool
    reason: str
    merged_rules: dict[str, Any]
    probe_stage: str = ""
    probe_elapsed_ms: int = 0
    probe_summary: str = ""
    probe_error: str = ""


def ai_merge_candidates(
    candidates: list[dict[str, Any]],
    *,
    source_type: str = "book",
    expected_hostname: str = "",
    keyword: str = "斗破",
    verify: bool = True,
    api_key: Optional[str] = None,
    base_url: Optional[str] = None,
    model: Optional[str] = None,
    timeout: tuple[int, int] = (8, 90),
    llm_call: Optional[Callable[[str], str]] = None,
    probe_fn: Optional[Callable[[dict[str, Any], str, str], CandidateProbeResult]] = None,
) -> AiMergeResult:
    """L3 诊断式 AI 合并（带域名防篡改校验 + 强制实测验证门禁）。

    `candidates` 每项形状：`{"id": int, "rules": dict, "probe_ok": bool|None, "probe_stage": str, "probe_summary": str, "probe_error": str}`。
    """
    if len(candidates) < 2:
        raise ValueError("至少需要 2 个候选版本才能执行 AI 合并")

    # 限制最多 6 个候选，控制上下文长度并优先保留高信息量版本
    trimmed = candidates[:6]
    diff_fields = compute_candidate_diff(
        [item["rules"] for item in trimmed], source_type=source_type
    )
    prompt_items = [
        {
            "candidate_id": item.get("id"),
            "probe_ok": item.get("probe_ok"),
            "probe_stage": item.get("probe_stage") or "",
            "probe_summary": item.get("probe_summary") or "",
            "probe_error": item.get("probe_error") or "",
            "rules": canonicalize_source_rules(item["rules"], source_type=source_type),
        }
        for item in trimmed
    ]
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    prompt = (
        "你是 Legado 阅读源诊断与合并专家。下面给出同一站点的多个候选版本及其真实探测诊断日志。\n"
        "请结合每个候选在各阶段（search / book_info / toc / content 或 rss）的成败情况，"
        "取长补短合成一个最优的单条规则 JSON。\n"
        "硬性约束：\n"
        f"1. 不得篡改站点域名（{url_key} 必须保持 hostname={expected_hostname or '与输入一致'}）。\n"
        "2. 优先保留已通过探测阶段的规则片段（例如 A 版本搜索通、B 版本正文通，就组合两者）。\n"
        "3. 禁止输出 Markdown 代码块或多余文字，只返回一个 JSON 对象："
        '{"reason":"简短中文说明合并思路","rules":{合并后的完整源对象}}。\n'
        f"source_type={source_type}\n"
        f"diff_fields={json.dumps(diff_fields, ensure_ascii=False)}\n"
        f"candidates={json.dumps(prompt_items, ensure_ascii=False, separators=(',', ':'))}"
    )

    if llm_call is not None:
        raw_response = llm_call(prompt)
    else:
        key, base, mdl = resolve_llm_merge_config(api_key=api_key, base_url=base_url, model=model)
        if not (key and base and mdl):
            raise RuntimeError("尚未配置 AI 合并模型服务（[llm] api_key / base_url / model）")
        payload = {
            "model": mdl,
            "temperature": 0,
            "messages": [
                {
                    "role": "system",
                    "content": '只返回紧凑 JSON 对象：{"reason": "...", "rules": {...}}',
                },
                {"role": "user", "content": prompt},
            ],
            "response_format": {"type": "json_object"},
        }
        resp = requests.post(
            f"{base}/chat/completions",
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            json=payload,
            timeout=timeout,
        )
        if resp.status_code == 400:
            payload.pop("response_format", None)
            resp = requests.post(
                f"{base}/chat/completions",
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json=payload,
                timeout=timeout,
            )
        resp.raise_for_status()
        body = resp.json()
        raw_response = str(body["choices"][0]["message"]["content"])

    parsed = _extract_json_object(raw_response)
    reason = str(parsed.get("reason") or "AI 诊断合并完成")[:500]
    proposed = parsed.get("rules") if isinstance(parsed.get("rules"), dict) else parsed
    if not isinstance(proposed, dict) or not proposed.get(url_key):
        raise ValueError(f"模型返回的合并规则缺少必需字段 {url_key}")

    proposed_clean = strip_storage_bloat(proposed)
    actual_host = url_to_hostname(str(proposed_clean.get(url_key) or ""))
    if expected_hostname and actual_host != expected_hostname:
        raise ValueError(
            f"安全拦截：模型篡改了站点域名（期望 {expected_hostname}，实际 {actual_host}）"
        )
    # 校验规则可被引擎正常装载
    load_source(proposed_clean, source_type=source_type)

    if not verify:
        return AiMergeResult(
            ok=True,
            verified=False,
            reason=reason,
            merged_rules=proposed_clean,
        )

    runner = probe_fn or (lambda raw, st, kw: probe_source_rules(raw, source_type=st, keyword=kw))
    probe = runner(proposed_clean, source_type, keyword)
    return AiMergeResult(
        ok=probe.ok,
        verified=probe.ok,
        reason=reason,
        merged_rules=proposed_clean,
        probe_stage=probe.stage,
        probe_elapsed_ms=probe.elapsed_ms,
        probe_summary=probe.summary,
        probe_error=probe.error,
    )


__all__ = [
    "AiMergeResult",
    "BOOK_CORE_FIELDS",
    "CandidateProbeResult",
    "NON_SEMANTIC_FIELDS",
    "ProbeStep",
    "RSS_CORE_FIELDS",
    "ai_merge_candidates",
    "canonicalize_source_rules",
    "compact_explore_url",
    "compute_candidate_diff",
    "compute_candidate_quality",
    "compute_semantic_md5",
    "is_ai_merge_configured",
    "merge_explore_urls",
    "probe_source_rules",
    "race_candidate_rules",
    "resolve_llm_merge_config",
    "safe_merge_rules",
    "strip_storage_bloat",
]
