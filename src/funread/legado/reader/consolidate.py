"""站点主源（Master）逐字段抽取合并 + 副源增量 Delta 收敛管线。

设计理念：
1. 每个站点 `(source_type, url_id)` 维护一份「主源底图 (`reader_source_masters.master_json`)」，
   以及若干「增量副源 (`reader_source_candidates`, `is_delta=True`)」；
2. 逐字段可插拔合并器（`name` / `metadata` / `explore` / `replace_regex` / `consensus`）
   从同站全部活跃候选中抽取、归一、合并公共字段进主源，同时把这些字段从兼容副源里置空；
3. 任何副源实测、晋升或导出时，通过 `materialize_candidate_rules(master_json, delta)` 自动
   从主源补齐字段，确保 100% 完整可执行；
4. 当某副源全部字段都并入主源（Delta 归零）或与另一副源 Delta 完全一致时，自动标记为
   `status="merged"` 归档淘汰，大幅释放存储空间并显著压缩冲突队列。
"""

from __future__ import annotations

import ast
import copy
import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from sqlalchemy import select

from ..engine import load_source
from .merge import (
    NON_SEMANTIC_FIELDS,
    _clean_value,
    _is_dynamic_explore_url,
    _normalize_explore_item_url,
    _normalize_url_identity,
    compute_candidate_quality,
)
from .storage import (
    ReaderSourceCandidate,
    ReaderSourceMaster,
    ReaderSourcePref,
    get_session_factory,
    sanitize_json_value,
)

DEFAULT_CONSOLIDATE_FIELDS: tuple[str, ...] = (
    "name",
    "metadata",
    "search_url",
    "header",
    "explore",
    "replace_regex",
    "consensus",
)

# 第三方阅读器遗留的私有废字段（Legado 引擎不读取）
_THIRD_PARTY_JUNK_FIELDS: frozenset[str] = frozenset(
    {"flyersoft", "customButton", "eventListener", "serialNumber", "from"}
)

# HTTP 请求头标准大小写映射
_CANONICAL_HEADER_NAMES: dict[str, str] = {
    "user-agent": "User-Agent",
    "referer": "Referer",
    "cookie": "Cookie",
    "origin": "Origin",
    "accept": "Accept",
    "accept-language": "Accept-Language",
    "accept-encoding": "Accept-Encoding",
    "content-type": "Content-Type",
    "authorization": "Authorization",
    "x-requested-with": "X-Requested-With",
}

_SEARCH_URL_OPT_SPLIT_RE = re.compile(r",\s*\{")
_TRAILING_COMMA_RE = re.compile(r"""('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")|,\s*([}\]])""")
# 为无引号 JS 对象键补双引号（仅在引号外部匹配 `{title:` / `,url:` / `,style:`）
_UNQUOTED_JS_KEY_RE = re.compile(
    r"""('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")|([{,]\s*)([A-Za-z_][A-Za-z0-9_]*)\s*:"""
)

# Legado Default 规则里的等价简写（tag.x -> x, class.x -> .x, id.x -> #x）
_SELECTOR_TAG_RE = re.compile(r"(?:^|(?<=[@&|%!\s]))tag\.([A-Za-z][A-Za-z0-9_-]*)")
# 仅转换单个 class token（后面紧跟 `.`/`@`/`&`/`|`/`%`/`!`/结尾，避免误伤含空格的多类名 `class.foo bar`）
_SELECTOR_CLASS_RE = re.compile(
    r"(?:^|(?<=[@&|%!\s]))class\.([A-Za-z_-][A-Za-z0-9_-]*)(?=$|[.@&|%])"
)
_SELECTOR_ID_RE = re.compile(r"(?:^|(?<=[@&|%!\s]))id\.([A-Za-z_-][A-Za-z0-9_-]*)(?=$|[.@&|%])")

# 不做选择器简写改写的特殊子字段（原生正则/JS/模板脚本）
_NON_SELECTOR_SUBFIELDS: frozenset[str] = frozenset(
    {"replaceRegex", "sourceRegex", "webJs", "init", "checkKeyWord"}
)

# 仅对纯文本展示/正文类子字段执行同基底 `##去广告正则` 并集，避免误合并 URL 改写型 `##`
_TEXT_CLEANUP_SUBFIELDS: frozenset[str] = frozenset(
    {
        "content",
        "chapterName",
        "name",
        "author",
        "intro",
        "kind",
        "lastChapter",
        "wordCount",
        "updateTime",
        "title",
    }
)

# RSS 顶层选择器字段（可安全做 tag./class./id. 等价简写归一）
_RSS_SELECTOR_TOP_FIELDS: frozenset[str] = frozenset(
    {
        "ruleArticles",
        "ruleNextPage",
        "ruleTitle",
        "ruleLink",
        "ruleDescription",
        "ruleImage",
        "rulePubDate",
        "ruleContent",
    }
)

# RSS 源默认布尔/数值字段（缺省与默认值语义完全等价）
_RSS_DEFAULT_FIELDS: dict[str, Any] = {
    "type": 0,
    "showWebLog": False,
    "cacheFirst": False,
    "preload": False,
    "enableJs": True,
    "loadWithBaseUrl": True,
    "articleStyle": 0,
}

# 装饰性 Emoji、象形符号、圈数字、箭头、零宽连接符等
_EMOJI_DECOR_RE = re.compile(
    "["
    "\U0001f000-\U0001ffff"
    "\U00002600-\U000027bf"
    "\U00002460-\U000024ff"
    "\U000025a0-\U000025ff"
    "\U00002b00-\U00002bff"
    "\U00003000-\U00003002"
    "\ufe0e\ufe0f\u200d\u200b\ufeff"
    "㊣▪•●◆★☆➤►▶❖✦✧✩✪✫✬✭✮✯✿❀❁❂❃❄❅❆❇❈❉❊❋"
    "]+"
)
# 常见作者署名 / 括号标注 / 序号 / 版本后缀
_NAME_NOISE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\bby[\s.:：·\-_]*[^\s\[\]()（）【】]+"),
    re.compile(r"(?i)作者[\s.:：·\-_]*[^\s\[\]()（）【】]+"),
    re.compile(
        r"[\[\(（【](?:自写|自制|修复|修正|优化|精修|发现|精品|精选|书源|去广|纯净|备用|正版|支持正版|需登录|需要?s?vip|vip|api\d*|v\d+(?:\.\d+)?|测试|可用|有效|失效|防盗|官源|直连|满速|双端|手机版|网页版|电脑版|wap|\d{4,8})[\]\)）】]",
        re.IGNORECASE,
    ),
    re.compile(r">\s*增加[^\s]+"),
    re.compile(r"#\s*\d+\b"),
    re.compile(r"(?i)\bv\d+(?:\.\d+)*\b"),
    re.compile(r"^\d{4,8}[\s\-_.·]*"),
    re.compile(r"[\[\(（【]\s*[\]\)）】]"),
)
_NAME_EDGE_TRIM_RE = re.compile(r"^[\s\-_.:：|/\\·•~`'\"+]+|[\s\-_.:：|/\\·•~`'\"+]+$")

# 单引号 JS 字面量布尔/空值替换（仅在引号外替换）
_JS_LITERAL_TOKEN_RE = re.compile(
    r"""('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")|\b(true|false|null)\b"""
)

_CONSENSUS_TOP_FIELDS: tuple[str, ...] = (
    "header",
    "bookUrlPattern",
    "loginUrl",
    "loginUi",
    "loginCheckJs",
    "jsLib",
    "concurrentRate",
    "searchUrl",
    "sourceIcon",
    "singleUrl",
    "articleStyle",
    "loadWithBaseUrl",
    "ruleArticles",
    "ruleNextPage",
    "ruleTitle",
    "ruleLink",
    "ruleDescription",
    "ruleImage",
    "rulePubDate",
)

_BOOK_RULE_SECTIONS: tuple[str, ...] = (
    "ruleSearch",
    "ruleBookInfo",
    "ruleToc",
    "ruleContent",
    "ruleExplore",
)


def _deep_overlay(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(base)
    for key, val in override.items():
        if isinstance(val, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_overlay(out[key], val)
        else:
            out[key] = copy.deepcopy(val)
    return out


def materialize_candidate_rules(
    master_json: Optional[dict[str, Any]],
    candidate_json: Optional[dict[str, Any]],
) -> dict[str, Any]:
    """将站点主源底图与副源增量 Delta 拼装成完整的 Legado 可执行规则。"""
    cand = candidate_json if isinstance(candidate_json, dict) else {}
    if not isinstance(master_json, dict) or not master_json:
        return copy.deepcopy(cand)
    return _deep_overlay(master_json, cand)


def clean_source_name(raw_name: str) -> str:
    """清洗书源名称中的 Emoji、作者署名、括号标注与序号噪声。"""
    text = sanitize_json_value(str(raw_name or "")).strip()
    if not text:
        return ""
    cleaned = _EMOJI_DECOR_RE.sub(" ", text)
    for pattern in _NAME_NOISE_PATTERNS:
        cleaned = pattern.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned)
    cleaned = _NAME_EDGE_TRIM_RE.sub("", cleaned)
    # 避免清洗过度导致站名丢失：若结果为空则退回仅去 Emoji 的原名
    if not cleaned:
        fallback = _NAME_EDGE_TRIM_RE.sub("", re.sub(r"\s+", " ", _EMOJI_DECOR_RE.sub(" ", text)))
        return fallback or text
    return cleaned


def _strip_trailing_commas(text: str) -> str:
    """移除 JSON / JS 对象或数组里合法字符串外的尾随逗号（如 `[...,]` / `{...,}`）。"""
    return _TRAILING_COMMA_RE.sub(
        lambda m: m.group(1) if m.group(1) is not None else m.group(2),
        text,
    )


def _quote_unquoted_js_keys(text: str) -> str:
    """将无引号 JS 对象键名（如 `{title:'分类',url:'/a'}`）补双引号以便 JSON / literal 解析。"""
    return _UNQUOTED_JS_KEY_RE.sub(
        lambda m: m.group(1) if m.group(1) is not None else f'{m.group(2)}"{m.group(3)}":',
        text,
    )


def _parse_lenient_json(text: str) -> tuple[Any, str]:
    """宽松解析 JSON（支持标准 JSON、尾随逗号、无引号 JS 对象键与单引号字面量）。"""
    stripped = (text or "").strip()
    if not stripped:
        return None, "empty"
    try:
        return json.loads(stripped), "json"
    except json.JSONDecodeError:
        pass
    no_trailing = _strip_trailing_commas(stripped)
    try:
        return json.loads(no_trailing), "json"
    except json.JSONDecodeError:
        pass
    quoted_keys = _quote_unquoted_js_keys(no_trailing)
    try:
        return json.loads(quoted_keys), "json"
    except json.JSONDecodeError:
        pass
    if len(quoted_keys) > 512_000:
        return None, "unknown"
    py_like = _JS_LITERAL_TOKEN_RE.sub(
        lambda m: (
            m.group(1)
            if m.group(1) is not None
            else {"true": "True", "false": "False", "null": "None"}[m.group(2)]
        ),
        quoted_keys,
    )
    try:
        return ast.literal_eval(py_like), "js_literal"
    except (SyntaxError, ValueError):
        return None, "unknown"


def normalize_legado_selector(raw: str) -> str:
    """将 Legado Default 规则里的等价简写规范化（`tag.a`→`a`、`class.x`→`.x`、`id.x`→`#x`）。

    遇到 `@js:` / `<js>` / `{{` / `@css:` / `$.` / `//` 或 `##` 后的正则部分原样保留，绝不误改。
    """
    text = (raw or "").strip()
    if not text:
        return ""
    lower = text.lower()
    if (
        lower.startswith(("@js:", "<js>", "@css:", "@xpath:", "@json:", "$.", "$[", "//", "/"))
        or "<js>" in lower
        or "@js:" in lower
        or "{{" in text
    ):
        return text

    sel_part, sep, regex_part = text.partition("##")
    norm_sel = sel_part.strip()
    norm_sel = _SELECTOR_TAG_RE.sub(r"\1", norm_sel)
    norm_sel = _SELECTOR_CLASS_RE.sub(r".\1", norm_sel)
    norm_sel = _SELECTOR_ID_RE.sub(r"#\1", norm_sel)
    return f"{norm_sel}##{regex_part}" if sep else norm_sel


def _merge_same_base_deletion_selectors(values: list[str]) -> Optional[str]:
    """若所有选择器在 `##` 之前完全一致，且后缀均为纯删除型 `##pattern`，则并集去重合并。

    例如 `id.nr1@html` + `id.nr1@html##广告1` + `id.nr1@html##广告2` -> `#nr1@html##广告1|广告2`。
    含替换文本（第二处 `##`）、JS 或非法正则时返回 `None`，绝不破坏原规则。
    """
    if len(values) < 2:
        return None
    bases: set[str] = set()
    clauses: list[str] = []
    seen_clauses: set[str] = set()

    for raw in values:
        low = raw.lower()
        if "<js>" in low or "@js:" in low or "{{" in raw:
            return None
        base, sep, rest = raw.partition("##")
        base_s = base.strip()
        if not base_s:
            return None
        bases.add(base_s)
        if len(bases) > 1:
            return None
        if not sep:
            continue
        # 含第二处 `##` 说明带替换文本（如 `##a##b` 或 `##$##,{'webView':true}`），不合并
        if "##" in rest:
            return None
        pat = rest.strip()
        if not pat:
            continue
        if pat not in seen_clauses:
            seen_clauses.add(pat)
            clauses.append(pat)

    if len(bases) != 1 or not clauses:
        return None
    combined_pat = clauses[0] if len(clauses) == 1 else "|".join(clauses)
    try:
        re.compile(combined_pat)
    except re.error:
        return None
    return f"{next(iter(bases))}##{combined_pat}"


def normalize_book_url_pattern(raw: str, *, base_url: str = "") -> str:
    """规范化 `bookUrlPattern`：剥离同源协议域名差异、统一 `https?://` 与尾斜杠。"""
    text = (raw or "").strip()
    if not text:
        return ""
    text = _strip_default_port(text)
    base_clean = _normalize_url_clean(base_url) if base_url else ""
    base_schemeless = re.sub(r"^https?://", "", base_clean, flags=re.I).rstrip("/")
    # 把 `http://host/...` / `https://host/...` / `https?://host/...` 与相对路径统一对比
    body = re.sub(r"^https?\??://", "", text, flags=re.I)
    # 去掉转义域名里的 `\.` 仅用于前缀匹配
    body_unesc = body.replace(r"\.", ".")
    if base_schemeless and body_unesc.lower().startswith(base_schemeless.lower()):
        # 找到原 body 对应长度（考虑 `\.`）
        consumed = 0
        matched = 0
        while consumed < len(body) and matched < len(base_schemeless):
            if body[consumed : consumed + 2] == r"\.":
                consumed += 2
                matched += 1
            else:
                consumed += 1
                matched += 1
        rel = body[consumed:]
        if not rel or rel.startswith("/"):
            text = rel or "/"
    elif re.match(r"^https?://", text, flags=re.I):
        text = re.sub(r"^https?://", "https?://", text, flags=re.I)
    # 去掉末尾多余 `/?` 或 `/` 差异（保留根 `/`）
    if len(text) > 1:
        text = re.sub(r"/\??$", "", text)
    return text


def _strip_default_port(url: str) -> str:
    """移除 URL 中的默认端口（http://...:80 与 https://...:443）。"""
    text = (url or "").strip()
    text = re.sub(r"^(http://[^/:?#]+):80(?=[/?#]|$)", r"\1", text, flags=re.I)
    text = re.sub(r"^(https://[^/:?#]+):443(?=[/?#]|$)", r"\1", text, flags=re.I)
    return text


def _normalize_url_clean(raw_url: str) -> str:
    return _strip_default_port(_normalize_url_identity(raw_url))


def normalize_search_url(raw: str, *, base_url: str = "") -> str:
    """规范化 `searchUrl`：将同源完整 URL 转为相对 URI，并规范化尾部 `,{"..."}` 选项。

    动态 `@js:` / `<js>` 脚本原样保留绝不破坏。
    """
    text = (raw or "").strip()
    if not text or _is_dynamic_explore_url(text):
        return text

    match = _SEARCH_URL_OPT_SPLIT_RE.search(text)
    if match:
        head = text[: match.start()].strip()
        tail = text[match.end() - 1 :].strip()  # starts with '{'
    else:
        head = text
        tail = ""

    # 1) 同源完整 URL -> 相对 URI；无前导 `/` 的相对路径补齐 `/`
    base_clean = _normalize_url_clean(base_url) if base_url else ""
    base_schemeless = re.sub(r"^https?://", "", base_clean, flags=re.I).rstrip("/")
    if head and not head.startswith("{{"):
        head_no_port = _strip_default_port(head)
        head_schemeless = re.sub(r"^https?://", "", head_no_port, flags=re.I)
        if base_schemeless and head_schemeless.lower().startswith(base_schemeless.lower()):
            rel = head_schemeless[len(base_schemeless) :]
            if not rel or rel.startswith("/") or rel.startswith("?"):
                head = rel or "/"
        elif (
            not re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", head)
            and not head.startswith("/")
            and not head.startswith("?")
            and not head.startswith("@")
        ):
            head = f"/{head}"

    # 1.5) 对静态 Query 参数按参数名排序归一（如 `?b=2&a=1` 与 `?a=1&b=2` 等价）
    if "?" in head and "<js>" not in head.lower() and "@js:" not in head.lower():
        path_part, _, qs_part = head.partition("?")
        if qs_part and "&" in qs_part:
            params = [p for p in qs_part.split("&") if p]
            head = f"{path_part}?{'&'.join(sorted(params))}"

    if not tail:
        return head

    # 2) 规范化尾部 JSON 选项（键排序、去默认 GET / utf-8、gb2312/gbk 统一 gb18030）
    parsed, _ = _parse_lenient_json(tail)
    if not isinstance(parsed, dict):
        return f"{head},{tail}"
    opt_clean: dict[str, Any] = {}
    for k, v in parsed.items():
        ks = str(k).strip()
        if not ks or v in (None, "", {}):
            continue
        if isinstance(v, str):
            vs = v.strip()
            if not vs:
                continue
            if ks.lower() in ("method", "charset"):
                vs = vs.lower()
                ks = ks.lower()
                if ks == "charset" and vs in ("gb2312", "gbk", "gb18030"):
                    vs = "gb18030"
            opt_clean[ks] = vs
        else:
            opt_clean[ks] = v
    if opt_clean.get("method") == "get":
        opt_clean.pop("method", None)
    if opt_clean.get("charset") in ("utf-8", "utf8"):
        opt_clean.pop("charset", None)
    if not opt_clean:
        return head
    opt_str = json.dumps(opt_clean, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return f"{head},{opt_str}"


def normalize_header_json(raw: str) -> tuple[str, Optional[dict[str, str]]]:
    """规范化 `header` JSON（统一大小写键名、去缩进）；无法解析时原样返回。"""
    text = (raw or "").strip()
    if not text or _is_dynamic_explore_url(text):
        return text, None
    parsed, _ = _parse_lenient_json(text)
    if not isinstance(parsed, dict):
        return text, None
    norm: dict[str, str] = {}
    for k, v in parsed.items():
        ks = str(k).strip()
        vs = str(v).strip() if v is not None else ""
        if not ks or not vs:
            continue
        canonical_k = _CANONICAL_HEADER_NAMES.get(ks.lower(), ks)
        norm[canonical_k] = vs
    if not norm:
        return "", {}
    return json.dumps(norm, sort_keys=True, ensure_ascii=False, separators=(",", ":")), norm


def _parse_single_quoted_json_array(text: str) -> Optional[list[Any]]:
    """安全解析 Legado 常见的单引号 JS 数组字面量（如 `[{'title':..., 'url':...}]`）。"""
    if not text.startswith("[") or not text.endswith("]"):
        return None
    parsed, _ = _parse_lenient_json(text)
    return parsed if isinstance(parsed, list) else None


def parse_explore_to_entries(raw: str) -> tuple[Optional[list[dict[str, Any]]], str]:
    """将各种静态 `exploreUrl` 统一解析为标准条目列表 `(entries, kind)`。

    支持：
    - 标准 JSON 数组及带尾随逗号的宽松 JSON（`kind="json"`）
    - 单引号 JS 数组字面量（`kind="js_array"`）
    - 多行 `名称::URL` 及 `&&` 分隔格式（`kind="lines"`）
    - 动态 `@js:` / `<js>` 脚本返回 `(None, "dynamic")`
    """
    text = (raw or "").strip()
    if not text:
        return [], "empty"
    if _is_dynamic_explore_url(text):
        return None, "dynamic"

    if text.startswith("["):
        parsed, raw_kind = _parse_lenient_json(text)
        kind = "js_array" if raw_kind == "js_literal" else "json"
        if not isinstance(parsed, list):
            return None, "unknown"
        entries: list[dict[str, Any]] = []
        for item in parsed:
            if not isinstance(item, dict):
                return None, "unknown"
            title = str(item.get("title") or item.get("name") or "").strip()
            url = str(item.get("url") or "").strip()
            raw_style = item.get("style")
            style = (
                {str(k): v for k, v in raw_style.items() if v is not None and v != ""}
                if isinstance(raw_style, dict)
                else None
            )
            if not title and not url:
                continue
            entry: dict[str, Any] = {"title": title, "url": url}
            if style:
                entry["style"] = style
            entries.append(entry)
        return entries, kind

    entries = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        # Legado 允许用 `&&` 把多条 `名称::URL` 写在同一行
        segments = line.split("&&") if ("::" in line and "&&" in line) else [line]
        for seg in segments:
            part = seg.strip()
            if not part:
                continue
            title, sep, url = part.partition("::")
            if sep:
                t_s, u_s = title.strip(), url.strip()
                if t_s or u_s:
                    entries.append({"title": t_s, "url": u_s})
            else:
                entries.append({"title": "", "url": part})
    return entries, "lines"


def merge_explore_to_json_array(
    raw_explores: list[str],
    *,
    base_url: str = "",
) -> tuple[str, int, list[int]]:
    """将多条静态 `exploreUrl` 统一转为紧凑标准 JSON 数组并按归一化 URL 去重并集。

    Returns:
        `(json_array_text, total_unique_items, absorbed_indices)`
    """
    merged: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    seen_headers: set[str] = set()
    absorbed: list[int] = []

    for idx, raw in enumerate(raw_explores):
        entries, kind = parse_explore_to_entries(raw)
        if entries is None:
            continue
        absorbed.append(idx)
        for item in entries:
            url = item["url"]
            if url:
                key = _normalize_explore_item_url(url, base_url=base_url)
                if key in seen_urls:
                    continue
                seen_urls.add(key)
                merged.append(item)
            else:
                hdr = item["title"]
                if hdr in seen_headers:
                    continue
                seen_headers.add(hdr)
                merged.append(item)

    if not merged:
        return "", 0, absorbed
    return json.dumps(merged, ensure_ascii=False, separators=(",", ":")), len(merged), absorbed


def _canonical_json(value: Any) -> str:
    return json.dumps(
        _clean_value(value), sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )


def _prune_empty_dict(d: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in d.items():
        if isinstance(v, dict):
            sub = _prune_empty_dict(v)
            if sub:
                out[k] = sub
        elif v not in (None, "", []):
            out[k] = v
    return out


def _delta_md5(delta: dict[str, Any]) -> str:
    cleaned = _prune_empty_dict(delta)
    payload = json.dumps(cleaned, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.md5(payload.encode("utf-8")).hexdigest()


def _json_bytes(obj: Any) -> int:
    return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


@dataclass
class FieldConsolidationReport:
    field: str
    hoisted: bool
    cleared_candidates: int
    detail: str = ""


@dataclass
class ConsolidateSiteResult:
    source_type: str
    url_id: int
    dry_run: bool
    before_candidates: int
    after_candidates: int
    eliminated_count: int
    before_bytes: int
    after_bytes: int
    master_bytes: int
    saved_bytes: int
    master_fields: list[str]
    explore_items: int = 0
    master_name: str = ""
    field_reports: list[FieldConsolidationReport] = field(default_factory=list)
    master_json: dict[str, Any] = field(default_factory=dict)


@dataclass
class _SiteWorkContext:
    source_type: str
    url_id: int
    master: dict[str, Any]
    deltas: list[dict[str, Any]]
    priorities: list[tuple[int, int, int, int]]
    consolidated_fields: set[str] = field(default_factory=set)

    @property
    def name_key(self) -> str:
        return "bookSourceName" if self.source_type == "book" else "sourceName"

    @property
    def url_key(self) -> str:
        return "bookSourceUrl" if self.source_type == "book" else "sourceUrl"

    @property
    def explore_key(self) -> str:
        return "exploreUrl" if self.source_type == "book" else "sortUrl"

    @property
    def base_url(self) -> str:
        val = str(self.master.get(self.url_key) or "").strip()
        if val:
            return val
        for d in self.deltas:
            u = str(d.get(self.url_key) or "").strip()
            if u:
                return u
        return ""


def _consolidate_name(ctx: _SiteWorkContext) -> FieldConsolidationReport:
    key = ctx.name_key
    counts: Counter[str] = Counter()
    best_rank: dict[str, int] = {}

    master_raw = str(ctx.master.get(key) or "").strip()
    if master_raw:
        m_clean = clean_source_name(master_raw)
        if m_clean:
            counts[m_clean] += 1
            best_rank[m_clean] = -1

    for idx, d in enumerate(ctx.deltas):
        raw = str(d.get(key) or "").strip()
        if not raw:
            continue
        cleaned = clean_source_name(raw)
        if not cleaned:
            continue
        counts[cleaned] += 1
        if cleaned not in best_rank:
            best_rank[cleaned] = idx

    if not counts:
        return FieldConsolidationReport(field="name", hoisted=False, cleared_candidates=0)

    # 频次最高优先，平手时优先长度 >= 2 且来自最高优先级（已晋升/主源/高质量）候选的干净名
    best_name = sorted(
        counts.keys(),
        key=lambda n: (-counts[n], 0 if len(n) >= 2 else 1, best_rank[n], len(n), n),
    )[0]
    ctx.master[key] = best_name
    ctx.consolidated_fields.add(key)

    cleared = 0
    for d in ctx.deltas:
        if key in d:
            d.pop(key, None)
            cleared += 1
    return FieldConsolidationReport(
        field="name",
        hoisted=True,
        cleared_candidates=cleared,
        detail=f"统一干净站名「{best_name}」，置空 {cleared} 条副源名称",
    )


_BOOK_SOURCE_TYPE_MAP: dict[str, int] = {
    "": 0,
    "0": 0,
    "text": 0,
    "1": 1,
    "audio": 1,
    "2": 2,
    "image": 2,
    "3": 3,
    "file": 3,
}


def _normalize_book_source_type(value: Any) -> int | str:
    if value is None or value == "":
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    text = str(value).strip()
    mapped = _BOOK_SOURCE_TYPE_MAP.get(text.lower())
    if mapped is not None:
        return mapped
    try:
        return int(text)
    except ValueError:
        return text


def _consolidate_metadata(ctx: _SiteWorkContext) -> FieldConsolidationReport:
    cleared = 0
    hoisted_keys: list[str] = []

    # 1. 剥离非语义元数据噪声字段 + 第三方私有废字段 + 老 2.x 扁平键归一
    for d in ctx.deltas:
        for k in list(d.keys()):
            if k in NON_SEMANTIC_FIELDS or k in _THIRD_PARTY_JUNK_FIELDS:
                d.pop(k, None)
                cleared += 1
        if ctx.source_type == "book" and "ruleIntroduce" in d:
            legacy_intro = str(d.pop("ruleIntroduce") or "").strip()
            if legacy_intro:
                rbi = d.get("ruleBookInfo")
                if not isinstance(rbi, dict):
                    d["ruleBookInfo"] = {"intro": legacy_intro}
                elif not str(rbi.get("intro") or "").strip():
                    rbi["intro"] = legacy_intro
            cleared += 1
    if "enabled" not in ctx.master:
        ctx.master["enabled"] = True

    # 2. bookSourceType（0 / "TEXT" 与缺省等价）
    if ctx.source_type == "book":
        types = {_normalize_book_source_type(d.get("bookSourceType")) for d in ctx.deltas}
        if len(types) == 1:
            t_val = next(iter(types))
            ctx.master["bookSourceType"] = t_val
            ctx.consolidated_fields.add("bookSourceType")
            hoisted_keys.append(f"bookSourceType={t_val}")
            for d in ctx.deltas:
                if "bookSourceType" in d:
                    d.pop("bookSourceType", None)
                    cleared += 1

    # 3. bookSourceUrl / sourceUrl 归一化（去默认端口 :80/:443、尾斜杠/#tag，同 host+path 优先 https）
    url_key = ctx.url_key
    raw_urls = [
        str(d.get(url_key) or "").strip() for d in ctx.deltas if str(d.get(url_key) or "").strip()
    ]
    if ctx.master.get(url_key):
        raw_urls.append(str(ctx.master[url_key]).strip())
    if raw_urls:
        norm_map: dict[str, list[str]] = {}
        for u in raw_urls:
            norm = _normalize_url_clean(u)
            schemeless = re.sub(r"^https?://", "", norm)
            norm_map.setdefault(schemeless, []).append(norm)
        best_schemeless = max(norm_map.keys(), key=lambda k: len(norm_map[k]))
        candidates_u = norm_map[best_schemeless]
        https_u = [u for u in candidates_u if u.startswith("https://")]
        canonical_url = Counter(https_u or candidates_u).most_common(1)[0][0]
        ctx.master[url_key] = canonical_url
        ctx.consolidated_fields.add(url_key)
        hoisted_keys.append(url_key)
        canonical_schemeless = re.sub(r"^https?://", "", canonical_url)
        for d in ctx.deltas:
            u = str(d.get(url_key) or "").strip()
            if u and re.sub(r"^https?://", "", _normalize_url_clean(u)) == canonical_schemeless:
                d.pop(url_key, None)
                cleared += 1

    # 4. ruleReview 空对象剔除 + 共识上提
    if ctx.source_type == "book":
        non_empty_reviews: list[tuple[int, dict[str, Any], str]] = []
        for idx, d in enumerate(ctx.deltas):
            rv = d.get("ruleReview")
            if rv is None:
                continue
            cleaned_rv = _clean_value(rv)
            if not cleaned_rv:
                d.pop("ruleReview", None)
                cleared += 1
            elif isinstance(cleaned_rv, dict):
                non_empty_reviews.append((idx, cleaned_rv, _canonical_json(cleaned_rv)))
        if non_empty_reviews and len({sig for _, _, sig in non_empty_reviews}) == 1:
            ctx.master["ruleReview"] = non_empty_reviews[0][1]
            ctx.consolidated_fields.add("ruleReview")
            hoisted_keys.append("ruleReview")
            for idx, _, _ in non_empty_reviews:
                ctx.deltas[idx].pop("ruleReview", None)
                cleared += 1

    # 5. ruleSearch.checkKeyWord（纯测试书名，非执行字段）统一上提主源并从副源置空
    if ctx.source_type == "book":
        ckws: list[tuple[int, str]] = []
        for idx, d in enumerate(ctx.deltas):
            rs = d.get("ruleSearch")
            if isinstance(rs, dict) and "checkKeyWord" in rs:
                val = str(rs.get("checkKeyWord") or "").strip()
                if val:
                    ckws.append((idx, val))
                else:
                    rs.pop("checkKeyWord", None)
                    if not rs:
                        d.pop("ruleSearch", None)
                    cleared += 1
        if ckws:
            best_kw = Counter(v for _, v in ckws).most_common(1)[0][0]
            if not isinstance(ctx.master.get("ruleSearch"), dict):
                ctx.master["ruleSearch"] = {}
            ctx.master["ruleSearch"]["checkKeyWord"] = best_kw
            ctx.consolidated_fields.add("ruleSearch.checkKeyWord")
            hoisted_keys.append("ruleSearch.checkKeyWord")
            for idx, _ in ckws:
                rs = ctx.deltas[idx].get("ruleSearch")
                if isinstance(rs, dict):
                    rs.pop("checkKeyWord", None)
                    if not rs:
                        ctx.deltas[idx].pop("ruleSearch", None)
                cleared += 1

    # 6. bookUrlPattern 归一（剥离同源前缀/统一协议与尾斜杠）
    if ctx.source_type == "book":
        bup_vals: list[tuple[int, str, str]] = []
        base_u = ctx.base_url
        master_bup = str(ctx.master.get("bookUrlPattern") or "").strip()
        master_bup_norm = (
            normalize_book_url_pattern(master_bup, base_url=base_u) if master_bup else ""
        )
        for idx, d in enumerate(ctx.deltas):
            raw_bup = str(d.get("bookUrlPattern") or "").strip()
            if raw_bup:
                bup_vals.append(
                    (idx, raw_bup, normalize_book_url_pattern(raw_bup, base_url=base_u))
                )
            elif "bookUrlPattern" in d:
                d.pop("bookUrlPattern", None)
                cleared += 1
        if bup_vals:
            norms = {n for _, _, n in bup_vals if n}
            if master_bup_norm:
                norms.add(master_bup_norm)
            if len(norms) == 1:
                # 优先保留原样中最清晰/频次最高的一条写入主源
                best_bup = Counter(raw for _, raw, _ in bup_vals).most_common(1)[0][0]
                ctx.master["bookUrlPattern"] = best_bup
                ctx.consolidated_fields.add("bookUrlPattern")
                hoisted_keys.append("bookUrlPattern")
                for idx, _, _ in bup_vals:
                    ctx.deltas[idx].pop("bookUrlPattern", None)
                    cleared += 1

    # 7. RSS 源默认值字段归一（type=0, showWebLog=false, cacheFirst=false, preload=false, enableJs=true...）与 sourceIcon 上提
    if ctx.source_type == "rss":
        for field_key, default_val in _RSS_DEFAULT_FIELDS.items():
            eff_vals: set[tuple[type, Any]] = set()
            for d in ctx.deltas:
                raw_v = d.get(field_key)
                v = default_val if raw_v is None else raw_v
                eff_vals.add((type(v), v))
            if field_key in ctx.master and ctx.master[field_key] is not None:
                mv = ctx.master[field_key]
                eff_vals.add((type(mv), mv))
            if len(eff_vals) == 1:
                _, v = next(iter(eff_vals))
                if (type(v), v) != (type(default_val), default_val) or field_key in ctx.master:
                    ctx.master[field_key] = v
                ctx.consolidated_fields.add(field_key)
                hoisted_keys.append(field_key)
                for d in ctx.deltas:
                    if field_key in d:
                        d.pop(field_key, None)
                        cleared += 1

        # RSS sourceIcon 仅展示图标，投票上提主源并置空副源
        icons = [
            (idx, str(d.get("sourceIcon") or "").strip())
            for idx, d in enumerate(ctx.deltas)
            if str(d.get("sourceIcon") or "").strip()
        ]
        if icons:
            best_icon = Counter(v for _, v in icons).most_common(1)[0][0]
            ctx.master["sourceIcon"] = best_icon
            ctx.consolidated_fields.add("sourceIcon")
            hoisted_keys.append("sourceIcon")
            for idx, _ in icons:
                ctx.deltas[idx].pop("sourceIcon", None)
                cleared += 1

    return FieldConsolidationReport(
        field="metadata",
        hoisted=bool(hoisted_keys),
        cleared_candidates=cleared,
        detail=f"归一并上提 {', '.join(hoisted_keys) or '基础元数据'}（清理 {cleared} 处）",
    )


def _consolidate_search_url(ctx: _SiteWorkContext) -> FieldConsolidationReport:
    """将 `searchUrl` 统一为相对 URI 并规范化尾部 `,{"..."}` 选项，一致即上提主源并置空副源。"""
    if ctx.source_type != "book":
        return FieldConsolidationReport(field="search_url", hoisted=False, cleared_candidates=0)

    base_url = ctx.base_url
    norm_vals: list[tuple[int, str]] = []
    master_su = str(ctx.master.get("searchUrl") or "").strip()
    if master_su:
        master_su = normalize_search_url(master_su, base_url=base_url)
        ctx.master["searchUrl"] = master_su

    for idx, d in enumerate(ctx.deltas):
        raw_su = str(d.get("searchUrl") or "").strip()
        if not raw_su:
            if "searchUrl" in d:
                d.pop("searchUrl", None)
            continue
        norm = normalize_search_url(raw_su, base_url=base_url)
        d["searchUrl"] = norm
        norm_vals.append((idx, norm))

    if not norm_vals:
        return FieldConsolidationReport(field="search_url", hoisted=False, cleared_candidates=0)

    uniq = {v for _, v in norm_vals}
    if master_su:
        uniq.add(master_su)
    if len(uniq) == 1:
        canonical_su = next(iter(uniq))
        ctx.master["searchUrl"] = canonical_su
        ctx.consolidated_fields.add("searchUrl")
        cleared = 0
        for idx, _ in norm_vals:
            ctx.deltas[idx].pop("searchUrl", None)
            cleared += 1
        return FieldConsolidationReport(
            field="search_url",
            hoisted=True,
            cleared_candidates=cleared,
            detail=f"URI 与选项归一后全站一致，上提主源并置空 {cleared} 条副源 searchUrl",
        )

    # 即使仍有多种不同搜索接口（如 GET vs POST），与主源一致的副源仍可置空
    cleared = 0
    if master_su:
        for idx, val in norm_vals:
            if val == master_su:
                ctx.deltas[idx].pop("searchUrl", None)
                cleared += 1
    return FieldConsolidationReport(
        field="search_url",
        hoisted=bool(master_su),
        cleared_candidates=cleared,
        detail=f"已规范化为相对 URI 与紧凑选项（剩余 {len(uniq)} 种搜索接口差异）",
    )


def _consolidate_header(ctx: _SiteWorkContext) -> FieldConsolidationReport:
    """规范化 `header` JSON 键名大小写与空格；纯 User-Agent 差异自动归一上提主源。"""
    parsed_list: list[tuple[int, str, Optional[dict[str, str]]]] = []
    master_raw = str(ctx.master.get("header") or "").strip()
    master_norm, master_dict = normalize_header_json(master_raw) if master_raw else ("", None)
    if master_norm:
        ctx.master["header"] = master_norm

    for idx, d in enumerate(ctx.deltas):
        raw_h = str(d.get("header") or "").strip()
        if not raw_h:
            if "header" in d:
                d.pop("header", None)
            continue
        norm_s, norm_d = normalize_header_json(raw_h)
        if not norm_s:
            d.pop("header", None)
            continue
        d["header"] = norm_s
        parsed_list.append((idx, norm_s, norm_d))

    if not parsed_list:
        return FieldConsolidationReport(field="header", hoisted=False, cleared_candidates=0)

    # 1) 规范化后全站完全一致
    uniq_strs = {s for _, s, _ in parsed_list}
    if master_norm:
        uniq_strs.add(master_norm)
    if len(uniq_strs) == 1:
        val = next(iter(uniq_strs))
        ctx.master["header"] = val
        ctx.consolidated_fields.add("header")
        for idx, _, _ in parsed_list:
            ctx.deltas[idx].pop("header", None)
        return FieldConsolidationReport(
            field="header",
            hoisted=True,
            cleared_candidates=len(parsed_list),
            detail=f"请求头规范化后全站一致，上提主源并置空 {len(parsed_list)} 条副源",
        )

    # 2) 所有 header 都仅含 User-Agent（无 Cookie/Referer/Authorization 等功能头）-> 投票收敛为统一 UA
    all_dicts = [nd for _, _, nd in parsed_list]
    if master_dict is not None:
        all_dicts.append(master_dict)
    if all(isinstance(nd, dict) and set(nd.keys()) <= {"User-Agent"} for nd in all_dicts):
        best_hdr = Counter(s for _, s, _ in parsed_list).most_common(1)[0][0]
        ctx.master["header"] = best_hdr
        ctx.consolidated_fields.add("header")
        for idx, _, _ in parsed_list:
            ctx.deltas[idx].pop("header", None)
        return FieldConsolidationReport(
            field="header",
            hoisted=True,
            cleared_candidates=len(parsed_list),
            detail=f"仅 User-Agent 版本差异，统一主源 UA 并置空 {len(parsed_list)} 条副源 header",
        )

    return FieldConsolidationReport(
        field="header",
        hoisted=False,
        cleared_candidates=0,
        detail="含不同功能性请求头（Cookie/Referer 等），保留在各副源中",
    )


def _rule_explore_core_sig(re_dict: Any) -> str:
    """提取 `ruleExplore` 的核心抓取键 `(bookList, bookUrl)` 签名（经选择器等价简写归一）。"""
    if not isinstance(re_dict, dict):
        return ""
    bl = normalize_legado_selector(str(re_dict.get("bookList") or ""))
    bu = normalize_legado_selector(str(re_dict.get("bookUrl") or ""))
    if not bl and not bu:
        return ""
    return f"{bl}\n{bu}"


def _consolidate_explore(ctx: _SiteWorkContext) -> tuple[FieldConsolidationReport, int]:
    exp_key = ctx.explore_key
    base_url = ctx.base_url

    if ctx.source_type == "book":
        # 选出主导 ruleExplore（优先已晋升/实测通过且频次最高的非空 ruleExplore）
        sig_to_rule: dict[str, dict[str, Any]] = {}
        sig_score: dict[str, tuple[int, int]] = {}
        master_re = ctx.master.get("ruleExplore")
        if isinstance(master_re, dict) and _clean_value(master_re):
            msig = _canonical_json(master_re)
            sig_to_rule[msig] = copy.deepcopy(master_re)
            sig_score[msig] = (1, 1)

        cand_re_sigs: list[str] = []
        cand_core_sigs: list[str] = []
        for idx, d in enumerate(ctx.deltas):
            re_val = d.get("ruleExplore")
            cleaned_re = _clean_value(re_val) if isinstance(re_val, dict) else {}
            if cleaned_re:
                sig = _canonical_json(cleaned_re)
                cand_re_sigs.append(sig)
                cand_core_sigs.append(_rule_explore_core_sig(cleaned_re))
                sig_to_rule.setdefault(sig, cleaned_re)
                prev_cnt, prev_best = sig_score.get(sig, (0, 0))
                is_strong = 1 if ctx.priorities[idx][0] == 0 or ctx.priorities[idx][1] == 0 else 0
                sig_score[sig] = (prev_cnt + 1, max(prev_best, is_strong))
            else:
                cand_re_sigs.append("")
                cand_core_sigs.append("")

        dominant_re_sig = ""
        dominant_core_sig = ""
        if sig_score:
            dominant_re_sig = max(
                sig_score.keys(), key=lambda s: (sig_score[s][1], sig_score[s][0])
            )
            ctx.master["ruleExplore"] = sig_to_rule[dominant_re_sig]
            dominant_core_sig = _rule_explore_core_sig(sig_to_rule[dominant_re_sig])
            ctx.consolidated_fields.add("ruleExplore")

        # 收集与主导 ruleExplore 核心（bookList + bookUrl）兼容的副源 exploreUrl
        compat_indices: list[int] = []
        compat_explores: list[str] = []
        master_exp = str(ctx.master.get(exp_key) or "").strip()
        if master_exp:
            compat_explores.append(master_exp)
        for idx, d in enumerate(ctx.deltas):
            is_compat = cand_re_sigs[idx] in ("", dominant_re_sig) or (
                bool(dominant_core_sig) and cand_core_sigs[idx] == dominant_core_sig
            )
            if is_compat:
                compat_indices.append(idx)
                exp_val = str(d.get(exp_key) or "").strip()
                if exp_val:
                    compat_explores.append(exp_val)

        cleared = 0
        # 先把与主导一致的 ruleExplore 从副源置空
        if dominant_re_sig:
            for idx, sig in enumerate(cand_re_sigs):
                if sig == dominant_re_sig and "ruleExplore" in ctx.deltas[idx]:
                    ctx.deltas[idx].pop("ruleExplore", None)
                    cleared += 1

        if not compat_explores:
            return (
                FieldConsolidationReport(
                    field="explore",
                    hoisted=bool(dominant_re_sig),
                    cleared_candidates=cleared,
                    detail="无静态发现页条目" if not dominant_re_sig else "已上提公共 ruleExplore",
                ),
                0,
            )

        # 单条纯裸路径发现页（如 `/browse`，无 `::`/换行/`&&`）直接原样上提主源，避免包成 JSON 数组反而膨胀体积
        if (
            len(compat_explores) == 1
            and "::" not in compat_explores[0]
            and "\n" not in compat_explores[0]
            and "&&" not in compat_explores[0]
            and not compat_explores[0].startswith("[")
            and not _is_dynamic_explore_url(compat_explores[0])
        ):
            ctx.master[exp_key] = compat_explores[0]
            ctx.master["enabledExplore"] = True
            ctx.consolidated_fields.add(exp_key)
            for idx in compat_indices:
                if exp_key in ctx.deltas[idx]:
                    ctx.deltas[idx].pop(exp_key, None)
                    cleared += 1
            return (
                FieldConsolidationReport(
                    field="explore",
                    hoisted=True,
                    cleared_candidates=cleared,
                    detail="单条裸 URL 发现页直接上提主源",
                ),
                1,
            )

        # 尝试将所有兼容静态 exploreUrl 统一转为标准 JSON 数组并集去重
        merged_json, item_count, absorbed_rel = merge_explore_to_json_array(
            compat_explores, base_url=base_url
        )
        offset = 1 if master_exp else 0
        absorbed_cand_indices: set[int] = set()
        if merged_json:
            ctx.master[exp_key] = merged_json
            ctx.master["enabledExplore"] = True
            ctx.consolidated_fields.add(exp_key)
            # 映射 absorbed_rel 回原始副源下标
            non_empty_compat = [
                idx for idx in compat_indices if str(ctx.deltas[idx].get(exp_key) or "").strip()
            ]
            for rel_i in absorbed_rel:
                if rel_i >= offset:
                    mapped_pos = rel_i - offset
                    if 0 <= mapped_pos < len(non_empty_compat):
                        absorbed_cand_indices.add(non_empty_compat[mapped_pos])
            for idx in absorbed_cand_indices:
                ctx.deltas[idx].pop(exp_key, None)
                cleared += 1
            return (
                FieldConsolidationReport(
                    field="explore",
                    hoisted=True,
                    cleared_candidates=cleared,
                    detail=f"统一转为标准 JSON 数组（{item_count} 个去重分类），置空 {len(absorbed_cand_indices)} 条副源 exploreUrl",
                ),
                item_count,
            )

        # 全是动态 JS 且完全一致时也可上提主源
        unique_dyn = {e for e in compat_explores if e}
        if len(unique_dyn) == 1:
            ctx.master[exp_key] = next(iter(unique_dyn))
            ctx.consolidated_fields.add(exp_key)
            for idx in compat_indices:
                if exp_key in ctx.deltas[idx]:
                    ctx.deltas[idx].pop(exp_key, None)
                    cleared += 1
            return (
                FieldConsolidationReport(
                    field="explore",
                    hoisted=True,
                    cleared_candidates=cleared,
                    detail=f"同站一致动态 JS 发现页已上提主源，置空 {cleared} 处",
                ),
                0,
            )

        return (
            FieldConsolidationReport(
                field="explore",
                hoisted=bool(dominant_re_sig),
                cleared_candidates=cleared,
                detail="发现页含多份不同动态 JS 脚本，保留在各副源中",
            ),
            0,
        )

    # RSS 源 sortUrl 统一去重合并
    raw_sorts = [
        str(d.get(exp_key) or "").strip() for d in ctx.deltas if str(d.get(exp_key) or "").strip()
    ]
    if ctx.master.get(exp_key):
        raw_sorts.insert(0, str(ctx.master[exp_key]).strip())
    if not raw_sorts:
        return FieldConsolidationReport(field="explore", hoisted=False, cleared_candidates=0), 0
    seen_s: set[str] = set()
    lines: list[str] = []
    for raw in raw_sorts:
        entries, _ = parse_explore_to_entries(raw)
        if not entries:
            continue
        for item in entries:
            key = _normalize_explore_item_url(item["url"], base_url=base_url)
            if not key or key in seen_s:
                continue
            seen_s.add(key)
            lines.append(f"{item['title']}::{item['url']}" if item["title"] else item["url"])
    if not lines:
        return FieldConsolidationReport(field="explore", hoisted=False, cleared_candidates=0), 0
    ctx.master[exp_key] = "\n".join(lines)
    ctx.consolidated_fields.add(exp_key)
    cleared = 0
    for d in ctx.deltas:
        if exp_key in d and not _is_dynamic_explore_url(str(d[exp_key])):
            d.pop(exp_key, None)
            cleared += 1
    return (
        FieldConsolidationReport(
            field="explore",
            hoisted=True,
            cleared_candidates=cleared,
            detail=f"RSS sortUrl 去重合并（{len(lines)} 项），置空 {cleared} 条副源",
        ),
        len(lines),
    )


def _split_simple_deletion_regex(raw: str) -> Optional[list[str]]:
    """把纯删除型 Legado replaceRegex（每行 `##pattern`，无第二段替换文本）拆成条目列表。"""
    text = (raw or "").strip()
    if not text:
        return []
    clauses: list[str] = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if not s.startswith("##"):
            return None
        rest = s[2:]
        # 若含第二处 `##` 说明带替换文本（如 `##a##b`），不做粗暴拆并
        if "##" in rest:
            return None
        if rest:
            clauses.append(rest)
    return clauses


def _consolidate_replace_regex(ctx: _SiteWorkContext) -> FieldConsolidationReport:
    if ctx.source_type != "book":
        return FieldConsolidationReport(field="replace_regex", hoisted=False, cleared_candidates=0)

    values: list[tuple[int, str]] = []
    master_rc = ctx.master.get("ruleContent")
    master_rr = (
        str(master_rc.get("replaceRegex") or "").strip() if isinstance(master_rc, dict) else ""
    )
    for idx, d in enumerate(ctx.deltas):
        rc = d.get("ruleContent")
        if isinstance(rc, dict):
            val = str(rc.get("replaceRegex") or "").strip()
            if val:
                values.append((idx, val))
    if not values:
        return FieldConsolidationReport(field="replace_regex", hoisted=False, cleared_candidates=0)

    # 1) 全员一致直接上提
    uniq = {v for _, v in values}
    if master_rr:
        uniq.add(master_rr)
    if len(uniq) == 1:
        val = next(iter(uniq))
        ctx.master.setdefault("ruleContent", {})
        if isinstance(ctx.master["ruleContent"], dict):
            ctx.master["ruleContent"]["replaceRegex"] = val
            ctx.consolidated_fields.add("ruleContent.replaceRegex")
            cleared = 0
            for idx, _ in values:
                ctx.deltas[idx]["ruleContent"].pop("replaceRegex", None)
                if not ctx.deltas[idx]["ruleContent"]:
                    ctx.deltas[idx].pop("ruleContent", None)
                cleared += 1
            return FieldConsolidationReport(
                field="replace_regex",
                hoisted=True,
                cleared_candidates=cleared,
                detail=f"一致去广告正则已上提主源，置空 {cleared} 条副源",
            )

    # 2) 纯删除型 `##pattern` 安全并集去重
    merged_clauses: list[str] = []
    seen: set[str] = set()
    simple_indices: list[int] = []
    if master_rr:
        m_clauses = _split_simple_deletion_regex(master_rr)
        if m_clauses is not None:
            for c in m_clauses:
                if c not in seen:
                    seen.add(c)
                    merged_clauses.append(c)
    for idx, val in values:
        clauses = _split_simple_deletion_regex(val)
        if clauses is None:
            continue
        simple_indices.append(idx)
        for c in clauses:
            if c not in seen:
                seen.add(c)
                merged_clauses.append(c)

    if merged_clauses and simple_indices:
        ctx.master.setdefault("ruleContent", {})
        if isinstance(ctx.master["ruleContent"], dict):
            ctx.master["ruleContent"]["replaceRegex"] = "\n".join(f"##{c}" for c in merged_clauses)
            ctx.consolidated_fields.add("ruleContent.replaceRegex")
            for idx in simple_indices:
                ctx.deltas[idx]["ruleContent"].pop("replaceRegex", None)
                if not ctx.deltas[idx]["ruleContent"]:
                    ctx.deltas[idx].pop("ruleContent", None)
            return FieldConsolidationReport(
                field="replace_regex",
                hoisted=True,
                cleared_candidates=len(simple_indices),
                detail=f"去广告正则并集去重（{len(merged_clauses)} 条），置空 {len(simple_indices)} 条副源",
            )

    return FieldConsolidationReport(
        field="replace_regex",
        hoisted=False,
        cleared_candidates=0,
        detail="含复杂替换正则，保留在各副源中",
    )


def _consolidate_consensus(ctx: _SiteWorkContext) -> FieldConsolidationReport:
    """将全站达成一致（所有非空副源完全相同）的顶层字段与 rule*.子字段上提主源并置空副源。"""
    hoisted: list[str] = []
    cleared = 0

    # 1. 顶层一致性字段
    top_fields = list(_CONSENSUS_TOP_FIELDS)
    if ctx.source_type == "rss" and "ruleContent" not in top_fields:
        top_fields.append("ruleContent")
    for key in top_fields:
        is_rss_sel = ctx.source_type == "rss" and key in _RSS_SELECTOR_TOP_FIELDS
        defined: list[tuple[int, Any, str]] = []
        for idx, d in enumerate(ctx.deltas):
            if key not in d:
                continue
            val = _clean_value(d[key])
            if val in (None, "", {}, []):
                d.pop(key, None)
                cleared += 1
                continue
            if is_rss_sel and isinstance(val, str):
                val = normalize_legado_selector(val)
                d[key] = val
            defined.append((idx, val, _canonical_json(val)))
        if not defined:
            continue
        sigs = {sig for _, _, sig in defined}
        master_val = _clean_value(ctx.master.get(key))
        if master_val not in (None, "", {}, []):
            if is_rss_sel and isinstance(master_val, str):
                master_val = normalize_legado_selector(master_val)
                ctx.master[key] = master_val
            sigs.add(_canonical_json(master_val))
        if len(sigs) == 1:
            ctx.master[key] = defined[0][1]
            ctx.consolidated_fields.add(key)
            hoisted.append(key)
            for idx, _, _ in defined:
                ctx.deltas[idx].pop(key, None)
                cleared += 1

    # 2. 书源 ruleSearch / ruleBookInfo / ruleToc / ruleContent / ruleExplore 子字段：
    #    - 先做 Legado 选择器等价简写归一（tag.a->a, class.x->.x, id.x->#x）
    #    - 归一后一致直接上提主源并置空副源
    #    - 若基础选择器一致且仅差末尾纯删除型 `##去广告正则`，安全并集去重后上提主源并置空副源
    if ctx.source_type == "book":
        for sec in _BOOK_RULE_SECTIONS:
            all_sub_keys: set[str] = set()
            for d in ctx.deltas:
                sub = d.get(sec)
                if isinstance(sub, dict):
                    all_sub_keys.update(str(k) for k in sub.keys())
            for sub_key in sorted(all_sub_keys):
                can_norm_sel = sub_key not in _NON_SELECTOR_SUBFIELDS
                defined_sub: list[tuple[int, Any, str]] = []
                for idx, d in enumerate(ctx.deltas):
                    sub = d.get(sec)
                    if not isinstance(sub, dict) or sub_key not in sub:
                        continue
                    val = _clean_value(sub[sub_key])
                    if val in (None, "", {}, []):
                        sub.pop(sub_key, None)
                        if not sub:
                            d.pop(sec, None)
                        cleared += 1
                        continue
                    if can_norm_sel and isinstance(val, str):
                        val = normalize_legado_selector(val)
                        sub[sub_key] = val
                    defined_sub.append((idx, val, _canonical_json(val)))
                if not defined_sub:
                    continue
                sigs = {sig for _, _, sig in defined_sub}
                master_sec = ctx.master.get(sec)
                master_norm_val: Any = None
                if isinstance(master_sec, dict) and sub_key in master_sec:
                    mv = _clean_value(master_sec[sub_key])
                    if mv not in (None, "", {}, []):
                        if can_norm_sel and isinstance(mv, str):
                            mv = normalize_legado_selector(mv)
                            master_sec[sub_key] = mv
                        master_norm_val = mv
                        sigs.add(_canonical_json(mv))

                hoist_val: Any = None
                if len(sigs) == 1:
                    hoist_val = defined_sub[0][1]
                elif (
                    can_norm_sel
                    and sub_key in _TEXT_CLEANUP_SUBFIELDS
                    and all(isinstance(v, str) for _, v, _ in defined_sub)
                ):
                    str_vals = [v for _, v, _ in defined_sub]
                    if isinstance(master_norm_val, str):
                        str_vals.insert(0, master_norm_val)
                    merged_sel = _merge_same_base_deletion_selectors(str_vals)
                    if merged_sel is not None:
                        hoist_val = merged_sel

                if hoist_val is not None:
                    if not isinstance(ctx.master.get(sec), dict):
                        ctx.master[sec] = {}
                    ctx.master[sec][sub_key] = hoist_val
                    ctx.consolidated_fields.add(f"{sec}.{sub_key}")
                    hoisted.append(f"{sec}.{sub_key}")
                    for idx, _, _ in defined_sub:
                        sec_dict = ctx.deltas[idx].get(sec)
                        if isinstance(sec_dict, dict):
                            sec_dict.pop(sub_key, None)
                            if not sec_dict:
                                ctx.deltas[idx].pop(sec, None)
                        cleared += 1

    return FieldConsolidationReport(
        field="consensus",
        hoisted=bool(hoisted),
        cleared_candidates=cleared,
        detail=(
            f"共识上提 {len(hoisted)} 个字段（{', '.join(hoisted[:6])}{'…' if len(hoisted) > 6 else ''}），置空 {cleared} 处"
            if hoisted
            else "无新增全站一致字段"
        ),
    )


FIELD_CONSOLIDATORS: dict[str, Callable[[_SiteWorkContext], Any]] = {
    "name": _consolidate_name,
    "metadata": _consolidate_metadata,
    "search_url": _consolidate_search_url,
    "header": _consolidate_header,
    "explore": _consolidate_explore,
    "replace_regex": _consolidate_replace_regex,
    "consensus": _consolidate_consensus,
}


def consolidate_site_candidates(
    source_type: str,
    url_id: int,
    *,
    fields: Optional[list[str]] = None,
    dry_run: bool = False,
    apply_to_active: bool = True,
    database_url: Optional[str] = None,
) -> ConsolidateSiteResult:
    """对单个站点的全部活跃候选执行逐字段主源抽取合并、副源字段置空与空/重副源自动淘汰。"""
    enabled_fields = [
        f for f in (fields or list(DEFAULT_CONSOLIDATE_FIELDS)) if f in FIELD_CONSOLIDATORS
    ]
    if not enabled_fields:
        enabled_fields = list(DEFAULT_CONSOLIDATE_FIELDS)

    uid = int(url_id)
    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        rows = list(
            session.execute(
                select(ReaderSourceCandidate).where(
                    ReaderSourceCandidate.source_type == source_type,
                    ReaderSourceCandidate.url_id == uid,
                    ReaderSourceCandidate.status.notin_(("rejected", "merged")),
                )
            )
            .scalars()
            .all()
        )
        if not rows:
            return ConsolidateSiteResult(
                source_type=source_type,
                url_id=uid,
                dry_run=dry_run,
                before_candidates=0,
                after_candidates=0,
                eliminated_count=0,
                before_bytes=0,
                after_bytes=0,
                master_bytes=0,
                saved_bytes=0,
                master_fields=[],
            )

        existing_master = session.get(ReaderSourceMaster, (source_type, uid))
        master_base = (
            copy.deepcopy(existing_master.master_json)
            if (existing_master and isinstance(existing_master.master_json, dict))
            else {}
        )
        pref = session.get(ReaderSourcePref, (source_type, uid))

        # 优先级排序：promoted > probe_ok > quality_score > id desc
        def _row_priority(r: ReaderSourceCandidate) -> tuple[int, int, int, int]:
            return (
                0 if r.status == "promoted" else 1,
                0 if r.probe_ok is True else (1 if r.probe_ok is None else 2),
                -int(r.quality_score or 0),
                -int(r.id),
            )

        rows.sort(key=_row_priority)
        before_bytes = sum(_json_bytes(r.source_json) for r in rows) + (
            _json_bytes(master_base) if master_base else 0
        )

        # 先把每个候选还原成完整规则再统一跑字段合并，保证幂等可反复执行
        deltas: list[dict[str, Any]] = [
            sanitize_json_value(
                materialize_candidate_rules(master_base, r.source_json)
                if r.is_delta
                else copy.deepcopy(r.source_json if isinstance(r.source_json, dict) else {})
            )
            for r in rows
        ]
        priorities = [_row_priority(r) for r in rows]

        ctx = _SiteWorkContext(
            source_type=source_type,
            url_id=uid,
            master=copy.deepcopy(master_base),
            deltas=deltas,
            priorities=priorities,
            consolidated_fields=set(existing_master.consolidated_fields if existing_master else []),
        )

        reports: list[FieldConsolidationReport] = []
        explore_items = 0
        for fname in enabled_fields:
            if fname == "explore":
                rep, explore_items = _consolidate_explore(ctx)
                reports.append(rep)
            else:
                reports.append(FIELD_CONSOLIDATORS[fname](ctx))

        # 清理每个副源 Delta 里的空壳字典
        ctx.deltas = [_prune_empty_dict(d) for d in ctx.deltas]
        ctx.master = _prune_empty_dict(sanitize_json_value(ctx.master))

        # 副源去重与自然淘汰：
        # 1) 相同剩余 Delta 只保留最高优先级 1 条，其余归档为 merged
        # 2) 若既有空 Delta（100% 已并入主源）又有其他副源，只保留主代表（若需要）或归档多余空副源
        keep_indices: list[int] = []
        eliminate_indices: list[int] = []
        seen_delta_sigs: dict[str, int] = {}

        for idx, delta in enumerate(ctx.deltas):
            sig = _delta_md5(delta)
            if sig in seen_delta_sigs:
                eliminate_indices.append(idx)
                continue
            seen_delta_sigs[sig] = idx
            keep_indices.append(idx)

        # 若保留的副源数量 >= 2，且其中有空 Delta（非 promoted），则空 Delta 已被主源完全覆盖，直接归档淘汰
        if len(keep_indices) >= 2:
            pruned_keep: list[int] = []
            for idx in keep_indices:
                if not ctx.deltas[idx] and rows[idx].status != "promoted":
                    eliminate_indices.append(idx)
                else:
                    pruned_keep.append(idx)
            keep_indices = pruned_keep or keep_indices[:1]

        master_bytes = _json_bytes(ctx.master)
        after_cand_bytes = sum(_json_bytes(ctx.deltas[idx]) for idx in keep_indices)
        after_bytes = master_bytes + after_cand_bytes
        saved_bytes = max(0, before_bytes - after_bytes)
        master_name = str(ctx.master.get(ctx.name_key) or "").strip()

        if not dry_run:
            if existing_master is None:
                existing_master = ReaderSourceMaster(
                    source_type=source_type,
                    url_id=uid,
                    master_json=ctx.master,
                    consolidated_fields=sorted(ctx.consolidated_fields),
                    source_count=len(rows),
                )
                session.add(existing_master)
            else:
                existing_master.master_json = ctx.master
                existing_master.consolidated_fields = sorted(ctx.consolidated_fields)
                existing_master.source_count = len(rows)

            for idx in keep_indices:
                row = rows[idx]
                row.source_json = ctx.deltas[idx]
                row.is_delta = True
                if master_name:
                    row.name = master_name[:255]

            # 若最终只收敛成 1 条，直接把这唯一代表标为 promoted，让该站退出冲突队列
            if len(keep_indices) == 1:
                rows[keep_indices[0]].status = "promoted"

            for idx in eliminate_indices:
                row = rows[idx]
                row.status = "merged"
                row.source_json = {}
                row.is_delta = True

            # 同步更新未锁定的生效源池（写入完整拼装规则，保证下游 C 端与发布 100% 透明兼容）
            if apply_to_active and pref is not None and not pref.manual_locked:
                winner_idx = keep_indices[0]
                winner_full = sanitize_json_value(
                    materialize_candidate_rules(ctx.master, ctx.deltas[winner_idx])
                )
                spec = load_source(winner_full, source_type=source_type)
                pref.source_json = winner_full
                if master_name:
                    pref.name = master_name[:255]
                pref.is_complete = bool(spec.is_complete)
                pref.needs_js = bool(spec.needs_js())
                pref.has_explore = bool(
                    any(kind.url for kind in spec.explore_kinds())
                    and (
                        spec.has_rule("ruleExplore", "bookList")
                        or spec.has_rule("ruleSearch", "bookList")
                    )
                )
                # 同步刷新代表候选质量分
                rows[winner_idx].quality_score = compute_candidate_quality(spec)

            session.commit()

        return ConsolidateSiteResult(
            source_type=source_type,
            url_id=uid,
            dry_run=dry_run,
            before_candidates=len(rows),
            after_candidates=len(keep_indices),
            eliminated_count=len(eliminate_indices),
            before_bytes=before_bytes,
            after_bytes=after_bytes,
            master_bytes=master_bytes,
            saved_bytes=saved_bytes,
            master_fields=sorted(ctx.consolidated_fields),
            explore_items=explore_items,
            master_name=master_name,
            field_reports=reports,
            master_json=ctx.master,
        )


__all__ = [
    "DEFAULT_CONSOLIDATE_FIELDS",
    "FIELD_CONSOLIDATORS",
    "ConsolidateSiteResult",
    "FieldConsolidationReport",
    "clean_source_name",
    "consolidate_site_candidates",
    "materialize_candidate_rules",
    "merge_explore_to_json_array",
    "normalize_book_url_pattern",
    "normalize_header_json",
    "normalize_legado_selector",
    "normalize_search_url",
    "parse_explore_to_entries",
]
