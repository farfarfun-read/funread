"""B 端源池静态快照构建器：从 reader_source_prefs 导出分桶分片、频道清单、主订阅源与 HTML 页。

核心原则：
1. 纯离线可构建、可测试：不依赖 fundrive，直接产出内存文件映射 `SnapshotBundle`。
2. 固定主入口（`dist/entry.json`）：`sourceUrl` 永久锁定不变，支持在 App 内一键原地自更新。
3. 质量分桶 + 双重上限切片（条数上限 & 体积上限）：精选实测源优先，避免手机端导入卡顿或 GitHub 拒收。
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import Text, cast, func, select

from funread.base import config

if TYPE_CHECKING:
    from ...reader.storage import ReaderSourcePref

DEFAULT_PUBLISH_REPO = "farfarfun-read/funread-cache"
DEFAULT_PUBLISH_BRANCH = "master"
DEFAULT_DIST_DIR = "dist"
ENTRY_SCHEMA_VERSION = 2
DEFAULT_PART_MAX_ITEMS = 1000
DEFAULT_PART_MAX_BYTES = 5_000_000  # < 5 MB（默认 1000 条/片、上限 2000 条且单分片严格小于 5 MB）


@dataclass(frozen=True)
class PublishConfig:
    repo: str = DEFAULT_PUBLISH_REPO
    branch: str = DEFAULT_PUBLISH_BRANCH
    dist_dir: str = DEFAULT_DIST_DIR
    github_token: str = ""

    @property
    def repo_owner(self) -> str:
        owner, _, _ = self.repo.partition("/")
        return owner.strip()

    @property
    def repo_name(self) -> str:
        _, _, name = self.repo.partition("/")
        return name.strip()

    @property
    def normalized_dist_dir(self) -> str:
        return self.dist_dir.strip("/")

    @property
    def pages_base_url(self) -> str:
        prefix = f"{self.normalized_dist_dir}/" if self.normalized_dist_dir else ""
        return f"https://{self.repo_owner}.github.io/{self.repo_name}/{prefix}"

    @property
    def jsdelivr_base_url(self) -> str:
        prefix = f"{self.normalized_dist_dir}/" if self.normalized_dist_dir else ""
        return f"https://cdn.jsdelivr.net/gh/{self.repo}@{self.branch}/{prefix}"

    @property
    def raw_base_url(self) -> str:
        prefix = f"{self.normalized_dist_dir}/" if self.normalized_dist_dir else ""
        return f"https://raw.githubusercontent.com/{self.repo}/{self.branch}/{prefix}"

    @property
    def mirrors(self) -> dict[str, str]:
        return {
            "pages": self.pages_base_url,
            "jsdelivr": self.jsdelivr_base_url,
            "raw": self.raw_base_url,
        }

    @property
    def entry_url(self) -> str:
        return f"{self.pages_base_url}entry.json"

    @property
    def portal_url(self) -> str:
        return f"{self.pages_base_url}index.html"


def resolve_publish_config(
    *,
    repo: Optional[str] = None,
    branch: Optional[str] = None,
    dist_dir: Optional[str] = None,
    github_token: Optional[str] = None,
) -> PublishConfig:
    """解析发布配置：显式参数 > config.toml [publish] > funsecret > 默认值。"""
    resolved_repo = (
        repo
        or config.resolve_setting(
            "publish_repo",
            candidates=(("publish", "repo"),),
            secret=None,
        )
        or DEFAULT_PUBLISH_REPO
    )
    resolved_branch = (
        branch
        or config.resolve_setting(
            "publish_branch",
            candidates=(("publish", "branch"),),
            secret=None,
        )
        or DEFAULT_PUBLISH_BRANCH
    )
    resolved_dist = (
        dist_dir
        if dist_dir is not None
        else (
            config.resolve_setting(
                "publish_dist_dir",
                candidates=(("publish", "dist_dir"),),
                secret=None,
            )
            or DEFAULT_DIST_DIR
        )
    )
    resolved_token = (
        github_token
        or config.resolve_setting(
            "publish_github_token",
            candidates=(("publish", "github_token"), ("publish", "token")),
            secret=("publish", "github", "token"),
        )
        or config.read_secret_value(
            cate1="fundrive",
            cate2="github",
            cate3="access_token",
        )
        or os.getenv("GITHUB_ACCESS_TOKEN")
        or os.getenv("GITHUB_TOKEN")
        or ""
    )
    return PublishConfig(
        repo=str(resolved_repo).strip(),
        branch=str(resolved_branch).strip(),
        dist_dir=str(resolved_dist).strip("/"),
        github_token=str(resolved_token).strip(),
    )


def _has_fundrive() -> bool:
    try:
        import fundrive.drives.github  # noqa: F401

        return True
    except ImportError:
        return False


def is_github_publish_configured(cfg: Optional[PublishConfig] = None) -> bool:
    """检查当前环境是否具备推送到 GitHub 的条件（安装了 fundrive 且解析到 token）。"""
    resolved = cfg or resolve_publish_config()
    return bool(
        _has_fundrive() and resolved.github_token and resolved.repo_owner and resolved.repo_name
    )


@dataclass(frozen=True)
class BucketSpec:
    key: str
    source_type: str
    subpath: str
    title: str
    description: str
    group_tag: str
    icon_asset: str


BUCKET_SPECS: tuple[BucketSpec, ...] = (
    BucketSpec(
        key="book_verified",
        source_type="book",
        subpath="book/verified",
        title="精选实测书源",
        description="全部通过 B 端全链路实测（搜索→详情→目录→正文），优先推荐导入",
        group_tag="FunRead·精选",
        icon_asset="assets/book-verified.svg",
    ),
    BucketSpec(
        key="book_locked",
        source_type="book",
        subpath="book/locked",
        title="人工精修锁定书源",
        description="经 B 端合并中心人工审核并锁定防覆盖的稳定精品书源",
        group_tag="FunRead·精修",
        icon_asset="assets/book-locked.svg",
    ),
    BucketSpec(
        key="book_explore",
        source_type="book",
        subpath="book/explore",
        title="可发现 / 分类浏览书源",
        description="内置榜单与分类发现规则，适合在「发现」页直接淘书",
        group_tag="FunRead·发现",
        icon_asset="assets/book-explore.svg",
    ),
    BucketSpec(
        key="book_all",
        source_type="book",
        subpath="book/all",
        title="全量启用书源",
        description="B 端源池全部已启用书源，按综合质量分与实测表现降序排列",
        group_tag="FunRead·书源",
        icon_asset="assets/book-all.svg",
    ),
    BucketSpec(
        key="rss_verified",
        source_type="rss",
        subpath="rss/verified",
        title="精选实测订阅源",
        description="通过 B 端实测校验的资讯 / 轻阅读 RSS 订阅源",
        group_tag="FunRead·精选订阅",
        icon_asset="assets/rss.svg",
    ),
    BucketSpec(
        key="rss_all",
        source_type="rss",
        subpath="rss/all",
        title="全量启用订阅源",
        description="B 端源池全部已启用 RSS 订阅源，按质量与稳定性降序排列",
        group_tag="FunRead·订阅",
        icon_asset="assets/rss.svg",
    ),
)


@dataclass(frozen=True)
class BucketStats:
    key: str
    source_type: str
    subpath: str
    title: str
    description: str
    source_count: int
    part_count: int
    total_bytes: int


@dataclass(frozen=True)
class SnapshotPreview:
    repo: str
    branch: str
    dist_dir: str
    entry_url: str
    portal_url: str
    mirrors: dict[str, str]
    github_configured: bool
    total_book_sources: int
    total_rss_sources: int
    buckets: list[BucketStats]


@dataclass
class SnapshotBundle:
    """离线构建完成的完整静态产物集合。"""

    files: dict[str, bytes] = field(default_factory=dict)
    manifest: dict[str, Any] = field(default_factory=dict)
    preview: SnapshotPreview | None = None

    def write_to(self, target_dir: str | Path) -> Path:
        root = Path(target_dir)
        for rel_path, content in self.files.items():
            full = root / rel_path
            full.parent.mkdir(parents=True, exist_ok=True)
            full.write_bytes(content)
        return root


def _pref_rank_key(pref: ReaderSourcePref) -> tuple[Any, ...]:
    """综合排序键：人工锁定 > 实测通过 > 完整非 JS > 测试通过率 > 人工权重 > ID。"""
    test_count = int(pref.test_count or 0)
    test_ok = int(pref.test_ok_count or 0)
    pass_rate = (test_ok / test_count) if test_count > 0 else -1.0
    last_ok_ts = pref.last_ok_at.timestamp() if pref.last_ok_at else 0.0
    return (
        0 if pref.manual_locked else 1,
        0 if pref.last_test_ok is True else (1 if pref.last_test_ok is None else 2),
        0 if (pref.is_complete and not pref.needs_js) else (1 if pref.is_complete else 2),
        -pass_rate,
        -int(pref.weight or 0),
        int(pref.fail_count or 0),
        -last_ok_ts,
        int(pref.url_id),
    )


def _sanitize_export_rule(
    raw: dict[str, Any],
    *,
    source_type: str,
    group_tag: str,
) -> dict[str, Any]:
    """清洗并标准化导出的单条 Legado 规则，避免无意义时间戳造成 SHA256 抖动。"""
    from ...reader.merge import strip_storage_bloat

    cleaned = strip_storage_bloat(copy.deepcopy(raw))
    # 移除高频变化但无执行意义的字段，保证未改动分片的 SHA256 稳定幂等
    cleaned.pop("lastUpdateTime", None)
    group_key = "bookSourceGroup" if source_type == "book" else "sourceGroup"
    existing_group = str(cleaned.get(group_key) or "").strip()
    if not existing_group:
        cleaned[group_key] = group_tag
    elif group_tag not in existing_group:
        cleaned[group_key] = f"{group_tag},{existing_group}"
    return cleaned


def _split_into_parts(
    rules: list[dict[str, Any]],
    *,
    max_items: int = DEFAULT_PART_MAX_ITEMS,
    max_bytes: int = DEFAULT_PART_MAX_BYTES,
) -> list[tuple[list[dict[str, Any]], bytes]]:
    """按条数上限 + 体积上限双重约束切分 JSON 数组，确保单片对手机与 GitHub 都友好。"""
    if not rules:
        return []
    parts: list[tuple[list[dict[str, Any]], bytes]] = []
    batch: list[dict[str, Any]] = []
    # 估算当前字节数（包含数组括号和逗号）
    approx_bytes = 2

    def _flush() -> None:
        nonlocal batch, approx_bytes
        if not batch:
            return
        payload = json.dumps(batch, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        parts.append((batch, payload))
        batch = []
        approx_bytes = 2

    for rule in rules:
        item_bytes = len(
            json.dumps(rule, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        )
        needed = item_bytes + (1 if batch else 0)
        if batch and (len(batch) >= max_items or approx_bytes + needed >= max_bytes):
            _flush()
            needed = item_bytes
        batch.append(rule)
        approx_bytes += needed

    _flush()
    return parts


def _load_enabled_prefs(database_url: Optional[str] = None) -> list[ReaderSourcePref]:
    from ...reader.storage import ReaderSourcePref, get_session_factory

    with get_session_factory(database_url)() as session:
        rows = (
            session.execute(
                select(ReaderSourcePref).where(
                    ReaderSourcePref.enabled.is_(True),
                    ReaderSourcePref.source_json.is_not(None),
                )
            )
            .scalars()
            .all()
        )
    return [row for row in rows if isinstance(row.source_json, dict)]


def _select_bucket_prefs(
    prefs: list[ReaderSourcePref],
    spec: BucketSpec,
    *,
    exclude_failed: bool = True,
) -> list[ReaderSourcePref]:
    matched: list[ReaderSourcePref] = []
    for pref in prefs:
        if pref.source_type != spec.source_type:
            continue
        if exclude_failed and pref.last_test_ok is False and not pref.manual_locked:
            continue
        if spec.key.endswith("_verified") and pref.last_test_ok is not True:
            continue
        if spec.key == "book_locked" and not pref.manual_locked:
            continue
        if spec.key == "book_explore" and not pref.has_explore:
            continue
        matched.append(pref)
    matched.sort(key=_pref_rank_key)
    return matched


def _estimate_parts_from_sizes(
    item_sizes: list[int],
    *,
    max_items: int = DEFAULT_PART_MAX_ITEMS,
    max_bytes: int = DEFAULT_PART_MAX_BYTES,
) -> tuple[int, int]:
    """仅根据单条字节数估算分片数量与总字节数（用于零 JSON 传输的快速预览）。"""
    if not item_sizes:
        return 0, 0
    part_count = 0
    total_bytes = 0
    batch_len = 0
    approx_bytes = 2

    def _flush() -> None:
        nonlocal part_count, total_bytes, batch_len, approx_bytes
        if batch_len <= 0:
            return
        part_count += 1
        total_bytes += approx_bytes
        batch_len = 0
        approx_bytes = 2

    for size in item_sizes:
        sz = max(2, int(size))
        needed = sz + (1 if batch_len else 0)
        if batch_len and (batch_len >= max_items or approx_bytes + needed >= max_bytes):
            _flush()
            needed = sz
        batch_len += 1
        approx_bytes += needed

    _flush()
    return part_count, total_bytes


def _load_enabled_pref_sizes(
    database_url: Optional[str] = None,
) -> list[tuple[Any, int]]:
    """仅查轻量元数据列与 DB 端 JSON 字节长度，预览阶段零 `source_json` / `last_error` 跨网传输。"""
    from sqlalchemy.orm import load_only

    from ...reader.storage import ReaderSourcePref, get_session_factory

    session_factory = get_session_factory(database_url)
    with session_factory() as session:
        dialect = session.get_bind().dialect.name
        if dialect == "postgresql":
            size_expr = func.octet_length(cast(ReaderSourcePref.source_json, Text))
        else:
            size_expr = func.length(cast(ReaderSourcePref.source_json, Text))
        rows = session.execute(
            select(ReaderSourcePref, size_expr)
            .options(
                load_only(
                    ReaderSourcePref.source_type,
                    ReaderSourcePref.url_id,
                    ReaderSourcePref.manual_locked,
                    ReaderSourcePref.last_test_ok,
                    ReaderSourcePref.is_complete,
                    ReaderSourcePref.needs_js,
                    ReaderSourcePref.has_explore,
                    ReaderSourcePref.test_count,
                    ReaderSourcePref.test_ok_count,
                    ReaderSourcePref.weight,
                    ReaderSourcePref.fail_count,
                    ReaderSourcePref.last_ok_at,
                )
            )
            .where(
                ReaderSourcePref.enabled.is_(True),
                ReaderSourcePref.source_json.is_not(None),
            )
        ).all()
    return [(pref, int(sz or 0)) for pref, sz in rows]


def preview_publish_snapshot(
    *,
    database_url: Optional[str] = None,
    publish_config: Optional[PublishConfig] = None,
    max_items_per_part: int = DEFAULT_PART_MAX_ITEMS,
    max_bytes_per_part: int = DEFAULT_PART_MAX_BYTES,
    exclude_failed: bool = True,
) -> SnapshotPreview:
    """预览当前 B 端源池各分桶待发布统计（不拉取大 JSON、不触发网络请求）。"""
    cfg = publish_config or resolve_publish_config()
    pref_sizes = _load_enabled_pref_sizes(database_url=database_url)
    size_by_key = {(p.source_type, int(p.url_id)): sz for p, sz in pref_sizes}
    prefs = [p for p, _ in pref_sizes]
    total_book = sum(1 for p in prefs if p.source_type == "book")
    total_rss = sum(1 for p in prefs if p.source_type == "rss")
    buckets: list[BucketStats] = []

    for spec in BUCKET_SPECS:
        selected = _select_bucket_prefs(prefs, spec, exclude_failed=exclude_failed)
        sizes = [size_by_key[(p.source_type, int(p.url_id))] for p in selected]
        part_count, total_bytes = _estimate_parts_from_sizes(
            sizes, max_items=max_items_per_part, max_bytes=max_bytes_per_part
        )
        buckets.append(
            BucketStats(
                key=spec.key,
                source_type=spec.source_type,
                subpath=spec.subpath,
                title=spec.title,
                description=spec.description,
                source_count=len(selected),
                part_count=part_count,
                total_bytes=total_bytes,
            )
        )

    return SnapshotPreview(
        repo=cfg.repo,
        branch=cfg.branch,
        dist_dir=cfg.normalized_dist_dir,
        entry_url=cfg.entry_url,
        portal_url=cfg.portal_url,
        mirrors=cfg.mirrors,
        github_configured=is_github_publish_configured(cfg),
        total_book_sources=total_book,
        total_rss_sources=total_rss,
        buckets=buckets,
    )


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_publish_snapshot(
    *,
    database_url: Optional[str] = None,
    publish_config: Optional[PublishConfig] = None,
    max_items_per_part: int = DEFAULT_PART_MAX_ITEMS,
    max_bytes_per_part: int = DEFAULT_PART_MAX_BYTES,
    exclude_failed: bool = True,
    now: Optional[datetime] = None,
) -> SnapshotBundle:
    """从 B 端 `reader_source_prefs` 离线构建完整静态发布包 `SnapshotBundle`。"""
    from .assets import SVG_ASSETS, render_bucket_html, render_portal_html

    cfg = publish_config or resolve_publish_config()
    ts = now or datetime.now(timezone.utc)
    release_id = ts.strftime("%Y.%m.%d-%H%M")
    generated_at = ts.strftime("%Y-%m-%d %H:%M UTC")
    base_url = cfg.pages_base_url

    prefs = _load_enabled_prefs(database_url=database_url)
    total_book = sum(1 for p in prefs if p.source_type == "book")
    total_rss = sum(1 for p in prefs if p.source_type == "rss")

    files: dict[str, bytes] = {}
    for asset_path, svg_content in SVG_ASSETS.items():
        files[asset_path] = svg_content.encode("utf-8")

    bucket_stats: list[BucketStats] = []
    manifest_buckets: list[dict[str, Any]] = []
    catalog_items_by_key: dict[str, list[dict[str, Any]]] = {}

    # 跨重叠分桶缓存已剥离冗余字段的基础规则（book_verified/locked/explore 是 book_all 的子集），
    # 避免对同一条规则反复执行 3~4 次 deepcopy + strip_storage_bloat。
    from ...reader.merge import strip_storage_bloat

    base_clean_cache: dict[tuple[str, int], dict[str, Any]] = {}

    def _rule_for_bucket(
        pref: ReaderSourcePref, spec: BucketSpec, *, custom_order: int
    ) -> dict[str, Any]:
        cache_key = (spec.source_type, int(pref.url_id))
        base_clean = base_clean_cache.get(cache_key)
        if base_clean is None:
            cleaned = strip_storage_bloat(copy.deepcopy(pref.source_json))
            cleaned.pop("lastUpdateTime", None)
            base_clean_cache[cache_key] = cleaned
            base_clean = cleaned
        # 仅浅拷贝顶层字典来写分桶专属 group_tag 与质量排序号，避免深拷贝整棵规则树
        rule = dict(base_clean)
        # 按发布中心质量排名重写正整数 customOrder（1..N），防止第三方野生源自带极端负数
        # customOrder（如 -10106724）在 Legado / FunRead App 中反超「FunRead 源中心」置顶位
        rule["customOrder"] = int(custom_order)
        group_key = "bookSourceGroup" if spec.source_type == "book" else "sourceGroup"
        existing_group = str(rule.get(group_key) or "").strip()
        if not existing_group:
            rule[group_key] = spec.group_tag
        elif spec.group_tag not in existing_group:
            rule[group_key] = f"{spec.group_tag},{existing_group}"
        return rule

    for spec in BUCKET_SPECS:
        selected = _select_bucket_prefs(prefs, spec, exclude_failed=exclude_failed)
        rules = [
            _rule_for_bucket(p, spec, custom_order=rank)
            for rank, p in enumerate(
                (p for p in selected if isinstance(p.source_json, dict)), start=1
            )
        ]
        parts = _split_into_parts(rules, max_items=max_items_per_part, max_bytes=max_bytes_per_part)

        part_meta_list: list[dict[str, Any]] = []
        rank_offset = 0
        for idx, (batch_rules, payload) in enumerate(parts, start=1):
            part_id = f"part-{idx:03d}"
            rel_path = f"{spec.subpath}/{part_id}.json"
            files[rel_path] = payload
            start_rank = rank_offset + 1
            end_rank = rank_offset + len(batch_rules)
            rank_offset = end_rank
            part_meta_list.append(
                {
                    "id": part_id,
                    "label": f"{spec.title} · 第 {idx} 批",
                    "summary": f"质量排序 #{start_rank}–#{end_rank} · 共 {len(batch_rules)} 条",
                    "rel_path": rel_path,
                    "count": len(batch_rules),
                    "size": len(payload),
                    "sha256": _sha256_hex(payload),
                }
            )

        index_rel_path = f"{spec.subpath}/index.html"
        bucket_html = render_bucket_html(
            title=spec.title,
            description=spec.description,
            source_type=spec.source_type,
            release_id=release_id,
            generated_at=generated_at,
            parts=part_meta_list,
            mirrors=cfg.mirrors,
            default_base=base_url,
            repo=cfg.repo,
        )
        files[index_rel_path] = bucket_html.encode("utf-8")

        total_bytes = sum(int(p["size"]) for p in part_meta_list)
        bucket_stats.append(
            BucketStats(
                key=spec.key,
                source_type=spec.source_type,
                subpath=spec.subpath,
                title=spec.title,
                description=spec.description,
                source_count=len(rules),
                part_count=len(part_meta_list),
                total_bytes=total_bytes,
            )
        )
        manifest_buckets.append(
            {
                "key": spec.key,
                "source_type": spec.source_type,
                "subpath": spec.subpath,
                "title": spec.title,
                "description": spec.description,
                "index_rel_path": index_rel_path,
                "source_count": len(rules),
                "part_count": len(part_meta_list),
                "total_bytes": total_bytes,
                "parts": part_meta_list,
            }
        )

        # 生成该分桶对应的 RSS 频道列表项（含聚合汇总页 + 每个分片直达锚点）
        items: list[dict[str, Any]] = [
            {
                "title": f"{spec.title} · 汇总导入页（共 {len(rules)} 条 · {len(part_meta_list)} 批）",
                "summary": spec.description,
                "updated_at": generated_at,
                "cover": f"{base_url}{spec.icon_asset}",
                "page_url": f"{base_url}{index_rel_path}?sv={ENTRY_SCHEMA_VERSION}",
            }
        ]
        for p in part_meta_list:
            items.append(
                {
                    "title": f"{p['label']}（{p['count']} 条）",
                    "summary": p["summary"],
                    "updated_at": generated_at,
                    "cover": f"{base_url}{spec.icon_asset}",
                    "page_url": f"{base_url}{index_rel_path}?sv={ENTRY_SCHEMA_VERSION}#{p['id']}",
                }
            )
        catalog_items_by_key[spec.key] = items

    # 写入各分桶独立频道 JSON（纯静态，无 JS 过滤负担）
    catalog_routes = (
        ("book_verified", "精选书源", "catalogs/book-verified.json"),
        ("book_locked", "精修锁定", "catalogs/book-locked.json"),
        ("book_explore", "发现书源", "catalogs/book-explore.json"),
        ("book_all", "全量书源", "catalogs/book-all.json"),
        ("rss_verified", "精选订阅", "catalogs/rss-verified.json"),
        ("rss_all", "全量订阅", "catalogs/rss-all.json"),
    )
    for key, _tab_label, rel_path in catalog_routes:
        catalog_payload = {
            "schema_version": ENTRY_SCHEMA_VERSION,
            "release_id": release_id,
            "updated_at": generated_at,
            "items": catalog_items_by_key.get(key, []),
        }
        files[rel_path] = json.dumps(catalog_payload, ensure_ascii=False, indent=2).encode("utf-8")

    # 更新与自更新频道（catalogs/meta.json）
    meta_catalog = {
        "schema_version": ENTRY_SCHEMA_VERSION,
        "release_id": release_id,
        "updated_at": generated_at,
        "items": [
            {
                "title": f"🔄 更新 FunRead 订阅源自身（当前 {release_id} · 协议 v{ENTRY_SCHEMA_VERSION}）",
                "summary": "点击打开门户页，按当前客户端一键原地覆盖更新本订阅源（sourceUrl 永久不变）",
                "updated_at": generated_at,
                "cover": f"{base_url}assets/update.svg",
                "page_url": f"{base_url}index.html?sv={ENTRY_SCHEMA_VERSION}",
            },
            {
                "title": f"📊 本期发布总览（书源 {total_book} 条 · 订阅源 {total_rss} 条）",
                "summary": "所有源均经 B 端源池去重与质量排序导出，页面内可自由切换 GitHub Pages / jsDelivr / GitHub Raw 线路",
                "updated_at": generated_at,
                "cover": f"{base_url}assets/logo.svg",
                "page_url": f"{base_url}index.html?sv={ENTRY_SCHEMA_VERSION}",
            },
        ],
    }
    files["catalogs/meta.json"] = json.dumps(meta_catalog, ensure_ascii=False, indent=2).encode(
        "utf-8"
    )

    # 永久主入口 entry.json（sourceUrl 永久锁定，支持原地覆盖自更新）
    # 注意：绝不能配置 `ruleDescription`！Legado / FunRead App 只要发现 article.description 非空，
    # 就会把 description 当正文直接渲染而跳过打开 `ruleLink`（index.html），导致看不到导入按钮。
    sort_lines = [
        f"{tab_label}::{base_url}{rel_path}" for _key, tab_label, rel_path in catalog_routes
    ]
    sort_lines.append(f"更新与线路::{base_url}catalogs/meta.json")
    entry_payload = [
        {
            "sourceName": "FunRead 源中心",
            "sourceUrl": cfg.entry_url,
            "sourceIcon": f"{base_url}assets/logo.svg",
            "sourceGroup": "FunRead",
            "customOrder": -999999999,
            "enabled": True,
            "enableJs": True,
            "singleUrl": False,
            "loadWithBaseUrl": True,
            "lastUpdateTime": int(ts.timestamp() * 1000),
            "sortUrl": "\n".join(sort_lines),
            "ruleArticles": "$.items[*]",
            "ruleTitle": "$.title",
            "rulePubDate": "$.updated_at",
            "ruleImage": "$.cover",
            "ruleLink": "$.page_url",
        }
    ]
    files["entry.json"] = json.dumps(entry_payload, ensure_ascii=False, indent=2).encode("utf-8")

    # 总览门户页 dist/index.html
    portal_html = render_portal_html(
        release_id=release_id,
        generated_at=generated_at,
        entry_schema_version=ENTRY_SCHEMA_VERSION,
        buckets=manifest_buckets,
        mirrors=cfg.mirrors,
        default_base=base_url,
        repo=cfg.repo,
    )
    files["index.html"] = portal_html.encode("utf-8")

    # 汇总 manifest.json（记录除自身外所有文件的 sha256 与体积，用于增量幂等上传）
    file_index = {
        rel_path: {"sha256": _sha256_hex(content), "size": len(content)}
        for rel_path, content in sorted(files.items())
    }
    manifest = {
        "release_id": release_id,
        "generated_at": generated_at,
        "entry_schema_version": ENTRY_SCHEMA_VERSION,
        "repo": cfg.repo,
        "branch": cfg.branch,
        "dist_dir": cfg.normalized_dist_dir,
        "entry_url": cfg.entry_url,
        "portal_url": cfg.portal_url,
        "mirrors": cfg.mirrors,
        "total_book_sources": total_book,
        "total_rss_sources": total_rss,
        "buckets": manifest_buckets,
        "files": file_index,
    }
    files["manifest.json"] = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")

    preview = SnapshotPreview(
        repo=cfg.repo,
        branch=cfg.branch,
        dist_dir=cfg.normalized_dist_dir,
        entry_url=cfg.entry_url,
        portal_url=cfg.portal_url,
        mirrors=cfg.mirrors,
        github_configured=is_github_publish_configured(cfg),
        total_book_sources=total_book,
        total_rss_sources=total_rss,
        buckets=bucket_stats,
    )
    return SnapshotBundle(files=files, manifest=manifest, preview=preview)
