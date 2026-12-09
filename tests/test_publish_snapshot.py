"""Tests for B-side static subscription snapshot builder and incremental GitHubPublisher."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from funread.legado.manage.publish import (
    ENTRY_SCHEMA_VERSION,
    GitHubPublisher,
    PublishConfig,
    build_publish_snapshot,
    preview_publish_snapshot,
)
from funread.legado.reader import (
    SourceRegistry,
    record_source_test,
    set_source_manual_lock,
    storage,
)


def _book_rule(idx: int, *, with_explore: bool = False) -> dict:
    base = {
        "bookSourceName": f"示例书源-{idx}",
        "bookSourceUrl": f"https://book-{idx}.example.com",
        "searchUrl": "/search?q={{key}}",
        "lastUpdateTime": 1700000000 + idx,
        "ruleSearch": {
            "bookList": "class.item",
            "name": "tag.h3@text",
            "bookUrl": "tag.a@href",
        },
        "ruleBookInfo": {"tocUrl": "id.toc@href"},
        "ruleToc": {"chapterList": "class.chap", "chapterName": "text", "chapterUrl": "href"},
        "ruleContent": {"content": "id.content@text"},
    }
    if with_explore:
        base["exploreUrl"] = "玄幻::/xuanhuan"
        base["ruleExplore"] = {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"}
    return base


def _rss_rule(idx: int, *, custom_order: int | None = None) -> dict:
    rule = {
        "sourceName": f"示例订阅-{idx}",
        "sourceUrl": f"https://rss-{idx}.example.com/feed",
        "ruleArticles": "class.post",
        "ruleTitle": "tag.a@text",
        "ruleLink": "tag.a@href",
    }
    if custom_order is not None:
        rule["customOrder"] = custom_order
    return rule


def _seed_pool(tmp_path: Path) -> str:
    db_url = f"sqlite:///{tmp_path / 'publish.db'}"
    book_reg = SourceRegistry(
        cache_root=str(tmp_path / "hubs"), source_type="book", database_url=db_url
    )
    rss_reg = SourceRegistry(
        cache_root=str(tmp_path / "hubs"), source_type="rss", database_url=db_url
    )
    book_reg.ingest(
        [
            [
                _book_rule(1, with_explore=True),
                _book_rule(2, with_explore=False),
                _book_rule(3, with_explore=True),
            ]
        ],
        origin_label="seed",
    )
    rss_reg.ingest(
        [[_rss_rule(1, custom_order=-10106724), _rss_rule(2, custom_order=-99999999)]],
        origin_label="seed",
    )

    book_prefs = storage.list_source_prefs("book", database_url=db_url)
    rss_prefs = storage.list_source_prefs("rss", database_url=db_url)
    # 1 号书源实测通过 + 人工锁定；2 号书源实测通过；3 号未测试
    record_source_test("book", book_prefs[0].url_id, ok=True, database_url=db_url)
    set_source_manual_lock("book", book_prefs[0].url_id, True, database_url=db_url)
    record_source_test("book", book_prefs[1].url_id, ok=True, database_url=db_url)
    record_source_test("rss", rss_prefs[0].url_id, ok=True, database_url=db_url)
    return db_url


def test_build_and_preview_publish_snapshot(tmp_path: Path):
    db_url = _seed_pool(tmp_path)
    cfg = PublishConfig(repo="farfarfun-read/funread-cache", branch="master", dist_dir="dist")

    preview = preview_publish_snapshot(database_url=db_url, publish_config=cfg)
    assert preview.total_book_sources == 3
    assert preview.total_rss_sources == 2
    assert preview.entry_url == "https://farfarfun-read.github.io/funread-cache/dist/entry.json"
    counts = {b.key: b.source_count for b in preview.buckets}
    assert counts["book_verified"] == 2
    assert counts["book_locked"] == 1
    assert counts["book_explore"] == 2
    assert counts["book_all"] == 3
    assert counts["rss_verified"] == 1
    assert counts["rss_all"] == 2

    # 故意设置 max_items_per_part=2，验证全量书源（3条）切分为 2 片
    bundle = build_publish_snapshot(
        database_url=db_url,
        publish_config=cfg,
        max_items_per_part=2,
        now=datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc),
    )
    assert "entry.json" in bundle.files
    assert "manifest.json" in bundle.files
    assert "index.html" in bundle.files
    assert "book/all/part-001.json" in bundle.files
    assert "book/all/part-002.json" in bundle.files
    assert "book/verified/index.html" in bundle.files
    assert "catalogs/book-verified.json" in bundle.files
    assert "catalogs/meta.json" in bundle.files
    assert "assets/logo.svg" in bundle.files

    # 验证 entry.json 固定主入口（sourceUrl 永久锁定，无 gitee 死链，绝不配置 ruleDescription 以免阻断打开网页）
    entry = json.loads(bundle.files["entry.json"].decode("utf-8"))
    assert len(entry) == 1
    assert entry[0]["sourceUrl"] == cfg.entry_url
    assert entry[0]["ruleArticles"] == "$.items[*]"
    assert "ruleDescription" not in entry[0]
    assert entry[0]["enableJs"] is True
    assert entry[0]["loadWithBaseUrl"] is True
    assert "gitee.com" not in entry[0]["sortUrl"]
    assert "catalogs/book-verified.json" in entry[0]["sortUrl"]
    assert "catalogs/meta.json" in entry[0]["sortUrl"]

    # 验证导出规则已清洗 lastUpdateTime、按质量排名重写正整数 customOrder 并打上 FunRead 分组
    verified_part1 = json.loads(bundle.files["book/verified/part-001.json"].decode("utf-8"))
    assert len(verified_part1) == 2
    assert verified_part1[0]["bookSourceName"] == "示例书源-1"
    assert verified_part1[0]["customOrder"] == 1
    assert verified_part1[1]["customOrder"] == 2
    assert "lastUpdateTime" not in verified_part1[0]
    assert "FunRead·精选" in verified_part1[0]["bookSourceGroup"]

    # 验证订阅源极端负数 customOrder 已被归一化为正整数排名，绝不会反超 entry.json (-999999999)
    assert entry[0]["customOrder"] == -999999999
    rss_all_part1 = json.loads(bundle.files["rss/all/part-001.json"].decode("utf-8"))
    assert [item["customOrder"] for item in rss_all_part1] == [1, 2]
    assert all(item["customOrder"] > entry[0]["customOrder"] for item in rss_all_part1)

    # 验证 HTML 页同时包含静态直出 FunRead 与 Legado 双端导入链接（零 href="#" 占位）及自更新横幅
    portal_html = bundle.files["index.html"].decode("utf-8")
    bucket_html = bundle.files["book/verified/index.html"].decode("utf-8")
    assert 'href="funread://import/rssSource?src=' in portal_html
    assert 'href="legado://import/rssSource?src=' in portal_html
    assert 'href="funread://import/bookSource?src=' in bucket_html
    assert 'href="legado://import/bookSource?src=' in bucket_html
    assert 'href="#"' not in portal_html
    assert 'href="#"' not in bucket_html
    assert "update-banner" in portal_html
    assert "gitee" not in portal_html.lower()
    assert f"?sv={ENTRY_SCHEMA_VERSION}" in portal_html

    # 可正常落盘检查
    out_dir = bundle.write_to(tmp_path / "dist")
    assert (out_dir / "entry.json").is_file()
    assert (out_dir / "manifest.json").is_file()


def test_publish_android_compatible_content_rules(tmp_path: Path):
    db_url = f"sqlite:///{tmp_path / 'legacy.db'}"
    script = "<js>\nresult = result.trim();\n</js>"
    legacy_options = {"nextContentUrl": "a.next@href", "replaceRegex": "广告", "imageStyle": "FULL"}
    content = {"content": "#chapter@text", "nextContentUrl": "#next@href"}
    legacy = {**_book_rule(1), "ruleContent": script, **legacy_options}
    serialized = {**_book_rule(2), "ruleContent": json.dumps(content), "nextContentUrl": "old"}
    modern = {**_book_rule(3), "ruleContent": content}
    lenient = {**_book_rule(4), "ruleContent": "{content: 'article@text'}"}
    template = {**_book_rule(5), "ruleContent": "{{result}}"}
    rss = {**_rss_rule(1), "ruleContent": "article@html"}
    storage.upsert_source_prefs(
        [
            {"source_type": kind, "url_id": idx, "source_json": raw}
            for kind, idx, raw in [
                ("book", 1, legacy),
                ("book", 2, serialized),
                ("book", 3, modern),
                ("book", 4, lenient),
                ("book", 5, template),
                ("rss", 1, rss),
            ]
        ],
        database_url=db_url,
    )

    bundle = build_publish_snapshot(database_url=db_url, publish_config=PublishConfig())
    books = json.loads(bundle.files["book/all/part-001.json"])
    assert [book["ruleContent"] for book in books] == [
        {"content": script, **legacy_options},
        content,
        content,
        lenient["ruleContent"],
        {"content": template["ruleContent"]},
    ]
    assert json.loads(bundle.files["rss/all/part-001.json"])[0]["ruleContent"] == "article@html"
    assert storage.get_source_json("book", 1, db_url) == legacy


class _FakeDrive:
    def __init__(self, legacy_tree: dict[str, tuple[list[dict], list[dict]]] | None = None):
        self.uploads: list[tuple[str, bytes]] = []
        self.deleted: list[str] = []
        self._legacy_tree = legacy_tree or {}

    def upload_file(self, *, filepath, fid, filename, content, commit_message=None):
        remote_path = f"{fid}/{filename}" if fid else filename
        self.uploads.append((remote_path, content))
        return True

    def delete(self, fid: str) -> bool:
        self.deleted.append(fid)
        return True

    def get_file_list(self, fid: str):
        return self._legacy_tree.get(fid, ([], []))[0]

    def get_dir_list(self, fid: str):
        return self._legacy_tree.get(fid, ([], []))[1]


def test_github_publisher_incremental_diff_stale_and_legacy_cleanup(tmp_path: Path, monkeypatch):
    db_url = _seed_pool(tmp_path)
    cfg = PublishConfig(repo="farfarfun-read/funread-cache", branch="master", dist_dir="dist")
    bundle = build_publish_snapshot(
        database_url=db_url,
        publish_config=cfg,
        now=datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc),
    )

    # 模拟远端已有大部分未变文件 + 一个过期旧分片 book/all/part-099.json
    remote_files = dict(bundle.manifest["files"])
    remote_files["book/all/part-099.json"] = {"sha256": "deadbeef", "size": 10}
    # 模拟仅 book/all/part-001.json 的 sha256 发生变化
    remote_files["book/all/part-001.json"] = {"sha256": "old-sha", "size": 10}

    fake_drive = _FakeDrive(
        legacy_tree={
            "funread": (
                [],
                [{"fid": "funread/legado"}],
            ),
            "funread/legado": (
                [{"fid": "funread/legado/funread.json"}],
                [],
            ),
        }
    )
    pub = GitHubPublisher(publish_config=cfg, drive=fake_drive)
    monkeypatch.setattr(pub, "fetch_remote_manifest", lambda: {"files": remote_files})

    progress_events: list[tuple[int, int, str]] = []
    report = pub.publish(
        bundle,
        force=False,
        cleanup_legacy=True,
        on_progress=lambda d, t, msg: progress_events.append((d, t, msg)),
    )

    # 只上传变化的分片 + 最后的 manifest.json
    uploaded_paths = [p for p, _ in fake_drive.uploads]
    assert uploaded_paths == ["dist/book/all/part-001.json", "dist/manifest.json"]
    assert report.uploaded == 2
    assert report.skipped == len(bundle.files) - 2
    assert report.deleted == 1
    assert report.legacy_deleted == 1
    assert "dist/book/all/part-099.json" in fake_drive.deleted
    assert "funread/legado/funread.json" in fake_drive.deleted
    assert len(progress_events) >= 2


def test_resolve_publish_config_reuses_fundrive_funsecret_token(monkeypatch):
    from funread.base import config
    from funread.legado.manage.publish import (
        is_github_publish_configured,
        resolve_publish_config,
    )
    from funread.legado.manage.publish import (
        snapshot as snapshot_module,
    )

    monkeypatch.delenv("GITHUB_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.setattr(snapshot_module, "_has_fundrive", lambda: True)
    monkeypatch.setattr(
        config,
        "read_secret_value",
        lambda *, cate2, cate3, cate4="", cate1="funread": (
            "ghp_from_fundrive_secret"
            if (cate1, cate2, cate3) == ("fundrive", "github", "access_token")
            else None
        ),
    )
    cfg = resolve_publish_config()
    assert cfg.github_token == "ghp_from_fundrive_secret"
    assert is_github_publish_configured(cfg) is True


def test_github_publisher_atomic_single_commit_via_git_data_api(tmp_path: Path, monkeypatch):
    """验证真实 GithubDrive 路径通过 Git Data API 把所有上传与删除合并为 1 次 Commit。"""
    db_url = _seed_pool(tmp_path)
    cfg = PublishConfig(repo="farfarfun-read/funread-cache", branch="master", dist_dir="dist")
    bundle = build_publish_snapshot(
        database_url=db_url,
        publish_config=cfg,
        now=datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc),
    )

    remote_files = dict(bundle.manifest["files"])
    remote_files["book/all/part-099.json"] = {"sha256": "deadbeef", "size": 10}
    remote_files["book/all/part-001.json"] = {"sha256": "old-sha", "size": 10}

    class _FakeResp:
        def __init__(self, payload: dict, status_code: int = 200):
            self._payload = payload
            self.status_code = status_code
            self.text = json.dumps(payload)

        def json(self):
            return self._payload

    class _FakeSession:
        def __init__(self):
            self.calls: list[tuple[str, str, dict | None]] = []
            self._blob_seq = 0

        def request(self, method, url, headers=None, json=None, timeout=30):
            self.calls.append((method, url, json))
            if url.endswith("/git/ref/heads/master"):
                return _FakeResp({"object": {"sha": "head-commit-sha"}})
            if url.endswith("/git/commits/head-commit-sha"):
                return _FakeResp({"tree": {"sha": "base-tree-sha"}})
            if url.endswith("/git/trees/base-tree-sha?recursive=1"):
                return _FakeResp(
                    {
                        "tree": [
                            {"path": "dist/book/all/part-099.json", "type": "blob"},
                            {"path": "funread/legado/old.json", "type": "blob"},
                            {"path": "README.md", "type": "blob"},
                        ]
                    }
                )
            if url.endswith("/git/blobs"):
                self._blob_seq += 1
                return _FakeResp({"sha": f"blob-{self._blob_seq}"})
            if url.endswith("/git/trees"):
                return _FakeResp({"sha": "new-tree-sha"})
            if url.endswith("/git/commits"):
                return _FakeResp({"sha": "new-commit-sha"})
            if url.endswith("/git/refs/heads/master") and method == "PATCH":
                return _FakeResp({"object": {"sha": "new-commit-sha"}})
            raise AssertionError(f"Unexpected call: {method} {url}")

    class _FakeGithubDrive:
        base_url = "https://api.github.com"
        repo_str = "farfarfun-read/funread-cache"
        branch = "master"
        headers = {"Authorization": "token fake"}
        access_token = "fake"

        def __init__(self):
            self.session = _FakeSession()

    fake_drive = _FakeGithubDrive()
    pub = GitHubPublisher(publish_config=cfg, drive=fake_drive)
    monkeypatch.setattr(pub, "fetch_remote_manifest", lambda: {"files": remote_files})

    report = pub.publish(bundle, force=False, cleanup_legacy=True)

    assert report.uploaded == 2  # book/all/part-001.json + manifest.json
    assert report.deleted == 1  # dist/book/all/part-099.json
    assert report.legacy_deleted == 1  # funread/legado/old.json
    assert report.commit_sha == "new-commit-sha"

    # 确认只产生了 1 次 POST /git/commits 和 1 次 PATCH /git/refs/heads/master
    commit_calls = [
        c for c in fake_drive.session.calls if c[0] == "POST" and c[1].endswith("/git/commits")
    ]
    ref_calls = [
        c
        for c in fake_drive.session.calls
        if c[0] == "PATCH" and c[1].endswith("/git/refs/heads/master")
    ]
    tree_calls = [
        c for c in fake_drive.session.calls if c[0] == "POST" and c[1].endswith("/git/trees")
    ]
    assert len(commit_calls) == 1
    assert len(ref_calls) == 1
    tree_entries = tree_calls[0][2]["tree"]
    deleted_paths = {e["path"] for e in tree_entries if e["sha"] is None}
    uploaded_paths = {e["path"] for e in tree_entries if e["sha"] is not None}
    assert uploaded_paths == {"dist/book/all/part-001.json", "dist/manifest.json"}
    assert deleted_paths == {"dist/book/all/part-099.json", "funread/legado/old.json"}


def test_publish_default_part_limits_and_byte_capped_ranks(tmp_path: Path):
    from funread.legado.manage.publish import DEFAULT_PART_MAX_BYTES, DEFAULT_PART_MAX_ITEMS

    assert DEFAULT_PART_MAX_ITEMS == 1000
    assert DEFAULT_PART_MAX_BYTES == 5_000_000

    db_url = _seed_pool(tmp_path)
    cfg = PublishConfig(repo="farfarfun-read/funread-cache", branch="master", dist_dir="dist")
    # 故意设置极小字节上限（500 B）与较大条数上限（1000），验证按字节切分且 rank 连续
    bundle = build_publish_snapshot(
        database_url=db_url,
        publish_config=cfg,
        max_items_per_part=1000,
        max_bytes_per_part=500,
    )
    book_all = next(b for b in bundle.manifest["buckets"] if b["key"] == "book_all")
    assert book_all["part_count"] >= 2
    seen = 0
    for part in book_all["parts"]:
        assert part["size"] < 500 or part["count"] == 1
        start = seen + 1
        end = seen + part["count"]
        assert f"#{start}–#{end}" in part["summary"]
        seen = end
    assert seen == book_all["source_count"]


def test_publish_excludes_failed_sources_by_default_but_preserves_locked(tmp_path: Path):
    db_url = _seed_pool(tmp_path)
    book_prefs = storage.list_source_prefs("book", database_url=db_url)
    rss_prefs = storage.list_source_prefs("rss", database_url=db_url)
    # 将 3 号未测书源和 2 号订阅源标记为实测失败；1 号已锁定书源也标记为失败（因人工锁定应保留）
    record_source_test("book", book_prefs[2].url_id, ok=False, error="timeout", database_url=db_url)
    record_source_test("rss", rss_prefs[1].url_id, ok=False, error="404", database_url=db_url)
    record_source_test("book", book_prefs[0].url_id, ok=False, error="flake", database_url=db_url)

    cfg = PublishConfig(repo="farfarfun-read/funread-cache", branch="master", dist_dir="dist")
    # 默认 exclude_failed=True：剔除未锁定的失败源（book[2]、rss[1]），保留人工锁定源 book[0]
    p_clean = preview_publish_snapshot(database_url=db_url, publish_config=cfg)
    counts_clean = {b.key: b.source_count for b in p_clean.buckets}
    assert counts_clean["book_all"] == 2
    assert counts_clean["rss_all"] == 1

    # 显式关闭 exclude_failed=False：全量保留
    p_all = preview_publish_snapshot(database_url=db_url, publish_config=cfg, exclude_failed=False)
    counts_all = {b.key: b.source_count for b in p_all.buckets}
    assert counts_all["book_all"] == 3
    assert counts_all["rss_all"] == 2
