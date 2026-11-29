"""Tests for B-side L0/L1/L2 candidate storage, ingest protection, racing, and safe merge."""

from __future__ import annotations

import pytest

from funread.legado.reader import (
    CandidateProbeResult,
    SourceRegistry,
    compute_candidate_diff,
    compute_semantic_md5,
    list_source_candidates,
    promote_source_rules,
    query_merge_queue,
    race_candidate_rules,
    record_source_test,
    safe_merge_rules,
    set_source_manual_lock,
    storage,
    summarize_merge_queue,
)

BASE_BOOK = {
    "bookSourceName": "站点A",
    "bookSourceUrl": "https://merge.example.com",
    "searchUrl": "/search?q={{key}}",
    "ruleSearch": {
        "bookList": "class.item",
        "name": "tag.h3@text",
        "bookUrl": "tag.a@href",
    },
    "ruleBookInfo": {"tocUrl": "id.toc@href"},
    "ruleToc": {"chapterList": "class.chap", "chapterName": "text", "chapterUrl": "href"},
    "ruleContent": {"content": "id.content@text"},
}


@pytest.fixture
def db_url(tmp_path):
    return f"sqlite:///{tmp_path / 'merge.db'}"


@pytest.fixture
def registry(tmp_path, db_url):
    return SourceRegistry(
        cache_root=str(tmp_path / "hubs"), source_type="book", database_url=db_url
    )


def test_l0_semantic_md5_ignores_metadata_noise():
    v1 = {
        **BASE_BOOK,
        "bookSourceUrl": "https://MERGE.example.com/#tag1",
        "bookSourceComment": "作者注释 A",
        "lastUpdateTime": 1700000001,
        "customOrder": 10,
        "weight": 5,
    }
    v2 = {
        **BASE_BOOK,
        "bookSourceUrl": "https://merge.example.com/",
        "bookSourceComment": "完全不同的注释 B",
        "lastUpdateTime": 1799999999,
        "customOrder": 999,
        "weight": 0,
    }
    assert compute_semantic_md5(v1, "book") == compute_semantic_md5(v2, "book")

    v3 = {**BASE_BOOK, "searchUrl": "/s?k={{key}}"}
    assert compute_semantic_md5(v1, "book") != compute_semantic_md5(v3, "book")


def test_ingest_preserves_distinct_candidates_and_deduplicates_noise(registry, db_url):
    noisy_copy = {**BASE_BOOK, "bookSourceComment": "改了注释", "lastUpdateTime": 99999}
    variant_b = {
        **BASE_BOOK,
        "bookSourceName": "站点A（带发现）",
        "searchUrl": "/v2/search?q={{key}}",
        "exploreUrl": "玄幻::/xuanhuan",
        "ruleExplore": {"bookList": "class.exp", "name": "tag.a@text", "bookUrl": "tag.a@href"},
    }

    assert registry.ingest([[BASE_BOOK, noisy_copy, variant_b]], origin_label="collect:1") == 1
    prefs = storage.list_source_prefs("book", database_url=db_url)
    assert len(prefs) == 1
    url_id = prefs[0].url_id

    cands = list_source_candidates("book", url_id, database_url=db_url)
    # noisy_copy 与 BASE_BOOK 语义一致被 L0 折叠，仅留 2 条实质差异候选
    assert len(cands) == 2
    assert sum(1 for c in cands if c.status == "promoted") == 1
    assert sum(1 for c in cands if c.status == "pending") == 1

    summary = summarize_merge_queue("book", database_url=db_url)
    assert summary["conflict_sites"] == 1
    assert summary["pending_candidates"] == 1

    items, total = query_merge_queue("book", only_conflicts=True, database_url=db_url)
    assert total == 1
    assert items[0]["url_id"] == url_id
    assert items[0]["candidate_count"] == 2


def test_ingest_protects_proven_or_locked_active_rule(registry, db_url):
    assert registry.ingest([[BASE_BOOK]], origin_label="collect:1") == 1
    pref = storage.list_source_prefs("book", database_url=db_url)[0]
    url_id = pref.url_id

    # 标记当前规则已实测通过
    record_source_test("book", url_id, ok=True, database_url=db_url)

    # 后采集一个静态字段更多（带 explore）但未验证的版本 —— 不得覆盖已实测通过的生效版本！
    newer_unproven = {
        **BASE_BOOK,
        "bookSourceName": "未验证新版本",
        "searchUrl": "/broken-search?q={{key}}",
        "exploreUrl": "分类::/cat",
        "ruleExplore": {"bookList": "class.cat"},
    }
    assert registry.ingest([[newer_unproven]], origin_label="collect:2") == 1

    saved = storage.get_source_json("book", url_id, database_url=db_url)
    assert saved["searchUrl"] == "/search?q={{key}}"

    cands = list_source_candidates("book", url_id, database_url=db_url)
    assert len(cands) == 2
    assert any(
        c.source_json["searchUrl"] == "/broken-search?q={{key}}" and c.status == "pending"
        for c in cands
    )

    # 再验证 manual_locked 即使没有实测成功也同样受保护
    set_source_manual_lock("book", url_id, True, database_url=db_url)
    summary = summarize_merge_queue("book", database_url=db_url)
    assert summary["locked_sites"] == 1


def test_l2_safe_merge_only_fills_missing_non_destructive_fields():
    base = {
        **BASE_BOOK,
        "ruleSearch": {
            "bookList": "class.good-list",
            "name": "tag.h3@text",
            "bookUrl": "tag.a@href",
        },
        "ruleContent": {"content": "id.real-content@text"},
    }
    donor = {
        **BASE_BOOK,
        "searchUrl": "/different-search?q={{key}}",
        "ruleSearch": {
            "bookList": "class.other-list",
            "name": "tag.h1@text",
            "bookUrl": "tag.a@href",
            "coverUrl": "img@src",
            "author": "span.author@text",
        },
        "ruleBookInfo": {
            "tocUrl": "id.other-toc@href",
            "intro": "div.intro@text",
        },
        "ruleContent": {"content": "id.broken-content@text"},
        "exploreUrl": "排行榜::/rank",
        "ruleExplore": {"bookList": "class.rank-item", "name": "a@text", "bookUrl": "a@href"},
    }

    merged, filled = safe_merge_rules(base, [donor], source_type="book")
    # 核心抓取字段保持 Base 纹丝不动
    assert merged["searchUrl"] == base["searchUrl"]
    assert merged["ruleSearch"]["bookList"] == "class.good-list"
    assert merged["ruleBookInfo"]["tocUrl"] == "id.toc@href"
    assert merged["ruleContent"]["content"] == "id.real-content@text"
    # 缺失的非破坏性字段与发现页被安全补全
    assert merged["exploreUrl"] == "排行榜::/rank"
    assert merged["ruleExplore"]["bookList"] == "class.rank-item"
    assert merged["ruleSearch"]["coverUrl"] == "img@src"
    assert merged["ruleSearch"]["author"] == "span.author@text"
    assert merged["ruleBookInfo"]["intro"] == "div.intro@text"
    assert set(filled) == {
        "exploreUrl+ruleExplore",
        "ruleSearch.coverUrl",
        "ruleSearch.author",
        "ruleBookInfo.intro",
    }


def test_l1_race_ranks_passing_fastest_candidate_first():
    def fake_probe(raw, source_type, keyword):
        url = raw["searchUrl"]
        if url == "/fast-ok":
            return CandidateProbeResult(ok=True, stage="content", elapsed_ms=120, stages_passed=4)
        if url == "/slow-ok":
            return CandidateProbeResult(ok=True, stage="content", elapsed_ms=980, stages_passed=4)
        return CandidateProbeResult(
            ok=False, stage="toc", elapsed_ms=50, stages_passed=2, error="空目录"
        )

    ranked = race_candidate_rules(
        [
            (1, {**BASE_BOOK, "searchUrl": "/broken"}, 1700),
            (2, {**BASE_BOOK, "searchUrl": "/slow-ok"}, 1500),
            (3, {**BASE_BOOK, "searchUrl": "/fast-ok"}, 1400),
        ],
        source_type="book",
        probe_fn=fake_probe,
    )
    assert [cid for cid, _ in ranked] == [3, 2, 1]
    assert ranked[0][1].ok is True


def test_diff_and_promote_preserves_rollback_snapshot(registry, db_url):
    assert registry.ingest([[BASE_BOOK]], origin_label="collect:1") == 1
    pref = storage.list_source_prefs("book", database_url=db_url)[0]
    url_id = pref.url_id
    old_md5 = compute_semantic_md5(BASE_BOOK, "book")

    new_rules = {**BASE_BOOK, "bookSourceName": "站点A-精修版", "searchUrl": "/v3/s?q={{key}}"}
    new_md5 = compute_semantic_md5(new_rules, "book")
    diffs = compute_candidate_diff([BASE_BOOK, new_rules], "book")
    assert "searchUrl" in diffs
    assert "bookSourceName" in diffs

    updated_pref, promoted = promote_source_rules(
        "book",
        url_id,
        new_rules,
        name="站点A-精修版",
        is_complete=True,
        needs_js=False,
        has_explore=False,
        quality_score=1650,
        semantic_md5=new_md5,
        origin_label="merge:L2",
        lock=True,
        previous_md5=old_md5,
        database_url=db_url,
    )
    assert updated_pref.manual_locked is True
    assert promoted.status == "promoted"

    cands = list_source_candidates("book", url_id, database_url=db_url)
    assert len(cands) == 2
    assert {c.semantic_md5 for c in cands} == {old_md5, new_md5}
