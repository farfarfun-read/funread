"""Tests for B-side L0/L1/L2 candidate storage, ingest protection, racing, and safe merge."""

from __future__ import annotations

import json

import pytest

from funread.base import config
from funread.legado.engine.fetch import StaticFetcher
from funread.legado.reader import (
    CandidateProbeResult,
    SourceRegistry,
    ai_merge_candidates,
    compact_explore_url,
    compute_candidate_diff,
    compute_merge_queue_diffs,
    compute_semantic_md5,
    is_ai_merge_configured,
    list_source_candidates,
    load_merge_site_previews,
    merge_explore_urls,
    probe_source_rules,
    promote_source_rules,
    query_merge_queue,
    race_candidate_rules,
    record_source_test,
    resolve_llm_merge_config,
    safe_merge_rules,
    sanitize_json_value,
    set_source_manual_lock,
    storage,
    strip_storage_bloat,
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


def test_probe_source_rules_book_and_rss_end_to_end():
    book_rule = {
        "bookSourceName": "离线实测书源",
        "bookSourceUrl": "https://probe.example.com",
        "searchUrl": "/search?q={{key}}",
        "ruleSearch": {
            "bookList": "class.item",
            "name": "tag.h3@text",
            "bookUrl": "tag.a@href",
        },
        "ruleBookInfo": {
            "name": "tag.h1@text",
            "tocUrl": "id.toc-link@href",
        },
        "ruleToc": {
            "chapterList": "class.chap",
            "chapterName": "text",
            "chapterUrl": "href",
        },
        "ruleContent": {"content": "id.content@text"},
    }
    fetcher = StaticFetcher(
        {
            "https://probe.example.com/search?q=test": (
                '<div class="item"><h3>斗破苍穹</h3><a href="/book/1">详情</a></div>'
            ),
            "https://probe.example.com/book/1": (
                '<h1>斗破苍穹</h1><a id="toc-link" href="/book/1/toc">目录</a>'
            ),
            "https://probe.example.com/book/1/toc": (
                '<ul><li><a class="chap" href="/book/1/ch1">第一章 陨落的天才</a></li></ul>'
            ),
            "https://probe.example.com/book/1/ch1": (
                '<div id="content">三十年河东，三十年河西，莫欺少年穷！</div>'
            ),
        }
    )

    res = probe_source_rules(book_rule, source_type="book", keyword="test", fetcher=fetcher)
    assert res.ok is True
    assert res.stage == "content"
    assert res.stages_passed == 4
    assert [s.stage for s in res.steps] == ["search", "book_info", "toc", "content"]
    assert "莫欺少年穷" in res.summary

    # 目录为空时停在 toc 阶段，stages_passed == 2
    broken_fetcher = StaticFetcher(
        {
            "https://probe.example.com/search?q=test": (
                '<div class="item"><h3>斗破苍穹</h3><a href="/book/1">详情</a></div>'
            ),
            "https://probe.example.com/book/1": (
                '<h1>斗破苍穹</h1><a id="toc-link" href="/book/1/toc">目录</a>'
            ),
            "https://probe.example.com/book/1/toc": "<ul></ul>",
        }
    )
    res_fail = probe_source_rules(
        book_rule, source_type="book", keyword="test", fetcher=broken_fetcher
    )
    assert res_fail.ok is False
    assert res_fail.stage == "toc"
    assert res_fail.stages_passed == 2
    assert "空" in res_fail.error

    # RSS 源探测
    rss_rule = {
        "sourceName": "离线 RSS",
        "sourceUrl": "https://rss.example.com/feed",
        "ruleArticles": "class.post",
        "ruleTitle": "tag.a@text",
        "ruleLink": "tag.a@href",
    }
    rss_fetcher = StaticFetcher(
        {
            "https://rss.example.com/feed": (
                '<div class="post"><a href="/p/1">第一篇资讯</a></div>'
                '<div class="post"><a href="/p/2">第二篇资讯</a></div>'
            )
        }
    )
    res_rss = probe_source_rules(rss_rule, source_type="rss", fetcher=rss_fetcher)
    assert res_rss.ok is True
    assert res_rss.stage == "rss"
    assert res_rss.stages_passed == 1
    assert "2 篇" in res_rss.summary


def test_ai_merge_candidates_verified_pass_fail_and_domain_guard():
    cand_a = {
        "id": 1,
        "rules": {**BASE_BOOK, "searchUrl": "/good-search?q={{key}}"},
        "probe_ok": False,
        "probe_stage": "content",
        "probe_error": "正文为空",
    }
    cand_b = {
        "id": 2,
        "rules": {**BASE_BOOK, "ruleContent": {"content": "div.real-body@text"}},
        "probe_ok": False,
        "probe_stage": "search",
        "probe_error": "搜索为空",
    }
    combined = {
        **BASE_BOOK,
        "searchUrl": "/good-search?q={{key}}",
        "ruleContent": {"content": "div.real-body@text"},
    }

    # 1. 验证门禁通过 -> ok=True, verified=True
    passed = ai_merge_candidates(
        [cand_a, cand_b],
        source_type="book",
        expected_hostname="merge.example.com",
        verify=True,
        llm_call=lambda _p: json.dumps(
            {"reason": "组合 A 的搜索与 B 的正文规则", "rules": combined}, ensure_ascii=False
        ),
        probe_fn=lambda raw, st, kw: CandidateProbeResult(
            ok=True, stage="content", elapsed_ms=88, summary="正文 500 字", stages_passed=4
        ),
    )
    assert passed.ok is True
    assert passed.verified is True
    assert passed.merged_rules["searchUrl"] == "/good-search?q={{key}}"
    assert passed.merged_rules["ruleContent"]["content"] == "div.real-body@text"
    assert passed.probe_stage == "content"
    assert "组合 A" in passed.reason

    # 2. 验证门禁失败 -> ok=False, verified=False（绝不放行）
    blocked = ai_merge_candidates(
        [cand_a, cand_b],
        source_type="book",
        expected_hostname="merge.example.com",
        verify=True,
        llm_call=lambda _p: (
            f"```json\n{json.dumps({'reason': '尝试修复', 'rules': combined})}\n```"
        ),
        probe_fn=lambda raw, st, kw: CandidateProbeResult(
            ok=False, stage="toc", elapsed_ms=120, error="目录为空", stages_passed=2
        ),
    )
    assert blocked.ok is False
    assert blocked.verified is False
    assert blocked.probe_stage == "toc"
    assert blocked.probe_error == "目录为空"

    # 3. 域名篡改安全拦截
    hijacked = {**combined, "bookSourceUrl": "https://evil.example.org"}
    with pytest.raises(ValueError, match="安全拦截：模型篡改了站点域名"):
        ai_merge_candidates(
            [cand_a, cand_b],
            source_type="book",
            expected_hostname="merge.example.com",
            verify=False,
            llm_call=lambda _p: json.dumps({"reason": "hack", "rules": hijacked}),
        )


def test_resolve_llm_merge_config_and_flag(monkeypatch):
    monkeypatch.delenv("FUNREAD_LLM_API_KEY", raising=False)
    monkeypatch.delenv("FUNREAD_LLM_BASE_URL", raising=False)
    monkeypatch.delenv("FUNREAD_LLM_MODEL", raising=False)
    try:
        config.set_overrides(
            llm_api_key="sk-test",
            llm_base_url="https://api.openai.com/v1/",
            llm_model="gpt-4o-mini",
        )
        key, base, model = resolve_llm_merge_config()
        assert (key, base, model) == ("sk-test", "https://api.openai.com/v1", "gpt-4o-mini")
        assert is_ai_merge_configured() is True
    finally:
        config.clear_overrides()


def test_sanitize_json_value_and_storage_strip_nul_and_surrogates(db_url):
    dirty = {
        **BASE_BOOK,
        "bookSourceName": "🍅读书阁子\x00",
        "bookSourceComment": "大注释",
        "ruleContent": {
            "content": "id.content@text",
            "replaceRegex": "##nt|\x00\x00狀|\\u0000|\ud800",
        },
        "extraList": ["ok", "bad\x00item", r"[\u0000-\u001f]"],
    }

    # 1. strip_storage_bloat 去掉注释、真实 \x00 与孤立代理项，但保留 Emoji 与字面量 \u0000 正则
    cleaned = strip_storage_bloat(dirty)
    assert "bookSourceComment" not in cleaned
    assert cleaned["bookSourceName"] == "🍅读书阁子"
    assert cleaned["ruleContent"]["replaceRegex"] == "##nt|狀|\\u0000|"
    assert cleaned["extraList"] == ["ok", "baditem", r"[\u0000-\u001f]"]
    assert "\x00" not in json.dumps(cleaned, ensure_ascii=False)
    assert sanitize_json_value({"k\x00": "v\x00"}) == {"k": "v"}

    # 2. L0 语义指纹忽略 NUL 脏字符，与干净版本产生同一指纹
    assert compute_semantic_md5(dirty, "book") == compute_semantic_md5(cleaned, "book")

    # 3. 存储层兜底：即使直接绕过 strip_storage_bloat 写入也会自动清洗
    storage.init_reader_db(db_url)
    storage.upsert_source_prefs(
        [{"source_type": "book", "url_id": 9001, "name": "读书阁子\x00", "source_json": dirty}],
        database_url=db_url,
    )
    stored_pref = storage.get_source_json("book", 9001, database_url=db_url)
    assert stored_pref is not None
    assert stored_pref["ruleContent"]["replaceRegex"] == "##nt|狀|\\u0000|"
    prefs = storage.list_source_prefs("book", database_url=db_url)
    assert prefs[0].name == "读书阁子"

    storage.upsert_source_candidates(
        [
            {
                "source_type": "book",
                "url_id": 9001,
                "semantic_md5": compute_semantic_md5(dirty, "book"),
                "name": "读书阁子\x00",
                "origin_label": "collect\x00:1",
                "source_json": dirty,
            }
        ],
        database_url=db_url,
    )
    cands = list_source_candidates("book", 9001, database_url=db_url)
    assert len(cands) == 1
    assert cands[0].name == "读书阁子"
    assert cands[0].origin_label == "collect:1"
    assert "\x00" not in json.dumps(cands[0].source_json, ensure_ascii=False)

    pref_after, cand_after = promote_source_rules(
        "book",
        9001,
        dirty,
        name="读书阁子\x00",
        is_complete=True,
        needs_js=False,
        has_explore=False,
        quality_score=80,
        semantic_md5=compute_semantic_md5(dirty, "book"),
        origin_label="manual\x00",
        database_url=db_url,
    )
    assert "\x00" not in json.dumps(pref_after.source_json, ensure_ascii=False)
    assert "\x00" not in json.dumps(cand_after.source_json, ensure_ascii=False)
    assert pref_after.name == "读书阁子"


def test_compact_and_merge_explore_urls():
    # 1. 带缩进、空 style 和重复 URL 的 JSON 数组 -> 自动去重且转紧凑格式
    pretty_json = json.dumps(
        [
            {"title": "男生榜", "url": "", "style": {"layout_flexGrow": 1}},
            {"title": "玄幻", "url": "https://merge.example.com/sort/1/", "style": {}},
            {"title": "玄幻(重复)", "url": "/sort/1", "style": {}},
            {"title": "都市", "url": "/sort/2", "style": {"layout_flexBasisPercent": 0.5}},
        ],
        ensure_ascii=False,
        indent=2,
    )
    compacted = compact_explore_url(pretty_json, base_url="https://merge.example.com")
    parsed = json.loads(compacted)
    assert len(parsed) == 3  # 重复的 /sort/1 被去掉
    assert "style" not in parsed[1]  # 空 style 被剥离
    assert "\n" not in compacted  # 紧凑序列化

    # 2. 无 style、无分组头的 JSON 数组直接压缩为极简 `名称::URL` 文本行
    simple_json = json.dumps(
        [
            {"title": "玄幻", "url": "/xuanhuan"},
            {"title": "仙侠", "url": "/xianxia"},
        ],
        ensure_ascii=False,
        indent=2,
    )
    assert compact_explore_url(simple_json) == "玄幻::/xuanhuan\n仙侠::/xianxia"

    # 3. 动态 JS 脚本原样保留绝不破坏
    js_explore = "@js:\nconst list = [{title:'A',url:'/a'}]; JSON.stringify(list)"
    assert compact_explore_url(js_explore) == js_explore

    # 4. 同站多候选合并：按 URL 去重并集 + 仅合并 ruleExplore 兼容的 donor
    base = {
        **BASE_BOOK,
        "exploreUrl": "玄幻::/xuanhuan\n都市::/dushi",
        "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
    }
    donor_compat = {
        **BASE_BOOK,
        "exploreUrl": "都市::https://merge.example.com/dushi/\n仙侠::/xianxia\n科幻::/kehuan",
        "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
    }
    donor_incompat = {
        **BASE_BOOK,
        "exploreUrl": "不兼容接口::/api/v9/books",
        "ruleExplore": {"bookList": "$.data.list", "name": "$.title", "bookUrl": "$.id"},
    }
    merged, filled = safe_merge_rules(base, [donor_compat, donor_incompat], source_type="book")
    assert merged["exploreUrl"] == "玄幻::/xuanhuan\n都市::/dushi\n仙侠::/xianxia\n科幻::/kehuan"
    assert any(f.startswith("exploreUrl(+2") for f in filled)
    assert "/api/v9/books" not in merged["exploreUrl"]

    # 直接调用 merge_explore_urls 验证去重计数与体积统计
    out, added, _ = merge_explore_urls(
        "玄幻::/xuanhuan",
        ["玄幻::/xuanhuan\n历史::/lishi"],
        base_url="https://merge.example.com",
    )
    assert out == "玄幻::/xuanhuan\n历史::/lishi"
    assert added == 1


def test_merge_queue_diffs_and_site_previews(registry, db_url):
    v1 = {
        **BASE_BOOK,
        "exploreUrl": "玄幻::/xuanhuan\n" + "分类::/c/" + ("a" * 300),
        "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
    }
    v2 = {
        **BASE_BOOK,
        "searchUrl": "/v2/search?q={{key}}",
        "exploreUrl": "玄幻::/xuanhuan",
        "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
    }
    assert registry.ingest([[v1, v2]], origin_label="collect:test", auto_consolidate=False) == 1
    items, total = storage.query_merge_queue("book", database_url=db_url)
    assert total == 1
    uid = items[0]["url_id"]
    assert items[0]["source_url"] == "https://merge.example.com"

    diffs, urls = compute_merge_queue_diffs("book", [uid], database_url=db_url)
    assert "searchUrl" in diffs[uid]
    assert "exploreUrl" in diffs[uid]
    assert urls[uid] == "https://merge.example.com"

    cands_light = list_source_candidates("book", uid, load_json=False, database_url=db_url)
    assert len(cands_light) == 2

    prev = load_merge_site_previews("book", uid, preview_len=80, database_url=db_url)
    assert "searchUrl" in prev["diff_fields"]
    assert "exploreUrl" in prev["diff_fields"]
    assert prev["fallback_source_url"] == "https://merge.example.com"
    for c in cands_light:
        r_bytes, e_bytes = prev["sizes_by_cand"][c.id]
        assert r_bytes > 0
        assert e_bytes > 0
        # 预览长度受 preview_len 约束（加上省略号 <= 81）
        for text_val in prev["previews_by_cand"].get(c.id, {}).values():
            assert len(text_val) <= 81
