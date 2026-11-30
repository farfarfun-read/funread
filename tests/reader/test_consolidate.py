"""Tests for master-source field-by-field consolidation, delta overlay, and sub-source elimination."""

from __future__ import annotations

import json

import pytest

from funread.legado.reader import (
    SourceRegistry,
    clean_source_name,
    consolidate_site_candidates,
    get_source_master,
    get_source_master_summary,
    list_source_candidates,
    materialize_candidate_rules,
    merge_explore_to_json_array,
    normalize_header_json,
    normalize_search_url,
    parse_explore_to_entries,
    storage,
)

BASE_SITE = {
    "bookSourceName": "✨ 起点中文 [by.张三] #2",
    "bookSourceUrl": "http://novel.demo.com/",
    "bookSourceType": 0,
    "header": '{"User-Agent": "FunRead/1.0"}',
    "searchUrl": "/search?q={{key}}",
    "ruleSearch": {
        "bookList": "div.book-item",
        "name": "h3@text",
        "author": "span.author@text",
        "bookUrl": "a@href",
    },
    "ruleBookInfo": {
        "name": "h1@text",
        "author": ".meta-author@text",
        "tocUrl": "a.toc@href",
    },
    "ruleToc": {
        "chapterList": "ul.chapters li",
        "chapterName": "a@text",
        "chapterUrl": "a@href",
    },
    "ruleContent": {
        "content": "div.content@text",
        "replaceRegex": "##广告词一",
    },
    "exploreUrl": "玄幻::/sort/1&&都市::/sort/2",
    "ruleExplore": {
        "bookList": "div.exp-item",
        "name": "a@text",
        "bookUrl": "a@href",
    },
}


@pytest.fixture
def db_url(tmp_path):
    return f"sqlite:///{tmp_path / 'consolidate.db'}"


@pytest.fixture
def registry(tmp_path, db_url):
    return SourceRegistry(
        cache_root=str(tmp_path / "hubs"), source_type="book", database_url=db_url
    )


def test_clean_source_name_strips_emojis_authors_and_tags():
    assert clean_source_name("✨ 起点中文 [by.张三] #2") == "起点中文"
    assert clean_source_name("🍅番茄小说[api3] (修复)") == "番茄小说"
    assert clean_source_name("🎉 亲之文库>增加更新时间 ①") == "亲之文库"
    assert clean_source_name("0714🧞‍♂️起点中文") == "起点中文"
    assert clean_source_name("🖤㊣ 晋江文学城▪︎by.机") == "晋江文学城"
    # 纯符号时也不至于抛异常
    assert clean_source_name("✨🍅") != ""


def test_parse_and_merge_mixed_explore_url_formats():
    single_quoted_js = (
        "[{'title':'男生榜','url':'','style':{'layout_flexGrow':1}},"
        "{'title':'玄幻','url':'https://novel.demo.com/sort/1/'},"
        "{'title':'仙侠','url':'/sort/3'}]"
    )
    std_json = json.dumps(
        [{"title": "科幻", "url": "/sort/4", "style": {}}],
        ensure_ascii=False,
    )
    plain_lines = "玄幻::/sort/1&&历史::/sort/5\n军事::/sort/6"
    dyn_js = "@js: JSON.stringify([{title:'动态', url:'/dyn'}])"

    entries, kind = parse_explore_to_entries(single_quoted_js)
    assert kind == "js_array"
    assert entries is not None and len(entries) == 3

    merged_json, count, absorbed = merge_explore_to_json_array(
        [plain_lines, single_quoted_js, std_json, dyn_js],
        base_url="https://novel.demo.com",
    )
    assert absorbed == [0, 1, 2]  # 动态 JS 未被粗暴吸收
    parsed = json.loads(merged_json)
    assert count == 6  # 1 分组头 + 5 个不重复 URL (/sort/1,3,4,5,6)
    urls = [item["url"] for item in parsed if item["url"]]
    assert len(urls) == 5
    assert any(item["title"] == "男生榜" and item["url"] == "" for item in parsed)


def test_consolidate_site_builds_master_clears_deltas_and_eliminates_redundant(registry, db_url):
    # 候选 1：基础版（带脏名字、http、&& 格式 exploreUrl）
    c1 = dict(BASE_SITE)
    # 候选 2：单引号 JSON 格式 exploreUrl（新增仙侠分类）、https、额外去广告正则，其余核心规则一致
    c2 = {
        **BASE_SITE,
        "bookSourceName": "🍅 起点中文 (发现)",
        "bookSourceUrl": "https://novel.demo.com",
        "bookSourceType": "TEXT",
        "ruleReview": {},
        "ruleContent": {
            "content": "div.content@text",
            "replaceRegex": "##广告词二",
        },
        "exploreUrl": "[{'title':'玄幻','url':'/sort/1'},{'title':'仙侠','url':'/sort/3'}]",
    }
    # 候选 3：真正有不同的 searchUrl，但共享 exploreUrl 与其余子字段
    c3 = {
        **BASE_SITE,
        "bookSourceName": "起点中文 by.李四",
        "bookSourceUrl": "https://novel.demo.com/#tag",
        "searchUrl": "/api/v2/search?kw={{key}}",
        "exploreUrl": json.dumps([{"title": "科幻", "url": "/sort/4"}], ensure_ascii=False),
    }

    assert registry.ingest([[c1, c2, c3]], origin_label="collect:1") == 1
    prefs = storage.list_source_prefs("book", database_url=db_url)
    uid = prefs[0].url_id

    # 先 dry_run 验证不落库
    dry = consolidate_site_candidates("book", uid, dry_run=True, database_url=db_url)
    assert dry.dry_run is True
    assert dry.before_candidates == 3
    assert dry.after_candidates == 2  # c1 与 c2 收敛后 Delta 完全一致（都归零），自动淘汰 1 条！
    assert dry.eliminated_count == 1
    assert dry.explore_items == 4  # /sort/1, /sort/2, /sort/3, /sort/4
    assert dry.master_name == "起点中文"
    assert get_source_master("book", uid, database_url=db_url) is None

    # 正式落库收敛
    res = consolidate_site_candidates("book", uid, dry_run=False, database_url=db_url)
    assert res.before_candidates == 3
    assert res.after_candidates == 2
    assert res.eliminated_count == 1
    assert res.saved_bytes > 0

    master = get_source_master("book", uid, database_url=db_url)
    assert master is not None
    assert master.master_json["bookSourceName"] == "起点中文"
    assert master.master_json["bookSourceUrl"] == "https://novel.demo.com"
    assert master.master_json["bookSourceType"] == 0
    assert set(master.master_json["ruleContent"]["replaceRegex"].splitlines()) == {
        "##广告词一",
        "##广告词二",
    }
    # exploreUrl 已统一为标准 JSON 数组，包含 4 个去重分类
    exp_items = json.loads(master.master_json["exploreUrl"])
    assert len(exp_items) == 4

    summary = get_source_master_summary("book", uid, database_url=db_url)
    assert summary is not None
    assert summary["master_bytes"] > 0
    assert "exploreUrl" in summary["consolidated_fields"]

    # 检查存活副源：均已标记 is_delta=True，exploreUrl/bookSourceName/共识字段已全部置空！
    active_cands = list_source_candidates("book", uid, include_rejected=False, database_url=db_url)
    assert len(active_cands) == 2
    for cand in active_cands:
        assert cand.is_delta is True
        assert "exploreUrl" not in cand.source_json
        assert "bookSourceName" not in cand.source_json
        assert "bookSourceUrl" not in cand.source_json
        assert "ruleExplore" not in cand.source_json
        # 任意副源拼装回主源都得到 100% 完整可执行规则
        full = materialize_candidate_rules(master.master_json, cand.source_json)
        assert full["bookSourceName"] == "起点中文"
        assert full["bookSourceUrl"] == "https://novel.demo.com"
        assert len(json.loads(full["exploreUrl"])) == 4
        assert full["ruleContent"]["content"] == "div.content@text"
        assert set(full["ruleContent"]["replaceRegex"].splitlines()) == {"##广告词一", "##广告词二"}
        assert full["searchUrl"] in ("/search?q={{key}}", "/api/v2/search?kw={{key}}")

    # 已被淘汰的副源标为 merged 且清空 JSON 释放空间
    all_cands = list_source_candidates("book", uid, include_rejected=True, database_url=db_url)
    merged_rows = [c for c in all_cands if c.status == "merged"]
    assert len(merged_rows) == 1
    assert merged_rows[0].source_json == {}

    # 生效源池 pref 已自动同步干净站名与合并后的完整发现页
    active_pref_json = storage.get_source_json("book", uid, database_url=db_url)
    assert active_pref_json is not None
    assert active_pref_json["bookSourceName"] == "起点中文"
    assert len(json.loads(active_pref_json["exploreUrl"])) == 4

    # 幂等性校验：再次执行不会破坏数据或额外淘汰
    res2 = consolidate_site_candidates("book", uid, dry_run=False, database_url=db_url)
    assert res2.before_candidates == 2
    assert res2.after_candidates == 2
    assert res2.eliminated_count == 0


def test_round2_deep_consolidators_search_url_header_explore_and_metadata(registry, db_url):
    # 1. searchUrl: URI vs 完整 URL、无前导 `/`、默认 GET/utf-8、单引号/缩进/键序归一
    base_url = "https://www.enread.com"
    u1 = normalize_search_url(
        'http://www.enread.com:80/search.php?q={{key}},{\n  "charset": "UTF-8",\n  "method": "GET"\n}',
        base_url=base_url,
    )
    u2 = normalize_search_url("search.php?q={{key}}", base_url=base_url)
    assert u1 == "/search.php?q={{key}}"
    assert u2 == "/search.php?q={{key}}"

    p1 = normalize_search_url(
        "/modules/article/search.php,{\n  'method': 'POST',\n  'charset': 'utf-8',\n  'body': 'k={{key}}',\n}",
        base_url=base_url,
    )
    p2 = normalize_search_url(
        'https://www.enread.com/modules/article/search.php,{"body":"k={{key}}","method":"post"}',
        base_url=base_url,
    )
    assert p1 == p2 == '/modules/article/search.php,{"body":"k={{key}}","method":"post"}'

    # 动态 JS searchUrl 保持原样
    js_su = "@js: '/s?q=' + key"
    assert normalize_search_url(js_su, base_url=base_url) == js_su

    # 2. header 键名大小写与尾逗号归一
    h1, d1 = normalize_header_json('{\n  "user-agent": "Chrome/120",\n}')
    h2, d2 = normalize_header_json('{"User-Agent":"Chrome/120"}')
    assert h1 == h2 == '{"User-Agent":"Chrome/120"}'
    assert d1 == d2 == {"User-Agent": "Chrome/120"}

    # 3. 端到端收敛：2 条候选仅在 URI/URL、默认选项、UA 版本、checkKeyWord、废字段、
    #    带尾逗号 exploreUrl 及 ruleExplore 展示子字段不同 -> 应 100% 收敛并淘汰多余副源！
    cand_a = {
        **BASE_SITE,
        "bookSourceUrl": "http://novel.demo.com:80/",
        "header": '{"user-agent": "Mozilla/5.0 Chrome/90"}',
        "searchUrl": 'http://novel.demo.com/search?q={{key}},{\n  "charset": "utf-8"\n}',
        "ruleSearch": {**BASE_SITE["ruleSearch"], "checkKeyWord": "斗破"},
        "exploreUrl": '[{"title": "玄幻", "url": "/sort/1",},]',
        "ruleExplore": {"bookList": "div.exp-item", "name": "a@text", "bookUrl": "a@href"},
        "flyersoft": "legacy",
    }
    cand_b = {
        **BASE_SITE,
        "bookSourceUrl": "https://novel.demo.com:443",
        "header": '{"User-Agent": "Mozilla/5.0 Chrome/120"}',
        "searchUrl": "search?q={{key}}",
        "ruleSearch": {**BASE_SITE["ruleSearch"], "checkKeyWord": "凡人"},
        "exploreUrl": "都市::/sort/2",
        "ruleExplore": {
            "bookList": "div.exp-item",
            "name": "a@text",
            "bookUrl": "a@href",
            "coverUrl": "img@src",
        },
        "customButton": "x",
    }
    assert registry.ingest([[cand_a, cand_b]], origin_label="collect:r2") == 1
    uid = storage.list_source_prefs("book", database_url=db_url)[0].url_id

    res = consolidate_site_candidates("book", uid, dry_run=False, database_url=db_url)
    master = get_source_master("book", uid, database_url=db_url)
    assert master is not None
    assert master.master_json["bookSourceUrl"] == "https://novel.demo.com"
    assert master.master_json["searchUrl"] == "/search?q={{key}}"
    assert "User-Agent" in master.master_json["header"]
    assert master.master_json["ruleSearch"]["checkKeyWord"] in ("斗破", "凡人")
    # 带尾逗号 JSON 与 名称::URL 全部被兼容合并进主源（即使 ruleExplore.coverUrl 有差异！）
    exp_items = json.loads(master.master_json["exploreUrl"])
    assert len(exp_items) == 2
    # 私有废字段已彻底剔除
    assert "flyersoft" not in master.master_json
    assert "customButton" not in master.master_json
    # 两条副源因为全部字段被主源吸收，直接收敛成唯一 1 条 promoted 代表！
    assert res.after_candidates == 1
    assert res.eliminated_count == 1
