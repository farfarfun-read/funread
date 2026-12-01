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
    normalize_book_url_pattern,
    normalize_header_json,
    normalize_legado_selector,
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

    assert registry.ingest([[c1, c2, c3]], origin_label="collect:1", auto_consolidate=False) == 1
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
    assert (
        registry.ingest([[cand_a, cand_b]], origin_label="collect:r2", auto_consolidate=False) == 1
    )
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


def test_round3_unquoted_js_selector_shorthand_book_url_pattern_and_search_extras(registry, db_url):
    # 1. 无引号 JS 对象键名（晋江等常见格式）可被安全解析为标准条目
    unquoted_js = (
        "[{title:'完结',url:'/finish/{{page}}',style:{layout_flexGrow:1}},"
        "{title:'连载',url:'/serial/{{page}}'}]"
    )
    entries, kind = parse_explore_to_entries(unquoted_js)
    assert kind == "js_array"
    assert entries is not None and len(entries) == 2
    assert entries[0]["title"] == "完结"
    assert entries[0]["style"] == {"layout_flexGrow": 1}

    # 2. Legado 选择器等价简写规范化
    assert normalize_legado_selector("tag.a.1@href") == "a.1@href"
    assert normalize_legado_selector("class.line@tag.a@text") == ".line@a@text"
    assert normalize_legado_selector("id.nr1@textNodes") == "#nr1@textNodes"
    # 多类名含空格不得误改；JS / XPath / JSONPath / @css: / ## 后正则保持原样
    assert normalize_legado_selector("class.foo bar@text") == "class.foo bar@text"
    assert normalize_legado_selector("@js: result.replace('tag.a', 'x')") == (
        "@js: result.replace('tag.a', 'x')"
    )
    assert normalize_legado_selector("$.data.tag.list") == "$.data.tag.list"
    assert normalize_legado_selector("id.nr1@html##tag\\.ad") == "#nr1@html##tag\\.ad"

    # 3. bookUrlPattern 归一（同源域名剥离、协议统一、尾斜杠归一）
    base = "https://www.demo.com"
    assert (
        normalize_book_url_pattern(r"https://www\.demo\.com/book/\d+/", base_url=base)
        == r"/book/\d+"
    )
    assert normalize_book_url_pattern(r"http://www.demo.com/book/\d+/?", base_url=base) == (
        r"/book/\d+"
    )
    assert normalize_book_url_pattern(r"/book/\d+", base_url=base) == r"/book/\d+"

    # 4. searchUrl: gb2312/gbk -> gb18030 + 静态查询参数排序归一
    s1 = normalize_search_url(
        '/s.php?b=2&a={{key}},{"charset":"gb2312","method":"POST"}',
        base_url=base,
    )
    s2 = normalize_search_url(
        'https://www.demo.com/s.php?a={{key}}&b=2,{"charset":"GBK","method":"post"}',
        base_url=base,
    )
    assert s1 == s2 == '/s.php?a={{key}}&b=2,{"charset":"gb18030","method":"post"}'

    # 5. 端到端书源 Round-3 收敛：
    #    无引号 JS explore + 选择器简写 + 同基底正文 ##广告并集 + bookUrlPattern + gbk/gb2312
    c1 = {
        **BASE_SITE,
        "bookUrlPattern": r"https://novel\.demo\.com/book/\d+/",
        "searchUrl": '/search?page={{page}}&q={{key}},{"charset":"gbk","method":"post"}',
        "exploreUrl": "[{title:'玄幻',url:'/sort/1',style:{layout_flexGrow:1}}]",
        "ruleExplore": {
            "bookList": "class.exp-item",
            "name": "tag.a@text",
            "bookUrl": "tag.a@href",
        },
        "ruleSearch": {
            "bookList": "class.book-item",
            "name": "tag.h3@text",
            "author": "class.author@text",
            "bookUrl": "tag.a@href",
        },
        "ruleToc": {
            "chapterList": "class.chapters@tag.li",
            "chapterName": "tag.a@text##【新】",
            "chapterUrl": "tag.a@href",
        },
        "ruleContent": {
            "content": "id.nr1@html##广告A",
        },
    }
    c2 = {
        **BASE_SITE,
        "bookUrlPattern": r"/book/\d+",
        "searchUrl": 'http://novel.demo.com/search?q={{key}}&page={{page}},{"charset":"gb2312","method":"POST"}',
        "exploreUrl": "都市::/sort/2",
        "ruleExplore": {
            "bookList": ".exp-item",
            "name": "a@text",
            "bookUrl": "a@href",
        },
        "ruleSearch": {
            "bookList": ".book-item",
            "name": "h3@text",
            "author": ".author@text",
            "bookUrl": "a@href",
        },
        "ruleToc": {
            "chapterList": ".chapters@li",
            "chapterName": "a@text##（求票）",
            "chapterUrl": "a@href",
        },
        "ruleContent": {
            "content": "#nr1@html##广告B",
        },
    }
    assert registry.ingest([[c1, c2]], origin_label="collect:r3", auto_consolidate=False) == 1
    uid = storage.list_source_prefs("book", database_url=db_url)[0].url_id

    res = consolidate_site_candidates("book", uid, dry_run=False, database_url=db_url)
    master = get_source_master("book", uid, database_url=db_url)
    assert master is not None
    assert master.master_json["ruleContent"]["content"] == "#nr1@html##广告A|广告B"
    assert master.master_json["ruleToc"]["chapterName"] == "a@text##【新】|（求票）"
    assert len(json.loads(master.master_json["exploreUrl"])) == 2
    assert res.after_candidates == 1
    assert res.eliminated_count == 1


def test_round3_url_field_deletion_regex_not_merged_and_rss_defaults_consolidate(tmp_path, db_url):
    # A) URL 类子字段（如 bookUrl）带不同 ## 路径改写正则不得错误合并，应保留为 2 条冲突副源
    book_reg = SourceRegistry(
        cache_root=str(tmp_path / "hubs-book"), source_type="book", database_url=db_url
    )
    b1 = {
        **BASE_SITE,
        "ruleSearch": {**BASE_SITE["ruleSearch"], "bookUrl": "a@href"},
    }
    b2 = {
        **BASE_SITE,
        "ruleSearch": {**BASE_SITE["ruleSearch"], "bookUrl": "a@href##/m/"},
    }
    assert book_reg.ingest([[b1, b2]], origin_label="collect:r3-url", auto_consolidate=False) == 1
    b_uid = storage.list_source_prefs("book", database_url=db_url)[0].url_id
    b_res = consolidate_site_candidates("book", b_uid, dry_run=False, database_url=db_url)
    assert b_res.after_candidates == 2

    # B) RSS 源：默认值字段（type=0, showWebLog=False, cacheFirst=False, preload=False, enableJs=True...）、
    #    sourceIcon 差异与顶层选择器简写应完全归一并收敛为 1 条
    rss_reg = SourceRegistry(
        cache_root=str(tmp_path / "hubs-rss"), source_type="rss", database_url=db_url
    )
    r1 = {
        "sourceName": "✨ 少数派 [精选]",
        "sourceUrl": "https://sspai.demo.com/",
        "sourceIcon": "https://sspai.demo.com/icon-v1.png",
        "type": 0,
        "showWebLog": False,
        "cacheFirst": False,
        "preload": False,
        "enableJs": True,
        "loadWithBaseUrl": True,
        "articleStyle": 0,
        "ruleArticles": "class.article-item",
        "ruleTitle": "tag.h2@text",
        "ruleLink": "tag.a@href",
        "ruleContent": "id.main@html",
    }
    r2 = {
        "sourceName": "少数派 by.作者",
        "sourceUrl": "https://sspai.demo.com/",
        "sourceIcon": "https://sspai.demo.com/icon-v2.png",
        "ruleArticles": ".article-item",
        "ruleTitle": "h2@text",
        "ruleLink": "a@href",
        "ruleContent": "#main@html",
    }
    assert rss_reg.ingest([[r1, r2]], origin_label="collect:r3-rss", auto_consolidate=False) == 1
    r_uid = storage.list_source_prefs("rss", database_url=db_url)[0].url_id
    r_res = consolidate_site_candidates("rss", r_uid, dry_run=False, database_url=db_url)
    r_master = get_source_master("rss", r_uid, database_url=db_url)
    assert r_master is not None
    assert r_master.master_json["sourceName"] == "少数派"
    assert r_master.master_json["ruleArticles"] == ".article-item"
    assert r_master.master_json["ruleContent"] == "#main@html"
    assert r_master.master_json["sourceIcon"] in (
        "https://sspai.demo.com/icon-v1.png",
        "https://sspai.demo.com/icon-v2.png",
    )
    assert r_res.after_candidates == 1
    assert r_res.eliminated_count == 1


def test_ingest_auto_consolidates_new_sources_and_prevents_master_clobber_or_merged_revival(
    registry, db_url
):
    # 1. 初次采集 2 条等价变体（默认 auto_consolidate=True）-> 直接自动建主源并收敛为 1 条，0 冲突
    v1 = dict(BASE_SITE)
    v2 = {
        **BASE_SITE,
        "bookSourceName": "🍅 起点中文 [by.王五]",
        "bookSourceUrl": "https://novel.demo.com",
        "searchUrl": "http://novel.demo.com/search?q={{key}}",
        "exploreUrl": "仙侠::/sort/3",
    }
    assert registry.ingest([[v1, v2]], origin_label="collect:1") == 1
    uid = storage.list_source_prefs("book", database_url=db_url)[0].url_id

    master = get_source_master("book", uid, database_url=db_url)
    assert master is not None
    assert master.master_json["bookSourceName"] == "起点中文"
    assert len(json.loads(master.master_json["exploreUrl"])) == 3  # /sort/1, 2, 3
    active = list_source_candidates("book", uid, include_rejected=False, database_url=db_url)
    assert len(active) == 1
    assert active[0].status == "promoted"

    # 2. 再次采集 1 条只有 1 个新分类且带选择器简写的新源（未锁定、未测活）->
    #    绝不能冲掉已有主源的 3 个分类，而应自动并入形成 4 个分类且保持 0 冲突！
    v3_more_explore = {
        **BASE_SITE,
        "bookSourceName": "✨ 起点中文 (v2)",
        "bookSourceUrl": "https://novel.demo.com/",
        "exploreUrl": "历史::/sort/4",
        "ruleSearch": {
            "bookList": "div.book-item",
            "name": "tag.h3@text",
            "author": "span.author@text",
            "bookUrl": "tag.a@href",
        },
    }
    assert registry.ingest([[v3_more_explore]], origin_label="collect:2") == 1
    active2 = list_source_candidates("book", uid, include_rejected=False, database_url=db_url)
    assert len(active2) == 1
    assert active2[0].status == "promoted"
    pref_json = storage.get_source_json("book", uid, database_url=db_url)
    assert pref_json is not None
    assert len(json.loads(pref_json["exploreUrl"])) == 4  # /sort/1, 2, 3, 4 全部保留并合并！

    # 3. 重复采集一条此前已被归档淘汰（merged 且 source_json={}）的旧指纹（v2）->
    #    不得将其空壳误复活为 promoted！
    assert registry.ingest([[v2]], origin_label="collect:repeat") == 1
    all_cands = list_source_candidates("book", uid, include_rejected=True, database_url=db_url)
    empty_promoted = [
        c for c in all_cands if c.status == "promoted" and c.source_json == {} and not c.is_delta
    ]
    assert empty_promoted == []
    active3 = list_source_candidates("book", uid, include_rejected=False, database_url=db_url)
    assert len(active3) == 1
    assert active3[0].status == "promoted"

    # 4. 采集到一条真正核心正文选择器不同的新源 ->
    #    主源继续吸收共享字段，仅正文差异作为小 Delta 留作 pending 进入冲突队列等待巡检测活
    v4_real_diff = {
        **BASE_SITE,
        "bookSourceName": "起点中文 [精修版]",
        "ruleContent": {
            "content": "#article-body@html",
        },
        "exploreUrl": "科幻::/sort/5",
    }
    assert registry.ingest([[v4_real_diff]], origin_label="collect:3") == 1
    active4 = list_source_candidates("book", uid, include_rejected=False, database_url=db_url)
    assert len(active4) == 2
    assert sum(1 for c in active4 if c.status == "promoted") == 1
    assert sum(1 for c in active4 if c.status == "pending") == 1
    # 共享的新发现页分类科幻已被主源吸收，两条副源里均不再冗余存储 exploreUrl
    master4 = get_source_master("book", uid, database_url=db_url)
    assert master4 is not None
    assert len(json.loads(master4.master_json["exploreUrl"])) == 5
    for c in active4:
        assert c.is_delta is True
        assert "exploreUrl" not in c.source_json
        assert "ruleContent" in c.source_json
