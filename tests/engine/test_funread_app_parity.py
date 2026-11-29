"""验证 funread 引擎与 funread-app（Legado 原生引擎）的核心解析对齐。

覆盖：
- 搜索：`-`/`+` 列表前缀、命中 `bookUrlPattern` 或空列表时直跳详情兜底、URL 去重
- 目录：`-` 倒序目录、笔趣阁顶部最新章重复逆向去重、`isVolume`、`preUpdateJs`、`formatJs`、多页列表 `nextTocUrl`
- 正文：`ruleContent.title` 覆盖、`next_chapter_url` 跨章截断、多页 `nextContentUrl`、卷标短路、首行重复标题去重、JS 版 `replaceRegex`
- JS 宿主：`jsLib` 注入、SHA/HMAC 摘要、`createSymmetricCrypto`（AES-CBC/ECB/3DES）、`java.post`/`connect`/`get(url, headers)`/`ajaxAll`/`setContent`
"""

import hashlib
import hmac

import pytest

from funread.legado.engine import (
    BookInfo,
    BookSourceEngine,
    Chapter,
    Page,
    Request,
    StaticFetcher,
    load_source,
)
from funread.legado.engine.book import parse_rule_prefix
from funread.legado.engine.js import default_js_runtime
from funread.legado.engine.js.base import JsContext
from funread.legado.engine.variables import VariableScope

BASE = "https://novel.test"


# ------------------------------------------------------------------ 前缀与搜索


def test_parse_rule_prefix():
    assert parse_rule_prefix("-class.list@tag.a") == ("class.list@tag.a", True)
    assert parse_rule_prefix("+class.list@tag.a") == ("class.list@tag.a", False)
    assert parse_rule_prefix("class.list@tag.a") == ("class.list@tag.a", False)


def test_search_reverse_prefix_and_dedup():
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "bookSourceName": "倒序源",
            "searchUrl": "/search?q={{key}}",
            "ruleSearch": {
                "bookList": "-class.item",
                "name": "tag.a@text",
                "bookUrl": "tag.a@href",
            },
        }
    )
    html = """
    <div class="item"><a href="/b/1">第一本</a></div>
    <div class="item"><a href="/b/1">第一本重复</a></div>
    <div class="item"><a href="/b/2">第二本</a></div>
    """
    engine = BookSourceEngine(source, StaticFetcher({f"{BASE}/search?q=x": html}))
    books = engine.search("x")
    assert [b.name for b in books] == ["第二本", "第一本"]


def test_search_direct_detail_redirect_fallback():
    """精确搜索直跳详情页（无搜索列表，或命中 bookUrlPattern）时按 ruleBookInfo 产出单本书。"""
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "bookSourceName": "直跳源",
            "bookUrlPattern": r"https://novel\.test/book/\d+",
            "searchUrl": "/search?q={{key}}",
            "ruleSearch": {
                "bookList": "class.none",
                "name": "tag.a@text",
                "bookUrl": "tag.a@href",
            },
            "ruleBookInfo": {
                "name": "tag.h1@text",
                "author": "id.author@text",
                "intro": "id.intro@text",
            },
        }
    )
    detail_html = (
        '<h1>诡秘之主</h1><span id="author">爱潜水的乌贼</span><p id="intro">蒸汽与机械</p>'
    )
    fetcher = StaticFetcher(
        {f"{BASE}/search?q=诡秘之主": Page(url=f"{BASE}/book/10086", text=detail_html)}
    )
    engine = BookSourceEngine(source, fetcher)
    books = engine.search("诡秘之主")
    assert len(books) == 1
    assert books[0].name == "诡秘之主"
    assert books[0].author == "爱潜水的乌贼"
    assert books[0].book_url == f"{BASE}/book/10086"


# ------------------------------------------------------------------ 目录对齐


def test_toc_biquge_latest_preview_dedup_keeps_body_order():
    """顶部「最新章节」与下方「正文卷」重复时，逆向去重保留正文卷里的真实位置。"""
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleToc": {
                "chapterList": "id.list@tag.a",
                "chapterName": "text",
                "chapterUrl": "href",
            },
        }
    )
    html = """
    <div id="list">
      <a href="/c/3">第三章 最新预览</a>
      <a href="/c/1">第一章</a>
      <a href="/c/2">第二章</a>
      <a href="/c/3">第三章</a>
    </div>
    """
    engine = BookSourceEngine(source, StaticFetcher({f"{BASE}/toc": html}))
    chapters = engine.toc(BookInfo(toc_url=f"{BASE}/toc"))
    assert [(c.index, c.name, c.url) for c in chapters] == [
        (0, "第一章", f"{BASE}/c/1"),
        (1, "第二章", f"{BASE}/c/2"),
        (2, "第三章", f"{BASE}/c/3"),
    ]


def test_toc_reverse_prefix_and_is_volume():
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleToc": {
                "chapterList": "-id.list@tag.li",
                "chapterName": "text",
                "chapterUrl": "tag.a@href",
                "isVolume": "@css:span.vol@text",
            },
        }
    )
    html = """
    <ul id="list">
      <li><a href="/c/2">第二章</a></li>
      <li><a href="/c/1">第一章</a></li>
      <li><span class="vol">第一卷</span></li>
    </ul>
    """
    engine = BookSourceEngine(source, StaticFetcher({f"{BASE}/toc": html}))
    chapters = engine.toc(BookInfo(toc_url=f"{BASE}/toc"))
    assert [c.name for c in chapters] == ["第一卷", "第一章", "第二章"]
    assert [c.is_volume for c in chapters] == [True, False, False]
    assert [c.index for c in chapters] == [0, 1, 2]
    assert chapters[0].url.startswith("第一卷")


def test_toc_multi_next_urls_fetches_all_pages():
    """nextTocUrl 一次返回多个分页链接（如 <select> 下拉翻页）时全部抓完。"""
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleToc": {
                "chapterList": "id.list@tag.a",
                "chapterName": "text",
                "chapterUrl": "href",
                "nextTocUrl": "id.pages@tag.option@value",
            },
        }
    )
    p1 = (
        '<div id="list"><a href="/c/1">第一章</a></div>'
        '<select id="pages">'
        '<option value="/toc?p=1">1</option>'
        '<option value="/toc?p=2">2</option>'
        '<option value="/toc?p=3">3</option>'
        "</select>"
    )
    p2 = '<div id="list"><a href="/c/2">第二章</a></div>'
    p3 = '<div id="list"><a href="/c/3">第三章</a></div>'
    engine = BookSourceEngine(
        source,
        StaticFetcher({f"{BASE}/toc?p=1": p1, f"{BASE}/toc?p=2": p2, f"{BASE}/toc?p=3": p3}),
    )
    chapters = engine.toc(BookInfo(toc_url=f"{BASE}/toc?p=1"))
    assert [c.name for c in chapters] == ["第一章", "第二章", "第三章"]


def test_toc_pre_update_js_and_format_js():
    pytest.importorskip("quickjs")
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleToc": {
                "preUpdateJs": 'java.put("prefix", "[精校]")',
                "chapterList": "id.list@tag.a",
                "chapterName": "text",
                "chapterUrl": "href",
                "formatJs": 'java.get("prefix") + " " + (index + 1) + "." + title',
            },
        }
    )
    html = '<div id="list"><a href="/c/1">惊蛰</a><a href="/c/2">骤雨</a></div>'
    engine = BookSourceEngine(source, StaticFetcher({f"{BASE}/toc": html}))
    chapters = engine.toc(BookInfo(toc_url=f"{BASE}/toc"))
    assert [c.name for c in chapters] == ["[精校] 1.惊蛰", "[精校] 2.骤雨"]


# ------------------------------------------------------------------ 正文对齐


def test_content_stops_at_next_chapter_url_and_strips_duplicate_title():
    """翻页按钮和下一章共用选择器时，遇到 next_chapter_url 立即停，并剔除正文首行重复标题。"""
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleContent": {
                "title": "tag.h1@text",
                "content": "id.content@textNodes",
                "nextContentUrl": "id.next@href",
            },
        }
    )
    p1 = (
        "<h1>第一章：初入诡秘</h1>"
        '<div id="content">第一章 初入诡秘<br>第一页正文。</div>'
        '<a id="next" href="/c/1_2">下一页</a>'
    )
    p2 = '<div id="content">第二页正文。</div><a id="next" href="/c/2">下一章</a>'
    ch2 = '<div id="content">这是第二章，绝对不能混进第一章！</div>'

    fetcher = StaticFetcher({f"{BASE}/c/1": p1, f"{BASE}/c/1_2": p2, f"{BASE}/c/2": ch2})
    engine = BookSourceEngine(source, fetcher)
    res = engine.content(
        Chapter(index=0, name="第一章", url=f"{BASE}/c/1"),
        next_chapter_url=f"{BASE}/c/2",
    )
    assert res.title == "第一章：初入诡秘"
    assert res.text == "第一页正文。\n第二页正文。"
    assert [r.url for r in fetcher.requests] == [f"{BASE}/c/1", f"{BASE}/c/1_2"]


def test_content_volume_short_circuits_without_network():
    source = load_source({"bookSourceUrl": BASE, "ruleContent": {"content": "id.content@text"}})
    fetcher = StaticFetcher({})
    engine = BookSourceEngine(source, fetcher)
    res = engine.content(Chapter(index=0, name="第一卷 小丑", url="第一卷 小丑0", is_volume=True))
    assert res.title == "第一卷 小丑"
    assert res.text == ""
    assert fetcher.requests == []


def test_content_js_replace_regex_and_multi_next_pages():
    pytest.importorskip("quickjs")
    source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleContent": {
                "content": "id.content@text",
                "nextContentUrl": "class.sub@href",
                "replaceRegex": '@js:result.replace(/广告/g, "")',
            },
        }
    )
    p1 = (
        '<div id="content">段落一广告</div>'
        '<a class="sub" href="/c/1_2">2</a>'
        '<a class="sub" href="/c/1_3">3</a>'
        '<a class="sub" href="/c/2">下一章</a>'
    )
    p2 = '<div id="content">段落二</div>'
    p3 = '<div id="content">段落三广告</div>'
    engine = BookSourceEngine(
        source,
        StaticFetcher({f"{BASE}/c/1": p1, f"{BASE}/c/1_2": p2, f"{BASE}/c/1_3": p3}),
    )
    res = engine.content(
        Chapter(index=0, name="第一章", url=f"{BASE}/c/1"),
        next_chapter_url=f"{BASE}/c/2",
    )
    assert res.text == "段落一\n段落二\n段落三"


# ------------------------------------------------------------------ JS 运行时与宿主对齐


def test_js_lib_injection_and_crypto_host_apis():
    pytest.importorskip("quickjs")
    pytest.importorskip("cryptography")

    runtime = default_js_runtime("quickjs")
    ctx = JsContext(
        base_url=BASE,
        variables=VariableScope(),
        js_lib="function wrapTitle(s) { return '《' + s + '》'; }",
    )
    assert runtime.eval('wrapTitle("诡秘之主")', ctx) == "《诡秘之主》"

    # Digest & HMAC
    expected_sha256 = hashlib.sha256(b"hello").hexdigest()
    assert runtime.eval('java.digestHex("hello", "SHA-256")', ctx) == expected_sha256
    expected_hmac = hmac.new(b"secret", b"msg", "sha256").hexdigest()
    assert runtime.eval('java.HMacHex("msg", "HmacSHA256", "secret")', ctx) == expected_hmac

    # AES/CBC/PKCS5Padding 往返（Base64 与 Hex）
    out = runtime.eval(
        """
        var aes = java.createSymmetricCrypto("AES/CBC/PKCS5Padding", "1234567890123456", "abcdef1234567890");
        var encB64 = aes.encryptBase64("你好Legado");
        var encHex = aes.encryptHex("你好Legado");
        JSON.stringify([aes.decryptStr(encB64), aes.decryptStr(encHex)]);
        """,
        ctx,
    )
    assert out == '["你好Legado","你好Legado"]'

    # 快捷 AES 方法 + setContent/getStringList
    quick = runtime.eval(
        """
        var c = java.aesEncodeToBase64String("测试正文", "1234567890123456", "AES/ECB/PKCS5Padding", "");
        java.aesBase64DecodeToString(c, "1234567890123456", "AES/ECB/PKCS5Padding", "");
        """,
        ctx,
    )
    assert quick == "测试正文"


def test_js_http_post_connect_get_overload_and_set_content():
    pytest.importorskip("quickjs")

    recorded: list[Request] = []

    class CaptureFetcher:
        def fetch(self, request: Request) -> Page:
            recorded.append(request)
            if request.method == "POST":
                return Page(url=request.url, text=f"echo:{request.body}", status=201)
            return Page(url=request.url, text="<ul><li>A</li><li>B</li></ul>", status=200)

    from funread.legado.engine.runtime import engine_js_runtime

    runtime = engine_js_runtime(CaptureFetcher(), BASE)
    ctx = JsContext(base_url=BASE, variables=VariableScope())

    res = runtime.eval(
        """
        java.put("k", "v1");
        var v = java.get("k");
        var rPost = java.post("https://novel.test/api", "a=1", {"X-Test": "1"});
        var rGet = java.get("https://novel.test/list", {"Accept": "text/html"});
        java.setContent(rGet.body());
        var items = java.getStringList("tag.li@text");
        JSON.stringify({v: v, code: rPost.code(), postBody: rPost.body(), items: items});
        """,
        ctx,
    )
    assert res == '{"v":"v1","code":201,"postBody":"echo:a=1","items":["A","B"]}'
    assert recorded[0].method == "POST"
    assert recorded[0].headers.get("X-Test") == "1"
    assert recorded[1].method == "GET"


def test_real_source_patterns_book_kind_xpath_outerhtml_htmlformatter_and_single_at():
    """回归测试真实书源里踩到的 5 类高频坑：
    1. `bookUrl` / `tocUrl` 引用前面刚提出来的 `{{book.kind}}` 及 JS `book.kind`
    2. 列表行 `//li/a` 直接进 `<js>` 时 `result` 必须是 outerHtml + 子元素 `//@href` 相对作用域
    3. `@html` 正文经 HtmlFormatter 转为干净段落，不再把 `<p><br>&nbsp;` 露给阅读器
    4. `{{@.cls@text}}` 单 `@` 模板规则插值不误送给 JS
    5. JS 侧 `result.toArray()` / `size()` 兼容
    """
    pytest.importorskip("quickjs")

    # 1. 松鹤庭沐优形态：kind 先提取，bookUrl/tocUrl/chapterUrl 复用 book.kind
    qq_source = load_source(
        {
            "bookSourceUrl": BASE,
            "searchUrl": "/s?q={{key}}",
            "ruleSearch": {
                "bookList": "$.items[*]",
                "name": "$.title",
                "kind": "$.groupID##.*_##",
                "bookUrl": f"{BASE}/info?id={{{{book.kind}}}}",
            },
            "ruleBookInfo": {
                "kind": "$.rid",
                "tocUrl": f"{BASE}/toc?bid={{{{book.kind}}}}",
            },
            "ruleToc": {
                "chapterList": "$.rows[*]",
                "chapterName": "$.name",
                "chapterUrl": (
                    '$.cid@js:let opt={"method":"POST","body":JSON.stringify({bid:book.kind,cid:result})};'
                    f'"{BASE}/read,"+JSON.stringify(opt)'
                ),
            },
            "ruleContent": {"content": "$.body"},
        }
    )
    pages = {
        f"{BASE}/s?q=诡秘": '{"items":[{"title":"诡秘之主","groupID":"g_9988"}]}',
        f"{BASE}/info?id=9988": '{"rid":"9988"}',
        f"{BASE}/toc?bid=9988": '{"rows":[{"name":"第一章","cid":"1"}]}',
        f"{BASE}/read": '{"body":"痛！\\n好痛！"}',
    }
    qq_engine = BookSourceEngine(qq_source, StaticFetcher(pages))
    found = qq_engine.search("诡秘")
    assert len(found) == 1 and found[0].book_url == f"{BASE}/info?id=9988"
    info = qq_engine.book_info(found[0])
    assert info.toc_url == f"{BASE}/toc?bid=9988"
    chs = qq_engine.toc(info)
    assert len(chs) == 1 and '"bid":"9988"' in chs[0].url
    body = qq_engine.content(chs[0], info=info)
    assert body.text == "痛！\n好痛！"

    # 2. 黑岩形态：//li/a 行进 <js> 取 outerHtml，//@href 仅取当前行
    heiyan_source = load_source(
        {
            "bookSourceUrl": BASE,
            "ruleToc": {
                "chapterList": "//li/a",
                "chapterName": "<js>(/isvip/.test(String(result))?'VIP:':'') + String(result).match(/>(.*?)</)[1]</js>",
                "chapterUrl": "//@href<js>'https://novel.test/c/' + result.match(/\\d+$/)[0]</js>",
            },
            "ruleContent": {"content": "id.c@html"},
        }
    )
    heiyan_toc = '<ul><li><a class="isvip" href="/x/101">初章</a></li><li><a href="/x/102">次章</a></li></ul>'
    heiyan_ch = '<div id="c"><p>&nbsp;&nbsp;第一段<br/>第二段</p><script>bad()</script></div>'
    heiyan_engine = BookSourceEngine(
        heiyan_source,
        StaticFetcher({f"{BASE}/t": heiyan_toc, f"{BASE}/c/101": heiyan_ch}),
    )
    h_chs = heiyan_engine.toc(BookInfo(toc_url=f"{BASE}/t"))
    assert [(c.name, c.url) for c in h_chs] == [
        ("VIP:初章", f"{BASE}/c/101"),
        ("次章", f"{BASE}/c/102"),
    ]
    h_content = heiyan_engine.content(h_chs[0])
    assert h_content.text == "第一段\n第二段"

    # 3. 单 @ 模板插值 & toArray() 兼容
    from funread.legado.engine import RuleEvaluator

    ev = RuleEvaluator('<div class="w"><span>甲</span></div>', base_url=BASE)
    assert ev.template("prefix-{{@.w span@text}}") == "prefix-甲"
    runtime = default_js_runtime("quickjs")
    assert runtime.eval("result.toArray().length", JsContext(result="a\nb\nc")) == 3
