"""书源四段流程：搜索 → 详情 → 目录 → 正文。

与 `funread-app`（`BookList.kt` / `BookInfo.kt` / `BookChapterList.kt` / `BookContent.kt`）对齐：
- **列表前缀 `-`/`+`**：`-` 倒序，`+` 剥离前缀。
- **搜索直跳详情兜底**：匹配 `bookUrlPattern` 或列表为空时自动按 `ruleBookInfo` 解析。
- **目录完整语义**：支持 `preUpdateJs`、`isVolume`、`formatJs`、单页链式/多页列表 `nextTocUrl`、
  以及笔趣阁类「顶部最新章节 + 下方正文卷」逆向去重（`reverse -> distinctBy(url) -> reverse`）。
- **正文完整语义**：支持 `ruleContent.title` 覆盖、`next_chapter_url` 跨章翻页截断、
  多页 `nextContentUrl`、JS 形态 `replaceRegex`、以及正文首行重复章节标题智能去重。
"""

import html as html_lib
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .errors import RuleEmptyError, WebViewNotSupportedError
from .evaluator import RuleEvaluator, join_url
from .fetch import Fetcher, Page, parse_url_options
from .js import JsContext, JsRuntime
from .lexer import parse_replace_regex
from .models import BookInfo, Chapter, ChapterContent, SearchBook
from .runtime import engine_js_runtime
from .source import SourceSpec
from .variables import VariableScope

MAX_TOC_PAGES = 50
MAX_CONTENT_PAGES = 10

_TITLE_NORM_RE = re.compile(r"[\s\u3000：:、,，.。!！?？\-—_()（）\[\]【】《》「」『』]+")


def parse_rule_prefix(rule: Optional[str]) -> Tuple[str, bool]:
    """对齐 funread-app `WebBookRuleUtils.parseRulePrefix`：
    前导 `-` 表示倒序，前导 `+` 直接剥离，其余原样返回。
    """
    text = (rule or "").strip()
    if text.startswith("-"):
        return text[1:].strip(), True
    if text.startswith("+"):
        return text[1:].strip(), False
    return text, False


class BookSourceEngine:
    """一个书源的四段流程。一个实例对应一个源，持有源级变量作用域。"""

    def __init__(
        self,
        source: SourceSpec,
        fetcher: Fetcher,
        *,
        js: Optional[JsRuntime] = None,
        allow_web_view: bool = False,
    ):
        self.source = source
        self.fetcher = fetcher
        self.js = js or engine_js_runtime(fetcher, source.base_url)
        self.allow_web_view = allow_web_view
        self.variables = VariableScope()

    def _source_context(self, extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        ctx: Dict[str, Any] = {
            "source": {
                "key": self.source.url,
                "name": self.source.name,
                "variables": self.source.variables,
            },
            "js_lib": self.source.js_lib,
        }
        if extra:
            ctx.update(extra)
        return ctx

    # ------------------------------------------------------------------ 抓取

    def _fetch(
        self,
        raw_url: str,
        *,
        context: Optional[Dict[str, Any]] = None,
        base: str = "",
        variables: Optional[Dict[str, str]] = None,
    ) -> Page:
        scope = self._evaluator(
            "",
            base_url=base or self.source.base_url,
            context=context,
            variables=self.variables.child(variables or {}),
        )
        request = parse_url_options(raw_url, default_headers=self.source.header)
        request.url = scope.template(request.url)
        if request.body:
            request.body = scope.template(request.body)

        if request.web_view and not self.allow_web_view:
            raise WebViewNotSupportedError(
                "该规则要求 WebView 渲染，当前阶段不支持",
                rule=raw_url,
                source_url=self.source.url,
            )

        request.url = self.source.absolute(request.url) if not base else join_url(base, request.url)
        return self.fetcher.fetch(request)

    def _evaluator(
        self,
        content,
        *,
        base_url: str,
        context: Optional[Dict[str, Any]] = None,
        variables: Optional[VariableScope] = None,
    ) -> RuleEvaluator:
        return RuleEvaluator(
            content,
            base_url=base_url,
            js=self.js,
            context=self._source_context(context),
            variables=variables if variables is not None else self.variables.child(),
        )

    # ------------------------------------------------------------------ 搜索

    def search(self, keyword: str, page: int = 1) -> List[SearchBook]:
        """关键词搜索。支持直跳详情页兜底、`-` 倒序与 `bookUrl` 去重。"""
        if not self.source.search_url.strip():
            raise RuleEmptyError("该源没有 searchUrl", source_url=self.source.url)
        context = {"key": keyword, "page": page}
        results: List[SearchBook] = []
        for raw_url in self.source.search_urls:
            page_obj = self._fetch(raw_url, context=context)
            results.extend(self._parse_book_list(page_obj, "ruleSearch", context, is_search=True))
            if results:
                break
        return results

    def explore(self, raw_url: str, page: int = 1) -> List[SearchBook]:
        """发现页。规则组是 `ruleExplore`，缺省回落到 `ruleSearch`。"""
        context = {"key": "", "page": page}
        page_obj = self._fetch(raw_url, context=context)
        group = "ruleExplore" if self.source.has_rule("ruleExplore", "bookList") else "ruleSearch"
        return self._parse_book_list(page_obj, group, context, is_search=False)

    def _parse_detail_as_search_book(
        self, page: Page, context: Dict[str, Any]
    ) -> Optional[SearchBook]:
        """搜索直接重定向到详情页时，复用 `ruleBookInfo` 产出单条 SearchBook。"""
        rules = self.source.group_rules("ruleBookInfo")
        if not rules:
            return None
        scope = self._evaluator(
            page.text,
            base_url=page.url,
            context={**context, "src": page.text},
        )
        narrowed = scope.scope(rules.get("init", ""))
        if narrowed is not None:
            scope = narrowed
        name = scope.string(rules.get("name"))
        if not name.strip():
            return None
        return SearchBook(
            name=name,
            author=scope.string(rules.get("author")),
            book_url=page.url,
            kind=scope.string(rules.get("kind")),
            word_count=scope.string(rules.get("wordCount")),
            last_chapter=scope.string(rules.get("lastChapter")),
            intro=scope.string(rules.get("intro")),
            cover_url=scope.url(rules.get("coverUrl")),
            source_url=self.source.url,
            source_name=self.source.name,
            variables=scope.variables.snapshot(),
        )

    def _parse_book_list(
        self,
        page: Page,
        group: str,
        context: Dict[str, Any],
        *,
        is_search: bool = False,
    ) -> List[SearchBook]:
        # 对齐 BookList.kt：搜索命中 bookUrlPattern 直接按详情页解析
        if is_search and self.source.book_url_pattern:
            try:
                if re.fullmatch(self.source.book_url_pattern, page.url):
                    direct = self._parse_detail_as_search_book(page, context)
                    return [direct] if direct is not None else []
            except re.error:
                pass

        scope = self._evaluator(
            page.text,
            base_url=page.url,
            context={**context, "src": page.text},
        )
        raw_list_rule = self.source.rule(group, "bookList")
        list_rule, reverse = parse_rule_prefix(raw_list_rule)
        rows = scope.rows(list_rule) if list_rule else [scope]

        books: List[SearchBook] = []
        seen_urls: set[str] = set()
        for row in rows:
            # 对齐 BookList.kt：先提取 name/author/kind/... 并写入 book 上下文，最后再求值 bookUrl，
            # 否则像 `bookUrl: "...?resourceId={{book.kind}}"` 这种依赖先前字段的源会拿到空串。
            book_ctx: Dict[str, Any] = {
                "origin": self.source.url,
                "originName": self.source.name,
                "variables": {},
            }
            row._context = {**row._context, "book": book_ctx}
            name = row.string(self.source.rule(group, "name"))
            book_ctx["name"] = name
            author = row.string(self.source.rule(group, "author"))
            book_ctx["author"] = author
            kind = row.string(self.source.rule(group, "kind"))
            book_ctx["kind"] = kind
            word_count = row.string(self.source.rule(group, "wordCount"))
            book_ctx["wordCount"] = word_count
            last_chapter = row.string(self.source.rule(group, "lastChapter"))
            book_ctx["lastChapter"] = last_chapter
            intro = row.string(self.source.rule(group, "intro"))
            book_ctx["intro"] = intro
            cover_url = row.url(self.source.rule(group, "coverUrl"))
            book_ctx["coverUrl"] = cover_url
            book_url = row.url(self.source.rule(group, "bookUrl"))
            book_ctx["bookUrl"] = book_url

            book = SearchBook(
                name=name,
                author=author,
                book_url=book_url,
                kind=kind,
                word_count=word_count,
                last_chapter=last_chapter,
                intro=intro,
                cover_url=cover_url,
                source_url=self.source.url,
                source_name=self.source.name,
                variables=row.variables.local(),
            )
            if book.is_usable and book.book_url not in seen_urls:
                seen_urls.add(book.book_url)
                books.append(book)

        if not books and is_search and not self.source.book_url_pattern:
            direct = self._parse_detail_as_search_book(page, context)
            if direct is not None:
                return [direct]

        if reverse:
            books.reverse()
        return books

    # ------------------------------------------------------------------ 详情

    def book_info(self, book: SearchBook) -> BookInfo:
        """书籍详情。"""
        info = BookInfo(
            name=book.name,
            author=book.author,
            book_url=book.book_url,
            toc_url=book.book_url,
            kind=book.kind,
            word_count=book.word_count,
            last_chapter=book.last_chapter,
            intro=book.intro,
            cover_url=book.cover_url,
            source_url=self.source.url,
            source_name=self.source.name,
            variables=dict(book.variables),
        )
        rules = self.source.group_rules("ruleBookInfo")
        if not rules:
            return info

        page = self._fetch(book.book_url, base=self.source.base_url, variables=book.variables)
        book_ctx = {
            "name": info.name,
            "author": info.author,
            "bookUrl": info.book_url,
            "tocUrl": info.toc_url,
            "kind": info.kind,
            "wordCount": info.word_count,
            "lastChapter": info.last_chapter,
            "intro": info.intro,
            "coverUrl": info.cover_url,
            "origin": self.source.url,
            "originName": self.source.name,
            "variables": info.variables,
        }
        scope = self._evaluator(
            page.text,
            base_url=page.url,
            context={"book": book_ctx, "src": page.text},
            variables=self.variables.child(book.variables),
        )

        narrowed = scope.scope(rules.get("init", ""))
        if narrowed is not None:
            scope = narrowed

        info.name = scope.string(rules.get("name"), default=info.name)
        book_ctx["name"] = info.name
        info.author = scope.string(rules.get("author"), default=info.author)
        book_ctx["author"] = info.author
        info.kind = scope.string(rules.get("kind"), default=info.kind)
        book_ctx["kind"] = info.kind
        info.word_count = scope.string(rules.get("wordCount"), default=info.word_count)
        book_ctx["wordCount"] = info.word_count
        info.last_chapter = scope.string(rules.get("lastChapter"), default=info.last_chapter)
        book_ctx["lastChapter"] = info.last_chapter
        info.intro = scope.string(rules.get("intro"), default=info.intro)
        book_ctx["intro"] = info.intro
        info.cover_url = scope.url(rules.get("coverUrl")) or info.cover_url
        book_ctx["coverUrl"] = info.cover_url
        info.can_rename = scope.flag(rules.get("canReName"))
        info.toc_url = scope.url(rules.get("tocUrl")) or page.url
        book_ctx["tocUrl"] = info.toc_url
        info.variables = scope.variables.snapshot()
        return info

    # ------------------------------------------------------------------ 目录

    def _parse_toc_page(
        self,
        page: Page,
        rules: Dict[str, str],
        list_rule: str,
        info: BookInfo,
        *,
        get_next_urls: bool = True,
        run_pre_update_js: bool = False,
    ) -> Tuple[List[Chapter], List[str]]:
        book_ctx = {
            "name": info.name,
            "author": info.author,
            "bookUrl": info.book_url,
            "tocUrl": info.toc_url,
            "kind": info.kind,
            "wordCount": info.word_count,
            "lastChapter": info.last_chapter,
            "intro": info.intro,
            "coverUrl": info.cover_url,
            "origin": self.source.url,
            "originName": self.source.name,
            "variables": info.variables,
        }
        scope = self._evaluator(
            page.text,
            base_url=page.url,
            context={"book": book_ctx, "src": page.text},
            variables=self.variables.child(info.variables),
        )
        if run_pre_update_js:
            pre_js = (rules.get("preUpdateJs") or "").strip()
            if pre_js:
                self._eval_standalone_js(
                    pre_js,
                    base_url=page.url,
                    result=page.text,
                    src=page.text,
                    variables=scope.variables,
                    book=book_ctx,
                )

        rows = scope.rows(list_rule)
        next_urls: List[str] = []
        next_rule = (rules.get("nextTocUrl") or "").strip()
        if get_next_urls and next_rule:
            for item in scope.urls(next_rule):
                if item and item != page.url and item not in next_urls:
                    next_urls.append(item)

        format_js = (rules.get("formatJs") or "").strip()
        chapters: List[Chapter] = []
        for idx, row in enumerate(rows):
            name = row.string(rules.get("chapterName"))
            if not name.strip():
                continue
            is_volume = row.flag(rules.get("isVolume"))
            url = row.url(rules.get("chapterUrl"))
            if not url:
                url = f"{name}{idx}" if is_volume else page.url
            if format_js:
                formatted = self._eval_standalone_js(
                    format_js,
                    base_url=page.url,
                    result=name,
                    title=name,
                    variables=row.variables,
                    book=book_ctx,
                    chapter={"index": idx, "title": name, "url": url, "isVolume": is_volume},
                )
                if formatted is not None and str(formatted).strip():
                    name = str(formatted).strip()
            chapters.append(
                Chapter(
                    index=idx,
                    name=name,
                    url=url,
                    update_time=row.string(rules.get("updateTime")),
                    is_vip=row.flag(rules.get("isVip")),
                    is_pay=row.flag(rules.get("isPay")),
                    is_volume=is_volume,
                    variables=row.variables.local(),
                )
            )
        return chapters, next_urls

    def toc(self, info: BookInfo) -> List[Chapter]:
        """章节目录：对齐 `BookChapterList.kt`（`-` 倒序、`isVolume`、`preUpdateJs`、`formatJs`、
        多页列表/链式 `nextTocUrl`、逆向去重与重编号）。
        """
        rules = self.source.group_rules("ruleToc")
        raw_list_rule = rules.get("chapterList", "")
        list_rule, reverse = parse_rule_prefix(raw_list_rule)
        if not list_rule:
            raise RuleEmptyError("该源没有 ruleToc.chapterList", source_url=self.source.url)

        first_url = info.toc_url or info.book_url
        if not first_url:
            return []

        seen: set[str] = {first_url}
        first_page = self._fetch(first_url, base=self.source.base_url, variables=info.variables)
        seen.add(first_page.url)
        chapters, next_urls = self._parse_toc_page(
            first_page,
            rules,
            list_rule,
            info,
            get_next_urls=True,
            run_pre_update_js=True,
        )

        if chapters:
            if len(next_urls) == 1:
                # 单一「下一页」链接：链式顺序翻页（上限 MAX_TOC_PAGES）
                next_url = next_urls[0]
                pages_fetched = 1
                while next_url and next_url not in seen and pages_fetched < MAX_TOC_PAGES:
                    seen.add(next_url)
                    pages_fetched += 1
                    page = self._fetch(
                        next_url, base=self.source.base_url, variables=info.variables
                    )
                    seen.add(page.url)
                    page_chapters, page_next = self._parse_toc_page(
                        page, rules, list_rule, info, get_next_urls=True
                    )
                    if not page_chapters:
                        break
                    chapters.extend(page_chapters)
                    next_url = page_next[0] if page_next else ""
            elif len(next_urls) > 1:
                # 首页直接列出全部后续分卷/分页 URL（对齐 BookChapterList.kt else 分支）
                pages_fetched = 1
                for extra_url in next_urls:
                    if not extra_url or extra_url in seen or pages_fetched >= MAX_TOC_PAGES:
                        continue
                    seen.add(extra_url)
                    pages_fetched += 1
                    page = self._fetch(
                        extra_url, base=self.source.base_url, variables=info.variables
                    )
                    seen.add(page.url)
                    page_chapters, _ = self._parse_toc_page(
                        page, rules, list_rule, info, get_next_urls=False
                    )
                    chapters.extend(page_chapters)

        return _finalize_chapters(chapters, reverse=reverse)

    # ------------------------------------------------------------------ 正文

    def content(
        self,
        chapter: Chapter,
        *,
        info: Optional[BookInfo] = None,
        next_chapter_url: str = "",
    ) -> ChapterContent:
        """章节正文：对齐 `BookContent.kt`（卷标短路、`title` 覆盖、`next_chapter_url` 跨章截断、
        多页 `nextContentUrl`、JS/正则 `replaceRegex`、首行重复标题去重）。
        """
        if chapter.is_volume:
            return ChapterContent(text="", title=chapter.name, url=chapter.url)

        rules = self.source.group_rules("ruleContent")
        content_rule = rules.get("content", "")
        if not content_rule.strip():
            raise RuleEmptyError("该源没有 ruleContent.content", source_url=self.source.url)

        inherited = dict(info.variables) if info else {}
        inherited.update(chapter.variables)
        book_ctx = (
            {
                "name": info.name,
                "author": info.author,
                "bookUrl": info.book_url,
                "tocUrl": info.toc_url,
                "kind": info.kind,
                "wordCount": info.word_count,
                "lastChapter": info.last_chapter,
                "intro": info.intro,
                "coverUrl": info.cover_url,
                "origin": self.source.url,
                "originName": self.source.name,
                "variables": inherited,
            }
            if info
            else {"variables": inherited}
        )
        chapter_ctx = {
            "index": chapter.index,
            "title": chapter.name,
            "url": chapter.url,
            "isVolume": chapter.is_volume,
        }

        title = chapter.name
        pages: List[str] = []
        first_url = chapter.url
        if not first_url:
            return ChapterContent(text="", title=title, url="")

        seen: set[str] = {first_url}
        first_page = self._fetch(first_url, base=self.source.base_url, variables=inherited)
        seen.add(first_page.url)
        norm_next_chapter = join_url(first_page.url, next_chapter_url) if next_chapter_url else ""

        first_scope = self._evaluator(
            first_page.text,
            base_url=first_page.url,
            context={
                "title": title,
                "src": first_page.text,
                "book": book_ctx,
                "chapter": chapter_ctx,
                "next_chapter_url": norm_next_chapter,
            },
            variables=self.variables.child(inherited),
        )

        # 对齐 BookContent.kt：ruleContent.title 覆盖章节名
        title_rule = (rules.get("title") or "").strip()
        if title_rule:
            extracted_title = first_scope.string(title_rule).strip()
            if extracted_title:
                title = extracted_title
                chapter_ctx["title"] = title

        first_text = first_scope.string(content_rule)
        if first_text.strip():
            pages.append(first_text)

        next_rule = (rules.get("nextContentUrl") or "").strip()
        next_urls = (
            [u for u in first_scope.urls(next_rule) if u and u not in seen] if next_rule else []
        )
        last_next = next_urls[0] if next_urls else ""

        if len(next_urls) == 1:
            next_url = next_urls[0]
            pages_fetched = 1
            while next_url and next_url not in seen and pages_fetched < MAX_CONTENT_PAGES:
                if norm_next_chapter and join_url(first_page.url, next_url) == norm_next_chapter:
                    break
                seen.add(next_url)
                pages_fetched += 1
                page = self._fetch(next_url, base=self.source.base_url, variables=inherited)
                seen.add(page.url)
                scope = self._evaluator(
                    page.text,
                    base_url=page.url,
                    context={
                        "title": title,
                        "src": page.text,
                        "book": book_ctx,
                        "chapter": chapter_ctx,
                        "next_chapter_url": norm_next_chapter,
                    },
                    variables=self.variables.child(inherited),
                )
                text = scope.string(content_rule)
                if text.strip():
                    pages.append(text)
                page_next = scope.urls(next_rule) if next_rule else []
                next_url = page_next[0] if page_next else ""
                last_next = next_url
        elif len(next_urls) > 1:
            pages_fetched = 1
            for extra_url in next_urls:
                if not extra_url or extra_url in seen or pages_fetched >= MAX_CONTENT_PAGES:
                    continue
                if norm_next_chapter and join_url(first_page.url, extra_url) == norm_next_chapter:
                    continue
                seen.add(extra_url)
                pages_fetched += 1
                page = self._fetch(extra_url, base=self.source.base_url, variables=inherited)
                seen.add(page.url)
                scope = self._evaluator(
                    page.text,
                    base_url=page.url,
                    context={
                        "title": title,
                        "src": page.text,
                        "book": book_ctx,
                        "chapter": chapter_ctx,
                        "next_chapter_url": norm_next_chapter,
                    },
                    variables=self.variables.child(inherited),
                )
                text = scope.string(content_rule)
                if text.strip():
                    pages.append(text)

        body = "\n".join(pages)
        body = _format_html_content(body)
        replace_rule = (rules.get("replaceRegex") or "").strip()
        if replace_rule:
            if replace_rule.startswith("@js:") or "<js>" in replace_rule.lower():
                replaced = self._eval_standalone_js(
                    replace_rule,
                    base_url=first_page.url,
                    result=body,
                    title=title,
                    variables=first_scope.variables,
                    book=book_ctx,
                    chapter=chapter_ctx,
                    next_chapter_url=norm_next_chapter,
                )
                if replaced is not None:
                    body = str(replaced)
            else:
                for spec in parse_replace_regex(replace_rule):
                    body = spec.apply(body)

        cleaned = _tidy_content(body)
        cleaned = _strip_duplicate_title(cleaned, title)
        return ChapterContent(
            text=cleaned,
            title=title,
            url=chapter.url,
            pages=pages,
            next_url=last_next,
        )

    def _eval_standalone_js(
        self,
        rule: str,
        *,
        base_url: str,
        result: Any,
        variables: VariableScope,
        title: str = "",
        src: str = "",
        book: Optional[Dict[str, Any]] = None,
        chapter: Optional[Dict[str, Any]] = None,
        next_chapter_url: str = "",
    ) -> Any:
        script = rule.strip()
        if script.startswith("@js:"):
            script = script[4:].strip()
        elif "<js>" in script.lower():
            match = re.search(r"<js>(.*?)</js>", script, flags=re.IGNORECASE | re.DOTALL)
            if match:
                script = match.group(1).strip()
        if not script:
            return result
        ctx = JsContext(
            base_url=base_url,
            result=result,
            variables=variables,
            book=book,
            chapter=chapter,
            source={
                "key": self.source.url,
                "name": self.source.name,
                "variables": self.source.variables,
            },
            title=title,
            src=src,
            js_lib=self.source.js_lib,
            next_chapter_url=next_chapter_url,
        )
        return self.js.eval(script, ctx)


def _finalize_chapters(chapters: List[Chapter], *, reverse: bool) -> List[Chapter]:
    """对齐 `BookChapterList.kt`：
    - 正序目录（`reverse=False`）：逆序去重再反转，保留正文卷里最后一次出现的位置
      （自然剔除笔趣阁等站点顶部的「最新 12 章」重复预览区）。
    - 倒序目录（`reverse=True`，规则以 `-` 开头）：保留首次出现再反转为正序。
    - 最终统一从 0 重编号 `chapter.index`。
    """
    if not chapters:
        return []
    ordered = list(chapters)
    if not reverse:
        ordered.reverse()
    deduped: List[Chapter] = []
    seen_urls: set[str] = set()
    for ch in ordered:
        if ch.url in seen_urls:
            continue
        seen_urls.add(ch.url)
        deduped.append(ch)
    deduped.reverse()
    for idx, ch in enumerate(deduped):
        ch.index = idx
    return deduped


def _strip_duplicate_title(text: str, title: str) -> str:
    """若正文首行与章节标题一致（忽略空白与常见标点），去掉重复首行。"""
    if not text or not title:
        return text
    lines = text.split("\n")
    if len(lines) < 2:
        return text
    norm_title = _TITLE_NORM_RE.sub("", title).lower()
    norm_first = _TITLE_NORM_RE.sub("", lines[0]).lower()
    if norm_title and norm_first == norm_title:
        rest = "\n".join(lines[1:]).lstrip("\n")
        return rest if rest else text
    return text


_HTML_SCRIPT_STYLE_RE = re.compile(
    r"<(script|style)\b[^>]*>.*?</\1>", flags=re.IGNORECASE | re.DOTALL
)
_HTML_BLOCK_BREAK_RE = re.compile(
    r"</?(?:br|p|div|li|tr|h[1-6]|blockquote|section|article)\b[^>]*>",
    flags=re.IGNORECASE,
)
_HTML_TAG_RE = re.compile(r"</?[a-zA-Z][^>]*>")


def _format_html_content(text: str) -> str:
    """对齐 funread-app `HtmlFormatter`：把 `@html` 规则取出的正文 HTML 转为干净纯文本段落。

    若正文不含 HTML 标签/常见实体，则原样返回（不伤及纯文本里的 `<`/`>` 符号）。
    """
    if not text:
        return ""
    if "<" in text and _HTML_TAG_RE.search(text):
        cleaned = _HTML_SCRIPT_STYLE_RE.sub("", text)
        cleaned = _HTML_BLOCK_BREAK_RE.sub("\n", cleaned)
        cleaned = _HTML_TAG_RE.sub("", cleaned)
    else:
        cleaned = text
    if "&" in cleaned:
        cleaned = html_lib.unescape(cleaned)
    return cleaned.replace("\xa0", " ")


def _tidy_content(text: str) -> str:
    """正文排版：清掉零宽字符与行首尾空白、压掉连续空行，保留段落分隔。"""
    cleaned = (text or "").replace("\ufeff", "").replace("\u200b", "")
    lines = [line.strip() for line in cleaned.splitlines()]
    out: List[str] = []
    for line in lines:
        if not line and (not out or not out[-1]):
            continue
        out.append(line)
    while out and not out[-1]:
        out.pop()
    return "\n".join(out)


def pick_best(books: Sequence[SearchBook], name: str, author: str = "") -> Optional[SearchBook]:
    """从搜索结果里挑最匹配的一本（书名完全相同优先，再比作者）。"""
    target_name = (name or "").strip()
    target_author = (author or "").strip()
    best: Optional[SearchBook] = None
    best_score = -1
    for book in books:
        score = 0
        if book.name.strip() == target_name:
            score += 2
        elif target_name and target_name in book.name:
            score += 1
        if target_author and target_author == book.author.strip():
            score += 2
        elif target_author and target_author in book.author:
            score += 1
        if score > best_score:
            best_score = score
            best = book
    return best


__all__ = [
    "BookSourceEngine",
    "MAX_CONTENT_PAGES",
    "MAX_TOC_PAGES",
    "parse_rule_prefix",
    "pick_best",
]
