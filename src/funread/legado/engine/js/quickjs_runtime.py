"""基于 quickjs 的 JS 规则求值（常驻子进程池 + 对齐 funread-app `JsExtensions` + `jsLib` + 对称加解密）。

## 为什么用常驻子进程池而不是每次 `spawn`

一本长篇小说目录往往有 1,000–3,000 章；如果 `ruleToc.chapterUrl` 或 `chapterName` 带 JS，
每次求值都 `multiprocessing.spawn` 一个新 Python 进程需要 150–250ms，一本书的目录要跑
5–10 分钟（必然超时）。

改为**常驻子进程池**：子进程只启动并 `import quickjs` 一次，每次求值在子进程里新建一个
干净的 `quickjs.Context()`（耗时 < 0.1ms，全局变量 100% 隔离不串台）。只有脚本真的死循环
触发墙钟超时或异常崩溃时，才终止并丢弃该 worker，下次调用自动拉起新 worker。
"""

from __future__ import annotations

import atexit
import json
import multiprocessing
import queue
import threading
import time
from typing import Any, Callable, Dict, Optional

from farlog import getLogger

from ..errors import JsNotSupportedError
from ..fetch import Page, Request
from .base import JsContext
from .host import HostApi

logger = getLogger("funread")

DEFAULT_MEMORY_LIMIT = 64 * 1024 * 1024
DEFAULT_STACK_SIZE = 1024 * 1024
DEFAULT_EXECUTION_TIMEOUT = 5.0
DEFAULT_SPAWN_TIMEOUT = 8.0
_MAX_WORKERS = 8

_BOOTSTRAP = """
// Legado Rhino/Java 常见兼容方法：书源常对列表/字符串调 .toArray() 或 .size()
if (!Array.prototype.toArray) { Array.prototype.toArray = function () { return this; }; }
if (!Array.prototype.size) { Array.prototype.size = function () { return this.length; }; }
if (!String.prototype.toArray) { String.prototype.toArray = function () { return this ? this.split("\\n") : []; }; }
function __wrapResponse(rawJson) {
    var data = {};
    try { data = JSON.parse(rawJson || "{}"); } catch (_e) { data = {}; }
    return {
        body: function () { return data.body || ""; },
        url: function () { return data.url || ""; },
        code: function () { return data.code || 0; },
        headers: function () { return data.headers || {}; },
        raw: data
    };
}
function __serializeArg(val) {
    if (val === undefined || val === null) return "";
    if (typeof val === "string") return val;
    try { return JSON.stringify(val); } catch (_e) { return String(val); }
}
var java = {
    md5Encode: __md5Encode,
    md5Encode16: __md5Encode16,
    digestHex: __digestHex,
    digestBase64Str: __digestBase64Str,
    HMacHex: __hmacHex,
    HMacBase64: __hmacBase64,
    base64Encode: __base64Encode,
    base64Decode: __base64Decode,
    base64DecodeToByteArray: __base64DecodeToByteArray,
    encodeURI: __encodeURI,
    decodeURI: __decodeURI,
    hexEncodeToString: __hexEncodeToString,
    hexDecodeToString: __hexDecodeToString,
    strToBytes: __strToBytes,
    bytesToStr: __bytesToStr,
    createSymmetricCrypto: function (transformation, key, iv) {
        var _t = transformation || "AES/ECB/PKCS5Padding";
        var _k = key === undefined || key === null ? "" : key;
        var _iv = iv === undefined || iv === null ? "" : iv;
        return {
            setIv: function (nextIv) { _iv = nextIv === undefined || nextIv === null ? "" : nextIv; return this; },
            encryptBase64: function (data) { return __symEncrypt(_t, _k, _iv, data, "base64"); },
            encryptHex: function (data) { return __symEncrypt(_t, _k, _iv, data, "hex"); },
            decryptStr: function (data) { return __symDecrypt(_t, _k, _iv, data, "auto"); },
            decryptBase64: function (data) { return __symDecrypt(_t, _k, _iv, data, "base64"); },
            decryptHex: function (data) { return __symDecrypt(_t, _k, _iv, data, "hex"); }
        };
    },
    aesDecodeToString: __aesDecodeToString,
    aesBase64DecodeToString: __aesBase64DecodeToString,
    aesEncodeToBase64String: __aesEncodeToBase64,
    aesEncodeToHexString: __aesEncodeToHex,
    get: function (keyOrUrl, headers) {
        if (arguments.length >= 2) {
            return __wrapResponse(__connect(keyOrUrl, __serializeArg(headers)));
        }
        return __get(keyOrUrl);
    },
    put: __put,
    timeFormat: __timeFormat,
    randomUUID: __randomUUID,
    t2s: __t2s,
    s2t: __s2t,
    log: __log,
    toast: __toast,
    longToast: __toast,
    toNumChapter: __toNumChapter,
    ajax: __ajax,
    ajaxAll: function (urls) { return JSON.parse(__ajaxAll(JSON.stringify(urls || []))); },
    connect: function (url, header) { return __wrapResponse(__connect(url, __serializeArg(header))); },
    post: function (url, body, headers) { return __wrapResponse(__httpPost(url, body === undefined || body === null ? "" : String(body), __serializeArg(headers))); },
    head: function (url, headers) { return __wrapResponse(__httpHead(url, __serializeArg(headers))); },
    setContent: __setContent,
    getString: function (rule, html) { return arguments.length >= 2 ? __getString(rule, html) : __getString(rule, null); },
    getStringList: function (rule, html) { return JSON.parse(arguments.length >= 2 ? __getElements(rule, html) : __getElements(rule, null)); },
    getElements: function (rule, html) { return JSON.parse(arguments.length >= 2 ? __getElements(rule, html) : __getElements(rule, null)); },
    getElement: function (rule, html) { return arguments.length >= 2 ? __getElement(rule, html) : __getElement(rule, null); }
};
var source = {
    getKey: __sourceGetKey,
    getVariable: __sourceGetVariable,
    setVariable: __sourceSetVariable,
    getLoginInfoMap: function () { return {}; },
    getLoginHeader: function () { return null; }
};
var cookie = {
    getKey: __cookieGetKey,
    getCookie: __cookieGetKey,
    removeCookie: __cookieRemoveCookie
};
var cache = {
    get: __get,
    put: __put,
    getFile: function () { return null; }
};
var book = {
    putVariable: __bookPutVariable,
    getVariable: __bookGetVariable
};
var chapter = {};
"""


def _worker_loop(conn) -> None:
    """常驻子进程主循环：import quickjs 一次，每次求值新建隔离的 Context。"""
    try:
        import quickjs
    except Exception as exc:  # pragma: no cover
        try:
            conn.send(("boot_error", f"{type(exc).__name__}: {exc}"))
        finally:
            conn.close()
        return

    try:
        conn.send(("boot_ok", None))
        while True:
            try:
                job = conn.recv()
            except EOFError:
                break
            if job is None or job[0] == "shutdown":
                break
            (
                _,
                script,
                values,
                book_json,
                chapter_json,
                bindings,
                memory_limit,
                stack_size,
                js_lib,
            ) = job
            try:
                ctx = quickjs.Context()
                ctx.set_memory_limit(memory_limit)
                ctx.set_max_stack_size(stack_size)

                def invoke(name: str, *args: Any) -> Any:
                    conn.send(("call", name, args))
                    return conn.recv()[1]

                for name in bindings:
                    ctx.add_callable(name, lambda *args, _name=name: invoke(_name, *args))
                ctx.eval(_BOOTSTRAP)
                for name, value in values.items():
                    ctx.set(name, value)
                if book_json:
                    ctx.set("__bookJson", book_json)
                    ctx.eval(
                        "(function () { try { "
                        "var _b = JSON.parse(__bookJson); "
                        "for (var _k in _b) { if (_k !== 'variables') book[_k] = _b[_k]; } "
                        "} catch (_e) {} })();"
                    )
                if chapter_json:
                    ctx.set("__chapterJson", chapter_json)
                    ctx.eval(
                        "(function () { try { "
                        "var _c = JSON.parse(__chapterJson); "
                        "for (var _k in _c) { chapter[_k] = _c[_k]; } "
                        "} catch (_e) {} })();"
                    )
                ctx.eval(
                    "var $ = (function () { try { "
                    "var _p = typeof result === 'string' && result.trim() ? JSON.parse(result) : null; "
                    "return (_p && typeof _p === 'object') ? _p : {}; "
                    "} catch (_e) { return {}; } })();"
                )
                lib_body = (js_lib or "").strip()
                if lib_body and not (lib_body.startswith("{") and lib_body.endswith("}")):
                    ctx.eval(lib_body)
                result = _eval_script(ctx, script)
                if isinstance(result, quickjs.Object):
                    result = json.loads(result.json())
                conn.send(("result", result))
            except Exception as exc:
                conn.send(("error", f"{type(exc).__name__}: {exc}"))
    finally:
        try:
            conn.close()
        except Exception:
            pass


class _PersistentJsWorker:
    """持有一条常驻 quickjs 子进程及其管道。"""

    def __init__(self, spawn_timeout: float = DEFAULT_SPAWN_TIMEOUT) -> None:
        ctx = multiprocessing.get_context("spawn")
        self.parent, child = ctx.Pipe()
        self.process = ctx.Process(target=_worker_loop, args=(child,), daemon=True)
        self.process.start()
        child.close()
        if not self.parent.poll(spawn_timeout):
            self.close()
            raise TimeoutError(f"JS 子进程启动超过 {spawn_timeout:g} 秒")
        msg = self.parent.recv()
        if msg[0] != "boot_ok":
            self.close()
            raise RuntimeError(msg[1])

    @property
    def alive(self) -> bool:
        return self.process.is_alive()

    def close(self) -> None:
        try:
            if self.process.is_alive():
                try:
                    self.parent.send(("shutdown",))
                except Exception:
                    pass
                self.process.join(timeout=0.3)
            if self.process.is_alive():
                self.process.terminate()
                self.process.join(timeout=0.5)
            if self.process.is_alive():
                self.process.kill()
                self.process.join(timeout=0.5)
        finally:
            try:
                self.parent.close()
            except Exception:
                pass


class _WorkerPool:
    def __init__(self, max_workers: int = _MAX_WORKERS) -> None:
        self._slots = threading.BoundedSemaphore(max_workers)
        self._idle: queue.LifoQueue[_PersistentJsWorker] = queue.LifoQueue()
        self._all_lock = threading.Lock()
        self._all: set[_PersistentJsWorker] = set()

    def acquire(self, spawn_timeout: float) -> _PersistentJsWorker:
        self._slots.acquire()
        try:
            while True:
                try:
                    worker = self._idle.get_nowait()
                except queue.Empty:
                    break
                if worker.alive:
                    return worker
                self._discard(worker)
            worker = _PersistentJsWorker(spawn_timeout=spawn_timeout)
            with self._all_lock:
                self._all.add(worker)
            return worker
        except Exception:
            self._slots.release()
            raise

    def release(self, worker: _PersistentJsWorker, *, healthy: bool) -> None:
        try:
            if healthy and worker.alive:
                self._idle.put(worker)
            else:
                self._discard(worker)
        finally:
            self._slots.release()

    def _discard(self, worker: _PersistentJsWorker) -> None:
        with self._all_lock:
            self._all.discard(worker)
        worker.close()

    def shutdown(self) -> None:
        with self._all_lock:
            workers = list(self._all)
            self._all.clear()
        for worker in workers:
            worker.close()


_POOL = _WorkerPool(_MAX_WORKERS)
atexit.register(_POOL.shutdown)


class QuickJsRuntime:
    """用 quickjs 常驻子进程池执行 Legado 的 JS 规则。"""

    name = "quickjs"

    def __init__(
        self,
        *,
        fetcher: Any = None,
        select: Optional[Callable[[str, str, bool], Any]] = None,
        memory_limit: int = DEFAULT_MEMORY_LIMIT,
        stack_size: int = DEFAULT_STACK_SIZE,
        timeout: float = DEFAULT_EXECUTION_TIMEOUT,
    ):
        self._fetcher = fetcher
        self._select = select
        self._memory_limit = memory_limit
        self._stack_size = stack_size
        self._timeout = timeout

    def available(self) -> bool:
        try:
            import quickjs  # noqa: F401
        except ImportError:
            return False
        return True

    def eval(self, script: str, context: JsContext) -> Any:
        try:
            import quickjs  # noqa: F401
        except ImportError as exc:  # pragma: no cover
            raise JsNotSupportedError(
                "需要 JS 求值但没装 quickjs，装 funread[js] 后启用", rule=script
            ) from exc

        host = self._build_host(context)
        failures: list[str] = []
        bindings = self._bindings(host, failures)
        values: dict[str, Any] = {
            "result": "" if context.result is None else str(context.result),
            "baseUrl": context.base_url or "",
            "src": context.src or "",
            "title": context.title or "",
            "key": context.key or "",
            "page": int(context.page or 1),
            "nextChapterUrl": context.next_chapter_url or "",
        }
        if isinstance(context.chapter, dict):
            values["index"] = int(context.chapter.get("index", 0) or 0)

        book_json = (
            json.dumps(
                {
                    k: v
                    for k, v in context.book.items()
                    if k != "variables" and isinstance(v, (str, int, float, bool))
                },
                ensure_ascii=False,
            )
            if isinstance(context.book, dict)
            else ""
        )
        chapter_json = (
            json.dumps(
                {
                    k: v
                    for k, v in context.chapter.items()
                    if isinstance(v, (str, int, float, bool))
                },
                ensure_ascii=False,
            )
            if isinstance(context.chapter, dict)
            else ""
        )

        worker: Optional[_PersistentJsWorker] = None
        healthy = False
        try:
            worker = _POOL.acquire(spawn_timeout=max(DEFAULT_SPAWN_TIMEOUT, self._timeout))
            worker.parent.send(
                (
                    "eval",
                    script,
                    values,
                    book_json,
                    chapter_json,
                    tuple(bindings),
                    self._memory_limit,
                    self._stack_size,
                    context.js_lib or "",
                )
            )
            deadline = time.monotonic() + self._timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not worker.parent.poll(remaining):
                    raise TimeoutError(f"JS 执行超过 {self._timeout:g} 秒")
                try:
                    message = worker.parent.recv()
                except EOFError as exc:
                    raise RuntimeError("JS 子进程意外退出") from exc
                if message[0] == "call":
                    callback_started = time.monotonic()
                    worker.parent.send(("return", bindings[message[1]](*message[2])))
                    deadline += time.monotonic() - callback_started
                elif message[0] == "error":
                    healthy = True
                    raise RuntimeError(message[1])
                else:
                    healthy = True
                    return message[1]
        except Exception as exc:
            snippet = script.strip()
            if len(snippet) > 120:
                snippet = snippet[:117] + "..."
            hint = ""
            if failures:
                shown = "; ".join(failures[:3])
                more = f"，另有 {len(failures) - 3} 处" if len(failures) > 3 else ""
                hint = f"；**期间宿主调用失败**：{shown}{more}"
            raise JsNotSupportedError(
                f"JS 执行失败：{type(exc).__name__}: {exc}{hint}（规则：{snippet!r}）",
                rule=script,
            ) from exc
        finally:
            if worker is not None:
                _POOL.release(worker, healthy=healthy)

    # ------------------------------------------------------------------ 内部

    def _build_host(self, context: JsContext) -> HostApi:
        source = context.source if isinstance(context.source, dict) else {}
        return HostApi(
            base_url=context.base_url,
            variables=context.variables,
            source_key=str(source.get("key", "") or context.base_url),
            source_variables=source.get("variables") if isinstance(source, dict) else None,
            cookies=source.get("cookies") if isinstance(source, dict) else None,
            book=context.book,
            ajax=self._make_ajax(),
            http_fetch=self._make_http_fetch(),
            select=self._select,
            initial_content=context.src or ("" if context.result is None else str(context.result)),
        )

    def _make_ajax(self) -> Optional[Callable[[str], str]]:
        if self._fetcher is None:
            return None

        def ajax(url: str) -> str:
            return self._fetcher.fetch(Request(url=url)).text

        return ajax

    def _make_http_fetch(self) -> Optional[Callable[[Request], Page]]:
        if self._fetcher is None:
            return None

        def http_fetch(request: Request) -> Page:
            return self._fetcher.fetch(request)

        return http_fetch

    def _bindings(self, host: HostApi, failures: list[str]) -> Dict[str, Callable[..., Any]]:
        bindings: Dict[str, Callable[..., Any]] = {
            "__md5Encode": host.md5_encode,
            "__md5Encode16": host.md5_encode16,
            "__digestHex": host.digest_hex,
            "__digestBase64Str": host.digest_base64_str,
            "__hmacHex": host.hmac_hex,
            "__hmacBase64": host.hmac_base64,
            "__base64Encode": host.base64_encode,
            "__base64Decode": host.base64_decode,
            "__base64DecodeToByteArray": host.base64_decode_to_bytes,
            "__encodeURI": host.encode_uri,
            "__decodeURI": host.decode_uri,
            "__hexEncodeToString": host.hex_encode_to_string,
            "__hexDecodeToString": host.hex_decode_to_string,
            "__strToBytes": host.str_to_bytes,
            "__bytesToStr": host.bytes_to_str,
            "__symEncrypt": host.symmetric_encrypt,
            "__symDecrypt": host.symmetric_decrypt,
            "__aesDecodeToString": host.aes_decode_to_string,
            "__aesBase64DecodeToString": host.aes_base64_decode_to_string,
            "__aesEncodeToBase64": host.aes_encode_to_base64,
            "__aesEncodeToHex": host.aes_encode_to_hex,
            "__get": host.get,
            "__put": host.put,
            "__timeFormat": host.time_format,
            "__randomUUID": host.random_uuid,
            "__t2s": host.t2s,
            "__s2t": host.s2t,
            "__log": host.log,
            "__toast": host.toast,
            "__toNumChapter": host.to_num_chapter,
            "__ajax": host.ajax,
            "__ajaxAll": host.ajax_all,
            "__connect": host.connect,
            "__httpPost": host.http_post,
            "__httpHead": host.http_head,
            "__setContent": host.set_content,
            "__getString": host.get_string,
            "__getElements": host.get_elements,
            "__getElement": host.get_element,
            "__sourceGetKey": host.source_get_key,
            "__sourceGetVariable": host.source_get_variable,
            "__sourceSetVariable": host.source_set_variable,
            "__cookieGetKey": host.cookie_get_key,
            "__cookieRemoveCookie": host.cookie_remove_cookie,
            "__bookPutVariable": host.book_put_variable,
            "__bookGetVariable": host.book_get_variable,
        }
        return {name: _guard(name, func, failures) for name, func in bindings.items()}


def _guard(name: str, func: Callable[..., Any], failures: list[str]) -> Callable[..., Any]:
    short = name.lstrip("_")

    def wrapper(*args: Any) -> Any:
        try:
            return func(*args)
        except Exception as exc:  # noqa: BLE001
            detail = f"{short}: {type(exc).__name__}: {exc}"
            logger.debug("[js] 宿主调用失败 {}", detail)
            failures.append(detail[:200])
            return ""

    return wrapper


def _eval_script(ctx: Any, script: str) -> Any:
    body = script.strip()
    if not body:
        return ""
    try:
        return ctx.eval(body)
    except Exception as exc:
        if "return not in a function" not in str(exc):
            raise
        return ctx.eval(f"(function () {{\n{body}\n}})()")


__all__ = ["QuickJsRuntime", "DEFAULT_MEMORY_LIMIT", "DEFAULT_STACK_SIZE"]
