"""基于 quickjs 的 JS 规则求值（对齐 funread-app `JsExtensions` + `jsLib` + 对称加解密）。"""

from __future__ import annotations

import json
import multiprocessing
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
DEFAULT_SPAWN_TIMEOUT = 5.0
_JS_SLOTS = threading.BoundedSemaphore(8)

_BOOTSTRAP = """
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
"""


def _run_js(
    conn,
    script: str,
    values: dict[str, Any],
    bindings: tuple[str, ...],
    memory_limit: int,
    stack_size: int,
    js_lib: str = "",
) -> None:
    try:
        import quickjs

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
        ctx.eval(
            "var $ = (function () { try { "
            "var _p = typeof result === 'string' && result.trim() ? JSON.parse(result) : null; "
            "return (_p && typeof _p === 'object') ? _p : {}; "
            "} catch (_e) { return {}; } })();"
        )
        # 注入书源级 jsLib（仅执行内联 JS，跳过 JSON URL 映射表）
        lib_body = (js_lib or "").strip()
        if lib_body and not (lib_body.startswith("{") and lib_body.endswith("}")):
            ctx.eval(lib_body)
        conn.send(("ready", None))
        result = _eval_script(ctx, script)
        if isinstance(result, quickjs.Object):
            result = json.loads(result.json())
        conn.send(("result", result))
    except Exception as exc:
        conn.send(("error", f"{type(exc).__name__}: {exc}"))
    finally:
        conn.close()


class QuickJsRuntime:
    """用 quickjs 执行 Legado 的 JS 规则。"""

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

        try:
            with _JS_SLOTS:
                process_context = multiprocessing.get_context("spawn")
                parent, child = process_context.Pipe()
                process = process_context.Process(
                    target=_run_js,
                    args=(
                        child,
                        script,
                        values,
                        tuple(bindings),
                        self._memory_limit,
                        self._stack_size,
                        context.js_lib or "",
                    ),
                )
                started = False
                try:
                    process.start()
                    started = True
                    child.close()
                    spawn_timeout = max(DEFAULT_SPAWN_TIMEOUT, self._timeout)
                    if not parent.poll(spawn_timeout):
                        raise TimeoutError(f"JS 子进程启动超过 {spawn_timeout:g} 秒")
                    try:
                        ready_msg = parent.recv()
                    except EOFError as exc:
                        raise RuntimeError("JS 子进程意外退出") from exc
                    if ready_msg[0] == "error":
                        raise RuntimeError(ready_msg[1])
                    if ready_msg[0] != "ready":
                        return ready_msg[1]

                    deadline = time.monotonic() + self._timeout
                    while True:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not parent.poll(remaining):
                            raise TimeoutError(f"JS 执行超过 {self._timeout:g} 秒")
                        try:
                            message = parent.recv()
                        except EOFError as exc:
                            raise RuntimeError("JS 子进程意外退出") from exc
                        if message[0] == "call":
                            callback_started = time.monotonic()
                            parent.send(("return", bindings[message[1]](*message[2])))
                            deadline += time.monotonic() - callback_started
                        elif message[0] == "error":
                            raise RuntimeError(message[1])
                        else:
                            return message[1]
                finally:
                    if started:
                        if process.is_alive():
                            process.terminate()
                        process.join(timeout=1)
                        if process.is_alive():
                            process.kill()
                            process.join()
                    parent.close()
                    child.close()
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
