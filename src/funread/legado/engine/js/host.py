"""Legado JS 规则可见的宿主 API（`java.*` / `source.*` / `cookie.*` / `book.*`）。

与 `funread-app`（Legado `JsExtensions` + `JsEncodeUtils`）对齐：
- 摘要与编码：`md5Encode` / `md5Encode16` / `digestHex` / `digestBase64Str` /
  `HMacHex` / `HMacBase64` / `base64Encode` / `base64Decode` / `base64DecodeToByteArray` /
  `hexEncodeToString` / `hexDecodeToString` / `encodeURI` / `decodeURI`
- 对称加解密：`createSymmetricCrypto`（AES/DES/3DES + CBC/ECB/CTR + PKCS5/PKCS7/Zero/NoPadding）
  及 `aesDecodeToString` / `aesBase64DecodeToString` / `aesEncodeToBase64String` / `aesEncodeToHexString`
- 网络请求：`ajax` / `ajaxAll` / `connect` / `post` / `head` / `get(url, headers)`
- 内容解析：`setContent` / `getString` / `getStringList` / `getElements` / `getElement`
- 变量与工具：`put` / `get(key)` / `timeFormat` / `log` / `toast` / `toNumChapter` / `randomUUID` / `t2s` / `s2t`

注意：加解密模块 `cryptography` 延迟在方法体内按需 import，遵守 `engine/` 无重型顶层依赖禁令。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
import urllib.parse
import uuid
from typing import Any, Callable, Dict, Optional

from farlog import getLogger

from ..errors import UnsupportedFeatureError
from ..fetch import Page, Request, parse_url_options

logger = getLogger("funread")

#: 中文数字 -> 值。`java.toNumChapter` 用它把「第一百二十三章」里的数字抠出来。
_CN_DIGITS = {
    "零": 0,
    "〇": 0,
    "一": 1,
    "壹": 1,
    "二": 2,
    "贰": 2,
    "两": 2,
    "三": 3,
    "叁": 3,
    "四": 4,
    "肆": 4,
    "五": 5,
    "伍": 5,
    "六": 6,
    "陆": 6,
    "七": 7,
    "柒": 7,
    "八": 8,
    "捌": 8,
    "九": 9,
    "玖": 9,
}
_CN_UNITS = {"十": 10, "拾": 10, "百": 100, "佰": 100, "千": 1000, "仟": 1000}

_HASH_ALIASES = {
    "md5": "md5",
    "sha1": "sha1",
    "sha-1": "sha1",
    "sha256": "sha256",
    "sha-256": "sha256",
    "sha384": "sha384",
    "sha-384": "sha384",
    "sha512": "sha512",
    "sha-512": "sha512",
    "hmacmd5": "md5",
    "hmacsha1": "sha1",
    "hmacsha256": "sha256",
    "hmacsha384": "sha384",
    "hmacsha512": "sha512",
}


def cn_to_int(text: str) -> Optional[int]:
    """「一百二十三」-> 123。认不出返回 `None`。"""
    if not text:
        return None
    total = 0
    current = 0
    seen = False
    for char in text:
        if char in _CN_DIGITS:
            current = _CN_DIGITS[char]
            seen = True
        elif char in _CN_UNITS:
            unit = _CN_UNITS[char]
            total += (current or 1) * unit
            current = 0
            seen = True
        else:
            return None
    if not seen:
        return None
    return total + current


def _resolve_hash_name(algorithm: Any) -> str:
    raw = _as_text(algorithm).strip().lower().replace("_", "")
    resolved = _HASH_ALIASES.get(raw)
    if resolved is None:
        resolved = _HASH_ALIASES.get(raw.replace("-", ""))
    if resolved is None:
        raise UnsupportedFeatureError(f"不支持的摘要算法：{algorithm!r}")
    return resolved


def _parse_headers_arg(headers: Any) -> Dict[str, str]:
    if not headers:
        return {}
    if isinstance(headers, dict):
        return {str(k): str(v) for k, v in headers.items()}
    raw = _as_text(headers).strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return {str(k): str(v) for k, v in parsed.items()}
    except json.JSONDecodeError:
        pass
    return {}


def _symmetric_cipher(transformation: str, key_bytes: bytes, iv_bytes: bytes):
    """按 Java/Legado transformation（如 `AES/CBC/PKCS5Padding`）构建对称加解密器。"""
    from cryptography.hazmat.primitives import padding as sym_padding
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    parts = [p.strip() for p in (transformation or "AES/ECB/PKCS5Padding").split("/") if p.strip()]
    alg_name = parts[0].upper() if parts else "AES"
    mode_name = parts[1].upper() if len(parts) > 1 else "ECB"
    pad_name = parts[2].upper() if len(parts) > 2 else "PKCS5PADDING"

    if alg_name == "AES":
        # AES 密钥长度只接受 16 / 24 / 32 字节，按 Legado 习惯补零或截断
        if len(key_bytes) <= 16:
            key_norm = key_bytes.ljust(16, b"\x00")
        elif len(key_bytes) <= 24:
            key_norm = key_bytes.ljust(24, b"\x00")
        else:
            key_norm = key_bytes[:32]
        algorithm = algorithms.AES(key_norm)
        block_size = 16
    elif alg_name in {"DES", "DESEDE", "3DES", "TRIPLEDES"}:
        from cryptography.hazmat.decrepit.ciphers import algorithms as legacy_algorithms

        key_norm = (key_bytes * 3)[:24] if len(key_bytes) < 24 else key_bytes[:24]
        algorithm = legacy_algorithms.TripleDES(key_norm)
        block_size = 8
    else:
        raise UnsupportedFeatureError(f"不支持的对称加密算法：{transformation!r}")

    iv_norm = iv_bytes.ljust(block_size, b"\x00")[:block_size] if iv_bytes else b"\x00" * block_size
    if mode_name == "ECB":
        mode = modes.ECB()
    elif mode_name == "CBC":
        mode = modes.CBC(iv_norm)
    elif mode_name == "CTR":
        mode = modes.CTR(iv_norm)
    elif mode_name == "CFB":
        mode = modes.CFB(iv_norm)
    elif mode_name == "OFB":
        mode = modes.OFB(iv_norm)
    else:
        raise UnsupportedFeatureError(f"不支持的分组模式：{transformation!r}")

    return Cipher(algorithm, mode), block_size, pad_name, sym_padding


def _pad_bytes(data: bytes, block_size: int, pad_name: str, sym_padding) -> bytes:
    if pad_name in {"NOPADDING", "NONE"}:
        return data
    if pad_name == "ZEROPADDING":
        rem = len(data) % block_size
        return data if rem == 0 else data + b"\x00" * (block_size - rem)
    padder = sym_padding.PKCS7(block_size * 8).padder()
    return padder.update(data) + padder.finalize()


def _unpad_bytes(data: bytes, block_size: int, pad_name: str, sym_padding) -> bytes:
    if pad_name in {"NOPADDING", "NONE"}:
        return data
    if pad_name == "ZEROPADDING":
        return data.rstrip(b"\x00")
    unpadder = sym_padding.PKCS7(block_size * 8).unpadder()
    return unpadder.update(data) + unpadder.finalize()


def _decode_cipher_input(data: Any, input_format: str) -> bytes:
    if isinstance(data, bytes):
        return data
    text = _as_text(data).strip()
    fmt = (input_format or "auto").lower()
    if fmt == "hex":
        return bytes.fromhex(text)
    if fmt == "base64":
        return _b64_bytes(text)
    if fmt == "raw":
        return as_bytes(data)
    # auto（对齐 Hutool SymmetricCrypto.decryptStr）：偶数位纯十六进制走 hex，否则 base64
    if len(text) >= 16 and len(text) % 2 == 0 and all(c in "0123456789abcdefABCDEF" for c in text):
        try:
            return bytes.fromhex(text)
        except ValueError:
            pass
    return _b64_bytes(text)


class HostApi:
    """一次 JS 求值期间可用的宿主对象集合。"""

    def __init__(
        self,
        *,
        base_url: str = "",
        variables: Any = None,
        source_key: str = "",
        source_variables: Optional[Dict[str, str]] = None,
        cookies: Optional[Dict[str, str]] = None,
        book: Optional[Dict[str, Any]] = None,
        ajax: Optional[Callable[[str], str]] = None,
        http_fetch: Optional[Callable[[Request], Page]] = None,
        select: Optional[Callable[[str, str, bool], Any]] = None,
        initial_content: str = "",
    ):
        self.base_url = base_url
        self.variables = variables
        self.source_key = source_key
        self.source_variables = source_variables if source_variables is not None else {}
        self.cookies = cookies if cookies is not None else {}
        self.book = book or {}
        self._ajax = ajax
        self._http_fetch = http_fetch
        self._select = select
        self._content = initial_content

    # ------------------------------------------------------------------ 摘要与编码

    def md5_encode(self, text: Any) -> str:
        return hashlib.md5(_as_text(text).encode("utf-8")).hexdigest()

    def md5_encode16(self, text: Any) -> str:
        """Legado 的 16 位 md5 就是 32 位取中间 16 位。"""
        return self.md5_encode(text)[8:24]

    def digest_hex(self, data: Any, algorithm: Any = "MD5") -> str:
        alg = _resolve_hash_name(algorithm)
        return hashlib.new(alg, _as_text(data).encode("utf-8")).hexdigest()

    def digest_base64_str(self, data: Any, algorithm: Any = "MD5") -> str:
        alg = _resolve_hash_name(algorithm)
        raw = hashlib.new(alg, _as_text(data).encode("utf-8")).digest()
        return base64.b64encode(raw).decode("ascii")

    def hmac_hex(self, data: Any, algorithm: Any = "HmacSHA256", key: Any = "") -> str:
        alg = _resolve_hash_name(algorithm)
        return hmac.new(
            _as_text(key).encode("utf-8"),
            _as_text(data).encode("utf-8"),
            alg,
        ).hexdigest()

    def hmac_base64(self, data: Any, algorithm: Any = "HmacSHA256", key: Any = "") -> str:
        alg = _resolve_hash_name(algorithm)
        digest = hmac.new(
            _as_text(key).encode("utf-8"),
            _as_text(data).encode("utf-8"),
            alg,
        ).digest()
        return base64.b64encode(digest).decode("ascii")

    def base64_encode(self, text: Any, flags: Any = None) -> str:
        return base64.b64encode(_as_text(text).encode("utf-8")).decode("ascii")

    def base64_decode(self, text: Any, flags: Any = None) -> str:
        return _b64_bytes(text).decode("utf-8", errors="replace")

    def base64_decode_to_bytes(self, text: Any, flags: Any = None) -> str:
        """字节串，用 latin-1 字符串承载以便通过 quickjs 边界无损往返。"""
        return _b64_bytes(text).decode("latin-1")

    def encode_uri(self, text: Any, enc: Any = None) -> str:
        return urllib.parse.quote(_as_text(text), safe="~@#$&()*!+=:;,?/'")

    def decode_uri(self, text: Any, enc: Any = None) -> str:
        return urllib.parse.unquote(_as_text(text))

    def hex_encode_to_string(self, text: Any) -> str:
        return _as_text(text).encode("utf-8").hex()

    def hex_decode_to_string(self, text: Any) -> str:
        try:
            return bytes.fromhex(_as_text(text)).decode("utf-8", errors="replace")
        except ValueError:
            return ""

    def str_to_bytes(self, text: Any, charset: Any = "utf-8") -> str:
        enc = _as_text(charset) or "utf-8"
        return _as_text(text).encode(enc, errors="replace").decode("latin-1")

    def bytes_to_str(self, data: Any, charset: Any = "utf-8") -> str:
        enc = _as_text(charset) or "utf-8"
        return as_bytes(data).decode(enc, errors="replace")

    # ------------------------------------------------------------------ 对称加解密

    def symmetric_encrypt(
        self,
        transformation: Any,
        key: Any,
        iv: Any,
        data: Any,
        output_format: Any = "base64",
    ) -> str:
        cipher, block_size, pad_name, sym_padding = _symmetric_cipher(
            _as_text(transformation),
            _key_or_iv_bytes(key),
            _key_or_iv_bytes(iv),
        )
        raw = _as_text(data).encode("utf-8")
        padded = _pad_bytes(raw, block_size, pad_name, sym_padding)
        encryptor = cipher.encryptor()
        encrypted = encryptor.update(padded) + encryptor.finalize()
        if _as_text(output_format).lower() == "hex":
            return encrypted.hex()
        return base64.b64encode(encrypted).decode("ascii")

    def symmetric_decrypt(
        self,
        transformation: Any,
        key: Any,
        iv: Any,
        data: Any,
        input_format: Any = "auto",
    ) -> str:
        cipher, block_size, pad_name, sym_padding = _symmetric_cipher(
            _as_text(transformation),
            _key_or_iv_bytes(key),
            _key_or_iv_bytes(iv),
        )
        raw = _decode_cipher_input(data, _as_text(input_format))
        decryptor = cipher.decryptor()
        decrypted = decryptor.update(raw) + decryptor.finalize()
        unpadded = _unpad_bytes(decrypted, block_size, pad_name, sym_padding)
        return unpadded.decode("utf-8", errors="replace")

    def aes_decode_to_string(
        self, data: Any, key: Any, transformation: Any = "AES/ECB/PKCS5Padding", iv: Any = ""
    ) -> str:
        return self.symmetric_decrypt(transformation, key, iv, data, "auto")

    def aes_base64_decode_to_string(
        self, data: Any, key: Any, transformation: Any = "AES/ECB/PKCS5Padding", iv: Any = ""
    ) -> str:
        return self.symmetric_decrypt(transformation, key, iv, data, "base64")

    def aes_encode_to_base64(
        self, data: Any, key: Any, transformation: Any = "AES/ECB/PKCS5Padding", iv: Any = ""
    ) -> str:
        return self.symmetric_encrypt(transformation, key, iv, data, "base64")

    def aes_encode_to_hex(
        self, data: Any, key: Any, transformation: Any = "AES/ECB/PKCS5Padding", iv: Any = ""
    ) -> str:
        return self.symmetric_encrypt(transformation, key, iv, data, "hex")

    # ------------------------------------------------------------------ 变量存取

    def get(self, key: Any) -> str:
        if self.variables is None:
            return ""
        return self.variables.get(_as_text(key))

    def put(self, key: Any, value: Any = "") -> Any:
        if self.variables is not None:
            self.variables.put(_as_text(key), _as_text(value))
        return value

    # ------------------------------------------------------------------ 时间与工具

    def time_format(self, millis: Any) -> str:
        try:
            seconds = float(millis) / 1000.0
        except (TypeError, ValueError):
            return ""
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(seconds))

    def random_uuid(self) -> str:
        return str(uuid.uuid4())

    def t2s(self, text: Any) -> str:
        return _as_text(text)

    def s2t(self, text: Any) -> str:
        return _as_text(text)

    def log(self, message: Any = "") -> Any:
        logger.debug("[js] {}", _as_text(message))
        return message

    def toast(self, message: Any = "") -> Any:
        logger.debug("[js:toast] {}", _as_text(message))
        return message

    # ------------------------------------------------------------------ 章节号

    def to_num_chapter(self, text: Any) -> str:
        raw = _as_text(text)
        if not raw:
            return ""
        out: list[str] = []
        buffer: list[str] = []

        def flush() -> None:
            if not buffer:
                return
            chunk = "".join(buffer)
            value = cn_to_int(chunk)
            out.append(chunk if value is None else str(value))
            buffer.clear()

        for char in raw:
            if char in _CN_DIGITS or char in _CN_UNITS:
                buffer.append(char)
            else:
                flush()
                out.append(char)
        flush()
        return "".join(out)

    # ------------------------------------------------------------------ 网络与解析

    def _do_request(self, request: Request) -> Page:
        if self._http_fetch is not None:
            return self._http_fetch(request)
        if self._ajax is not None and request.method.upper() == "GET":
            return Page(url=request.url, text=self._ajax(request.url), status=200)
        raise UnsupportedFeatureError("HTTP 请求不可用：这次求值没有注入 fetcher")

    def ajax(self, url: Any) -> str:
        raw_url = _as_text(url)
        if self._http_fetch is not None:
            req = parse_url_options(raw_url)
            return self._http_fetch(req).text
        if self._ajax is None:
            raise UnsupportedFeatureError("java.ajax 不可用：这次求值没有注入 fetcher")
        return self._ajax(raw_url)

    def ajax_all(self, urls_json: Any) -> str:
        urls = json.loads(_as_text(urls_json) or "[]")
        results = [self.ajax(u) for u in urls]
        return json.dumps(results, ensure_ascii=False)

    def connect(self, url: Any, header: Any = None) -> str:
        req = parse_url_options(_as_text(url))
        extra_headers = _parse_headers_arg(header)
        if extra_headers:
            req.headers = {**req.headers, **extra_headers}
        page = self._do_request(req)
        return json.dumps(
            {"url": page.url, "code": page.status, "body": page.text, "headers": page.headers},
            ensure_ascii=False,
        )

    def http_post(self, url: Any, body: Any = "", headers: Any = None) -> str:
        req = parse_url_options(_as_text(url))
        req.method = "POST"
        req.body = _as_text(body)
        extra_headers = _parse_headers_arg(headers)
        if extra_headers:
            req.headers = {**req.headers, **extra_headers}
        page = self._do_request(req)
        return json.dumps(
            {"url": page.url, "code": page.status, "body": page.text, "headers": page.headers},
            ensure_ascii=False,
        )

    def http_head(self, url: Any, headers: Any = None) -> str:
        req = parse_url_options(_as_text(url))
        req.method = "HEAD"
        extra_headers = _parse_headers_arg(headers)
        if extra_headers:
            req.headers = {**req.headers, **extra_headers}
        page = self._do_request(req)
        return json.dumps(
            {"url": page.url, "code": page.status, "body": page.text, "headers": page.headers},
            ensure_ascii=False,
        )

    def set_content(self, content: Any, base_url: Any = None) -> str:
        self._content = _as_text(content)
        if base_url:
            self.base_url = _as_text(base_url)
        return self._content

    def get_string(self, rule: Any, html: Any = None) -> str:
        if self._select is None:
            raise UnsupportedFeatureError("java.getString 不可用：这次求值没有注入求值器")
        source_html = self._content if html is None else _as_text(html)
        return _as_text(self._select(source_html, _as_text(rule), False))

    def get_elements(self, rule: Any, html: Any = None) -> str:
        if self._select is None:
            raise UnsupportedFeatureError("java.getElements 不可用：这次求值没有注入求值器")
        source_html = self._content if html is None else _as_text(html)
        items = self._select(source_html, _as_text(rule), True)
        if not isinstance(items, list):
            items = [] if items is None else [items]
        return json.dumps([_as_text(item) for item in items], ensure_ascii=False)

    def get_element(self, rule: Any, html: Any = None) -> str:
        if self._select is None:
            raise UnsupportedFeatureError("java.getElement 不可用：这次求值没有注入求值器")
        source_html = self._content if html is None else _as_text(html)
        items = self._select(source_html, _as_text(rule), True)
        if isinstance(items, list):
            return _as_text(items[0]) if items else ""
        return _as_text(items)

    # ------------------------------------------------------------------ source.*

    def source_get_key(self) -> str:
        return self.source_key

    def source_get_variable(self) -> str:
        return _as_text(self.source_variables.get("variable", ""))

    def source_set_variable(self, variable: Any = "") -> str:
        text = _as_text(variable)
        self.source_variables["variable"] = text
        return text

    def source_get_login_info_map(self) -> Dict[str, str]:
        return {}

    # ------------------------------------------------------------------ cookie.*

    def cookie_get_key(self, url: Any = "", key: Any = "") -> str:
        name = _as_text(key)
        if not name:
            return "; ".join(f"{k}={v}" for k, v in self.cookies.items())
        return _as_text(self.cookies.get(name, ""))

    def cookie_remove_cookie(self, url: Any = "") -> None:
        self.cookies.clear()

    # ------------------------------------------------------------------ book.*

    def book_put_variable(self, key: Any, value: Any = "") -> Any:
        self.book.setdefault("variables", {})[_as_text(key)] = _as_text(value)
        return value

    def book_get_variable(self, key: Any) -> str:
        return _as_text(self.book.get("variables", {}).get(_as_text(key), ""))


def _as_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _key_or_iv_bytes(value: Any) -> bytes:
    """兼容 UTF-8 字符串密钥与 `base64DecodeToByteArray` 产出的 latin-1 字节串。"""
    if value is None or value == "":
        return b""
    if isinstance(value, bytes):
        return value
    text = _as_text(value)
    try:
        return text.encode("latin-1")
    except UnicodeEncodeError:
        return text.encode("utf-8")


def as_bytes(value: Any) -> bytes:
    """把 `base64DecodeToByteArray` 产出的 latin-1 字符串还原成字节。"""
    if isinstance(value, bytes):
        return value
    return _as_text(value).encode("latin-1", errors="replace")


def _b64_bytes(text: Any) -> bytes:
    raw = _as_text(text).strip()
    padding = (-len(raw)) % 4
    try:
        return base64.b64decode(raw + "=" * padding, validate=False)
    except Exception:
        return b""


__all__ = ["HostApi", "as_bytes", "cn_to_int"]
