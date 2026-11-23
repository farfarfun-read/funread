"""SSRF URL 校验：拦截私网、回环、链路本地与非 HTTP(S) 地址。

服务端会替用户抓取外部 URL（采集源登记、标准 feed 订阅、书源/订阅源规则与
重定向跳转）。未加校验时，任意能调这些接口的人都可以把服务端当成内网代理去
扫 `127.0.0.1`、`192.168.x.x` 或云元数据 `169.254.169.254`。

若自托管场景确实需要采集局域网内部站点，可在 `config.toml` 中配置
`[net] allow_private_urls = true` 显式放开。
"""

from __future__ import annotations

import ipaddress
import socket
from urllib.parse import urlsplit

from funread.base import config

from ..engine.errors import FetchError

_BLOCKED_HOSTNAMES = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "metadata.google.internal",
        "metadata",
    }
)
_BLOCKED_SUFFIXES = (".localhost", ".local", ".internal")


def allow_private_urls() -> bool:
    """是否允许请求私网/回环地址：config.toml `[net] allow_private_urls`，默认关闭。"""
    return bool(
        config.resolve_setting(
            "allow_private_urls",
            candidates=(("net", "allow_private_urls"), (None, "allow_private_urls")),
            fallback=False,
            coerce=config.as_bool,
        )
    )


def _is_forbidden_ip(ip_text: str) -> bool:
    try:
        addr = ipaddress.ip_address(ip_text)
    except ValueError:
        return False
    #  IPv4-mapped IPv6（如 ::ffff:127.0.0.1）按对应的 IPv4 地址判定
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return not addr.is_global


def _parse_ip_literal(host: str) -> str | None:
    stripped = host.strip("[]")
    try:
        ipaddress.ip_address(stripped)
        return stripped
    except ValueError:
        pass
    #  拒绝纯十进制/十六进制/八进制整数 IP 绕过（如 http://2130706433/ == 127.0.0.1）
    try:
        if stripped.startswith(("0x", "0X")) or stripped.isdigit():
            val = int(stripped, 0)
            if 0 <= val <= 0xFFFFFFFF:
                return str(ipaddress.IPv4Address(val))
    except ValueError:
        pass
    return None


def validate_public_url(
    url: str,
    *,
    allow_private: bool | None = None,
    resolve_dns: bool = True,
) -> str:
    """校验 URL 仅指向公网 HTTP(S) 目标，不合法则抛 `FetchError`。

    Args:
        url: 待校验的完整 URL。
        allow_private: 为 True 时仅校验协议与主机名，不拦截私网 IP。未传时读取
            `[net] allow_private_urls` 配置（默认 False）。
        resolve_dns: 是否解析域名并检查解析出的全部 IP。单元测试注入假 session 时
            可传 False 跳过外网 DNS 查询，但静态主机名与 IP 字面量仍始终校验。
    """
    text = (url or "").strip()
    if not text:
        raise FetchError("请求 URL 为空")

    parsed = urlsplit(text)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        raise FetchError(f"仅支持 http/https 协议，拒绝：{scheme or '空协议'}", url=text)

    hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    if not hostname:
        raise FetchError("URL 缺少主机名", url=text)

    if allow_private is None:
        allow_private = allow_private_urls()
    if allow_private:
        return text

    if hostname in _BLOCKED_HOSTNAMES or hostname.endswith(_BLOCKED_SUFFIXES):
        raise FetchError(f"拒绝访问内网或本地地址：{hostname}", url=text)

    literal = _parse_ip_literal(hostname)
    if literal is not None:
        if _is_forbidden_ip(literal):
            raise FetchError(f"拒绝访问私网或保留 IP：{literal}", url=text)
        return text

    if resolve_dns:
        port = parsed.port or (443 if scheme == "https" else 80)
        try:
            infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
        except socket.gaierror:
            #  域名无法解析交给下游 HTTP 层报标准连接错，避免离线单测误拦截
            return text
        for info in infos:
            sockaddr = info[4]
            if not sockaddr:
                continue
            ip_str = str(sockaddr[0])
            if _is_forbidden_ip(ip_str):
                raise FetchError(
                    f"域名 {hostname} 解析到私网或保留 IP（{ip_str}），已拒绝访问",
                    url=text,
                )

    return text


__all__ = ["allow_private_urls", "validate_public_url"]
