"""静态订阅源内置 SVG 图标与移动端双端兼容（FunRead App / 开源阅读 Legado）HTML 模板。"""

from __future__ import annotations

import html
import json
from typing import Any
from urllib.parse import quote

# 内置 SVG 图标集（零外链依赖，统一 FunRead 钴蓝品牌色与语义配色）
SVG_ASSETS: dict[str, str] = {
    "assets/logo.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#2435C8"/>'
        '<path d="M32 34h40c10 0 18 8 18 18v42H46c-8 0-14-6-14-14V34z" fill="#ffffff" fill-opacity=".95"/>'
        '<path d="M46 48h30M46 64h24M46 80h18" stroke="#2435C8" stroke-width="7" stroke-linecap="round"/>'
        '<circle cx="92" cy="36" r="14" fill="#38BDF8"/>'
        "</svg>"
    ),
    "assets/book-verified.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#0F766E"/>'
        '<path d="M36 66l18 18 38-40" fill="none" stroke="#ffffff" stroke-width="12" stroke-linecap="round" stroke-linejoin="round"/>'
        "</svg>"
    ),
    "assets/book-locked.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#4338CA"/>'
        '<rect x="34" y="56" width="60" height="44" rx="10" fill="#ffffff"/>'
        '<path d="M46 56V44a18 18 0 0 1 36 0v12" fill="none" stroke="#ffffff" stroke-width="10" stroke-linecap="round"/>'
        '<circle cx="64" cy="78" r="6" fill="#4338CA"/>'
        "</svg>"
    ),
    "assets/book-explore.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#0284C7"/>'
        '<circle cx="64" cy="64" r="34" fill="none" stroke="#ffffff" stroke-width="9"/>'
        '<polygon points="56,56 82,46 72,72 46,82" fill="#ffffff"/>'
        "</svg>"
    ),
    "assets/book-all.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#2435C8"/>'
        '<rect x="30" y="34" width="68" height="14" rx="7" fill="#ffffff"/>'
        '<rect x="30" y="57" width="68" height="14" rx="7" fill="#ffffff" fill-opacity=".85"/>'
        '<rect x="30" y="80" width="50" height="14" rx="7" fill="#ffffff" fill-opacity=".7"/>'
        "</svg>"
    ),
    "assets/rss.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#EA580C"/>'
        '<circle cx="42" cy="86" r="10" fill="#ffffff"/>'
        '<path d="M34 58a36 36 0 0 1 36 36M34 34a60 60 0 0 1 60 60" fill="none" stroke="#ffffff" stroke-width="10" stroke-linecap="round"/>'
        "</svg>"
    ),
    "assets/update.svg": (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">'
        '<rect width="128" height="128" rx="28" fill="#15803D"/>'
        '<path d="M90 54a28 28 0 1 0 4 24" fill="none" stroke="#ffffff" stroke-width="10" stroke-linecap="round"/>'
        '<polyline points="74,54 92,56 94,38" fill="none" stroke="#ffffff" stroke-width="10" stroke-linecap="round" stroke-linejoin="round"/>'
        "</svg>"
    ),
}

_COMMON_CSS = """
:root {
  --bg: #f6f8fc;
  --surface: #ffffff;
  --surface-muted: #eef2ff;
  --border: #dfe5f2;
  --text: #111827;
  --muted: #5b6476;
  --accent: #2435c8;
  --accent-hover: #1d2ba8;
  --accent-soft: #e8ecff;
  --ok: #0f766e;
  --warn-bg: #fff7ed;
  --warn-border: #fdba74;
  --warn-text: #9a3412;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0f1320;
    --surface: #171c2e;
    --surface-muted: #1e253d;
    --border: #2a3352;
    --text: #f3f6ff;
    --muted: #9aa6c4;
    --accent: #5b74ff;
    --accent-hover: #7388ff;
    --accent-soft: rgba(91, 116, 255, 0.16);
    --ok: #2dd4bf;
    --warn-bg: #2c1c0e;
    --warn-border: #b45309;
    --warn-text: #fed7aa;
  }
}
* { box-sizing: border-box; }
body {
  margin: 0;
  padding: 16px;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Hiragino Sans GB", sans-serif;
  background: var(--bg);
  color: var(--text);
  line-height: 1.5;
}
.wrap { max-width: 820px; margin: 0 auto; display: flex; flex-direction: column; gap: 14px; }
.banner {
  display: none;
  padding: 12px 14px;
  border-radius: 12px;
  border: 1px solid var(--warn-border);
  background: var(--warn-bg);
  color: var(--warn-text);
  font-size: 13px;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}
.banner.show { display: flex; }
.card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 14px;
  padding: 16px;
}
.hero { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; flex-wrap: wrap; }
.hero h1 { margin: 0 0 4px; font-size: 20px; }
.hero p { margin: 0; font-size: 13px; color: var(--muted); }
.meta-row { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 10px; font-size: 12px; color: var(--muted); }
.pill {
  display: inline-flex; align-items: center; gap: 4px;
  padding: 2px 9px; border-radius: 999px;
  background: var(--accent-soft); color: var(--accent); font-weight: 600; font-size: 12px;
}
.controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }
.ctrl-group { display: flex; align-items: center; gap: 6px; font-size: 12px; color: var(--muted); }
.seg { display: inline-flex; border: 1px solid var(--border); border-radius: 9px; overflow: hidden; }
.seg button {
  border: 0; background: transparent; color: var(--muted);
  padding: 6px 10px; font-size: 12px; cursor: pointer;
}
.seg button.active { background: var(--accent); color: #fff; font-weight: 600; }
.list { display: grid; gap: 10px; }
.item {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 14px;
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.item-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; }
.item-title { font-weight: 650; font-size: 15px; }
.item-sub { font-size: 12px; color: var(--muted); }
.actions { display: flex; flex-wrap: wrap; gap: 8px; }
.btn {
  display: inline-flex; align-items: center; justify-content: center; gap: 4px;
  padding: 7px 12px; border-radius: 8px; font-size: 13px; font-weight: 600;
  text-decoration: none; border: 1px solid var(--border);
  background: var(--surface); color: var(--text); cursor: pointer;
}
.btn-primary { background: var(--accent); border-color: var(--accent); color: #fff; }
.btn-primary:hover { background: var(--accent-hover); }
.btn-soft { background: var(--accent-soft); border-color: transparent; color: var(--accent); }
.btn-ghost { background: transparent; color: var(--muted); }
.footer { text-align: center; font-size: 12px; color: var(--muted); padding: 8px 0 20px; }
.toast {
  position: fixed; left: 50%; bottom: 24px; transform: translateX(-50%);
  background: rgba(17, 24, 39, 0.92); color: #fff; padding: 8px 14px;
  border-radius: 999px; font-size: 12px; opacity: 0; pointer-events: none;
  transition: opacity .2s ease;
}
.toast.show { opacity: 1; }
"""

_COMMON_JS = """
(function() {
  const cfg = window.__FUNREAD_PUBLISH__ || {};
  const CLIENT_KEY = "funread.sub.client";
  const MIRROR_KEY = "funread.sub.mirror";
  const mirrors = cfg.mirrors || {};
  const mirrorKeys = Object.keys(mirrors);

  function safeGet(k) {
    try { return localStorage.getItem(k); } catch (_) { return null; }
  }
  function safeSet(k, v) {
    try { localStorage.setItem(k, v); } catch (_) {}
  }

  let client = safeGet(CLIENT_KEY) || "funread";
  if (client !== "funread" && client !== "legado") client = "funread";
  let mirror = safeGet(MIRROR_KEY) || mirrorKeys[0] || "pages";
  if (!mirrors[mirror]) mirror = mirrorKeys[0] || "pages";

  function baseUrl() {
    return (mirrors[mirror] || cfg.defaultBase || "").replace(/\\/+$/, "") + "/";
  }

  function importHref(targetClient, kind, relPath) {
    const absUrl = baseUrl() + relPath.replace(/^\\/+/, "");
    const encoded = encodeURIComponent(absUrl);
    if (targetClient === "legado") {
      return "legado://import/" + kind + "?src=" + encoded;
    }
    return "funread://import/" + kind + "?src=" + encoded;
  }

  function showToast(msg) {
    const el = document.getElementById("toast");
    if (!el) return;
    el.textContent = msg;
    el.classList.add("show");
    clearTimeout(el._t);
    el._t = setTimeout(() => el.classList.remove("show"), 2000);
  }

  function refreshLinks() {
    document.querySelectorAll("[data-seg-client]").forEach(btn => {
      btn.classList.toggle("active", btn.dataset.segClient === client);
    });
    document.querySelectorAll("[data-seg-mirror]").forEach(btn => {
      btn.classList.toggle("active", btn.dataset.segMirror === mirror);
    });
    document.querySelectorAll("[data-import-path]").forEach(el => {
      const rel = el.dataset.importPath;
      const kind = el.dataset.importKind || "bookSource";
      const explicitClient = el.dataset.importClient || client;
      el.setAttribute("href", importHref(explicitClient, kind, rel));
      if (!el.dataset.importClient) {
        el.textContent = (client === "legado" ? "阅读(Legado) 一键导入" : "FunRead 一键导入");
      }
    });
    document.querySelectorAll("[data-copy-path]").forEach(btn => {
      btn.onclick = () => {
        const url = baseUrl() + btn.dataset.copyPath.replace(/^\\/+/, "");
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(url).then(() => showToast("已复制链接")).catch(() => {
            window.prompt("请复制下方链接：", url);
          });
        } else {
          window.prompt("请复制下方链接：", url);
        }
      };
    });
  }

  document.querySelectorAll("[data-seg-client]").forEach(btn => {
    btn.addEventListener("click", () => {
      client = btn.dataset.segClient;
      safeSet(CLIENT_KEY, client);
      refreshLinks();
    });
  });
  document.querySelectorAll("[data-seg-mirror]").forEach(btn => {
    btn.addEventListener("click", () => {
      mirror = btn.dataset.segMirror;
      safeSet(MIRROR_KEY, mirror);
      refreshLinks();
    });
  });

  // 订阅源结构版本嗅探：当 URL 携带 ?sv=N 且低于 manifest.entry_schema_version 时提示自更新
  const params = new URLSearchParams(window.location.search);
  const sv = parseInt(params.get("sv") || "", 10);
  if (!Number.isNaN(sv) && cfg.manifestRel) {
    fetch(cfg.manifestRel + "?t=" + Date.now())
      .then(r => r.ok ? r.json() : null)
      .then(data => {
        if (data && typeof data.entry_schema_version === "number" && data.entry_schema_version > sv) {
          const banner = document.getElementById("update-banner");
          if (banner) banner.classList.add("show");
        }
      })
      .catch(() => {});
  }

  refreshLinks();
})();
"""


def _format_size(num_bytes: int) -> str:
    value = float(max(0, num_bytes))
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{int(value)} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{num_bytes} B"


def _render_controls(mirrors: dict[str, str]) -> str:
    mirror_labels = {
        "pages": "GitHub Pages",
        "jsdelivr": "jsDelivr CDN",
        "raw": "GitHub Raw",
    }
    mirror_buttons = "".join(
        f'<button type="button" data-seg-mirror="{html.escape(k)}">'
        f"{html.escape(mirror_labels.get(k, k))}</button>"
        for k in mirrors
    )
    return (
        '<div class="card controls">'
        '  <div class="ctrl-group">'
        "    <span>客户端</span>"
        '    <div class="seg">'
        '      <button type="button" data-seg-client="funread">FunRead App</button>'
        '      <button type="button" data-seg-client="legado">开源阅读 (Legado)</button>'
        "    </div>"
        "  </div>"
        '  <div class="ctrl-group">'
        "    <span>下载线路</span>"
        f'    <div class="seg">{mirror_buttons}</div>'
        "  </div>"
        "</div>"
    )


def _static_import_href(client: str, kind: str, default_base: str, rel_path: str) -> str:
    abs_url = f"{default_base.rstrip('/')}/{rel_path.lstrip('/')}"
    encoded = quote(abs_url, safe="")
    scheme = "legado" if client == "legado" else "funread"
    return f"{scheme}://import/{kind}?src={encoded}"


def _render_update_banner(default_base: str) -> str:
    funread_href = html.escape(
        _static_import_href("funread", "rssSource", default_base, "entry.json")
    )
    legado_href = html.escape(
        _static_import_href("legado", "rssSource", default_base, "entry.json")
    )
    return (
        '<div id="update-banner" class="banner">'
        "  <span>检测到新版 FunRead 订阅源入口（含新频道或新线路），点击即可原地覆盖升级：</span>"
        '  <div class="actions">'
        f'    <a class="btn btn-primary" data-import-path="entry.json" data-import-kind="rssSource" data-import-client="funread" href="{funread_href}">FunRead 更新订阅源</a>'
        f'    <a class="btn btn-soft" data-import-path="entry.json" data-import-kind="rssSource" data-import-client="legado" href="{legado_href}">阅读 更新订阅源</a>'
        "  </div>"
        "</div>"
    )


def render_bucket_html(
    *,
    title: str,
    description: str,
    source_type: str,
    release_id: str,
    generated_at: str,
    parts: list[dict[str, Any]],
    mirrors: dict[str, str],
    default_base: str,
    repo: str,
) -> str:
    """渲染单个源分桶（如 book/verified）的移动端导入页。"""
    import_kind = "bookSource" if source_type == "book" else "rssSource"
    total_sources = sum(int(p["count"]) for p in parts)
    config_json = json.dumps(
        {
            "mirrors": mirrors,
            "defaultBase": default_base,
            "manifestRel": "../../manifest.json",
        },
        ensure_ascii=False,
    )

    if parts:
        cards_html = "".join(
            f'<article class="item" id="{html.escape(p["id"])}">'
            '  <div class="item-head">'
            f'    <span class="item-title">{html.escape(p["label"])}</span>'
            f'    <span class="pill">{int(p["count"])} 条 · {html.escape(_format_size(int(p["size"])))}</span>'
            "  </div>"
            f'  <div class="item-sub">{html.escape(p.get("summary") or "")}</div>'
            '  <div class="actions">'
            f'    <a class="btn btn-primary" data-import-path="{html.escape(p["rel_path"])}" data-import-kind="{import_kind}" data-import-client="funread" href="{html.escape(_static_import_href("funread", import_kind, default_base, p["rel_path"]))}">FunRead 导入</a>'
            f'    <a class="btn btn-soft" data-import-path="{html.escape(p["rel_path"])}" data-import-kind="{import_kind}" data-import-client="legado" href="{html.escape(_static_import_href("legado", import_kind, default_base, p["rel_path"]))}">阅读(Legado) 导入</a>'
            f'    <button type="button" class="btn btn-ghost" data-copy-path="{html.escape(p["rel_path"])}">复制链接</button>'
            "  </div>"
            "</article>"
            for p in parts
        )
    else:
        cards_html = '<div class="card item-sub">当前分组暂无可发布源，待 B 端合并与实测通过后会自动同步。</div>'

    entry_funread_href = html.escape(
        _static_import_href("funread", "rssSource", default_base, "entry.json")
    )

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{html.escape(title)} · FunRead 源中心</title>
  <style>{_COMMON_CSS}</style>
</head>
<body>
  <main class="wrap">
    {_render_update_banner(default_base)}
    <section class="card hero">
      <div>
        <h1>{html.escape(title)}</h1>
        <p>{html.escape(description)}</p>
        <div class="meta-row">
          <span class="pill">共 {total_sources} 条 · {len(parts)} 个分片</span>
          <span>版本 {html.escape(release_id)}</span>
          <span>更新时间 {html.escape(generated_at)}</span>
        </div>
      </div>
      <div class="actions">
        <a class="btn btn-ghost" href="../../index.html">返回总览</a>
        <a class="btn btn-soft" data-import-path="entry.json" data-import-kind="rssSource" href="{entry_funread_href}">更新订阅源</a>
      </div>
    </section>
    {_render_controls(mirrors)}
    <section class="list">{cards_html}</section>
    <footer class="footer">FunRead B 端源池自动发布 · 仓库 {html.escape(repo)}</footer>
  </main>
  <div id="toast" class="toast"></div>
  <script>window.__FUNREAD_PUBLISH__ = {config_json};</script>
  <script>{_COMMON_JS}</script>
</body>
</html>
"""


def render_portal_html(
    *,
    release_id: str,
    generated_at: str,
    entry_schema_version: int,
    buckets: list[dict[str, Any]],
    mirrors: dict[str, str],
    default_base: str,
    repo: str,
) -> str:
    """渲染 dist/index.html 静态总览门户页（含主订阅源一键导入与自更新）。"""
    config_json = json.dumps(
        {
            "mirrors": mirrors,
            "defaultBase": default_base,
            "manifestRel": "./manifest.json",
        },
        ensure_ascii=False,
    )
    bucket_cards = "".join(
        '<article class="item">'
        '  <div class="item-head">'
        f'    <span class="item-title">{html.escape(b["title"])}</span>'
        f'    <span class="pill">{int(b["source_count"])} 条 · {int(b["part_count"])} 片</span>'
        "  </div>"
        f'  <div class="item-sub">{html.escape(b["description"])}</div>'
        '  <div class="actions">'
        f'    <a class="btn btn-primary" href="./{html.escape(b["index_rel_path"])}?sv={entry_schema_version}">打开分片列表</a>'
        "  </div>"
        "</article>"
        for b in buckets
    )

    entry_funread_href = html.escape(
        _static_import_href("funread", "rssSource", default_base, "entry.json")
    )
    entry_legado_href = html.escape(
        _static_import_href("legado", "rssSource", default_base, "entry.json")
    )

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>FunRead 静态源订阅中心</title>
  <style>{_COMMON_CSS}</style>
</head>
<body>
  <main class="wrap">
    {_render_update_banner(default_base)}
    <section class="card hero">
      <div>
        <h1>FunRead 静态源订阅中心</h1>
        <p>由 B 端源池治理并实测后自动发布。订阅一次主入口即可长期获取最新书源与订阅源，支持原地自更新。</p>
        <div class="meta-row">
          <span class="pill">发布版本 {html.escape(release_id)}</span>
          <span>入口协议 v{entry_schema_version}</span>
          <span>更新时间 {html.escape(generated_at)}</span>
        </div>
      </div>
    </section>

    <section class="card">
      <div class="item-head" style="margin-bottom: 8px;">
        <span class="item-title">一键导入主订阅源（永久固定地址 · 支持自更新）</span>
      </div>
      <div class="item-sub" style="margin-bottom: 12px;">
        导入后在 App「订阅」页即可直接浏览精选书源、人工锁定源、发现书源与精选 RSS，并随时点击更新订阅源自身。
      </div>
      <div class="actions">
        <a class="btn btn-primary" data-import-path="entry.json" data-import-kind="rssSource" data-import-client="funread" href="{entry_funread_href}">FunRead App 导入订阅源</a>
        <a class="btn btn-soft" data-import-path="entry.json" data-import-kind="rssSource" data-import-client="legado" href="{entry_legado_href}">开源阅读 (Legado) 导入订阅源</a>
        <button type="button" class="btn btn-ghost" data-copy-path="entry.json">复制 entry.json 地址</button>
      </div>
    </section>

    {_render_controls(mirrors)}
    <section class="list">{bucket_cards}</section>
    <footer class="footer">FunRead 开源阅读生态 · 托管于 GitHub ({html.escape(repo)})</footer>
  </main>
  <div id="toast" class="toast"></div>
  <script>window.__FUNREAD_PUBLISH__ = {config_json};</script>
  <script>{_COMMON_JS}</script>
</body>
</html>
"""
