"""Tests for YckCeo index-page live-ID discovery and zero-hole two-phase collection."""

from __future__ import annotations

from typing import Any

import requests

from funread.legado.manage.source import (
    SourceListRecord,
    YckceoIndexPage,
    collect_incremental_source_list,
    discover_yckceo_plan,
    parse_yckceo_index_html,
    parse_yckceo_template,
)


def test_parse_yckceo_template_matches_all_four_categories() -> None:
    for kind in ("shuyuan", "shuyuans", "rss", "rsss"):
        tpl = parse_yckceo_template(f"https://www.yckceo.com/yuedu/{kind}/json/id/{{id}}.json")
        assert tpl is not None
        assert tpl.kind == kind
        assert tpl.index_url(1) == f"https://www.yckceo.com/yuedu/{kind}/index.html"
        assert tpl.index_url(3) == f"https://www.yckceo.com/yuedu/{kind}/index.html?page=3"

    assert parse_yckceo_template("https://example.com/yuedu/rss/json/id/{id}.json") is None
    assert parse_yckceo_template("https://www.yckceo.com/yuedu/other/json/id/{id}.json") is None


def test_parse_yckceo_index_html_handles_bumped_items_and_pagination() -> None:
    html = """
    <div class="ylist">
      <a href="/yuedu/rss/content/id/193.html">bumped old</a>
      <a href="/yuedu/rss/content/id/943.html">newest</a>
      <a href="/yuedu/rss/content/id/942.html">second</a>
      <a href="/yuedu/rss/content/id/942.html">duplicate link</a>
      <a href="/yuedu/rss/content/id/805.html">tail1</a>
      <a href="/yuedu/rss/content/id/804.html">tail2</a>
      <a href="/yuedu/rss/content/id/803.html">tail3</a>
      <a href="/yuedu/rss/content/id/802.html">tail4</a>
      <a href="/yuedu/rss/content/id/801.html">tail5</a>
    </div>
    <div>共有 371 条数据</div>
    <a href="/yuedu/rss/index.html?page=2">2</a>
    <a href="/yuedu/rss/index.html?page=4">4</a>
    """
    pg = parse_yckceo_index_html(html, "rss", page=1)
    assert pg.ids == (193, 943, 942, 805, 804, 803, 802, 801)
    assert pg.total_count == 371
    assert pg.total_pages == 4
    assert pg.max_id == 943
    assert pg.tail_min_id == 801  # immune to bumped id=193 at the top!


def test_discover_yckceo_plan_binary_searches_deep_cursor() -> None:
    # Build 20 pages of 100 sparse live IDs each (step 2 -> 50% deleted holes!)
    # Page 1: 4000, 3998, ..., 3802 (plus bumped old id 500 at top)
    # Page 20: 200, 198, ..., 2
    pages: dict[int, YckceoIndexPage] = {}
    for p in range(1, 21):
        top = 4000 - (p - 1) * 200
        ids = [top - 2 * i for i in range(100)]
        if p == 1:
            ids = [500, *ids]  # bumped older item on page 1
        pages[p] = YckceoIndexPage(page=p, ids=tuple(ids), total_count=2000, total_pages=20)

    fetched_pages: list[int] = []

    def _fetch_page(p: int) -> YckceoIndexPage:
        fetched_pages.append(p)
        return pages[p]

    tpl = parse_yckceo_template("https://www.yckceo.com/yuedu/shuyuan/json/id/{id}.json")
    assert tpl is not None

    plan = discover_yckceo_plan(
        tpl,
        start_id=0,
        original_stop=3995,  # new live IDs are 3996, 3998, 4000
        history_start_cursor=1300,  # lives deep around page 14!
        run_incremental=True,
        run_history=True,
        history_limit=50,
        max_new_ids=100,
        fetch_page_fn=_fetch_page,
    )

    assert plan.new_ids == (3996, 3998, 4000)
    assert len(plan.history_ids) == 50
    assert plan.history_ids[0] == 1298
    assert plan.history_ids[-1] == 1200
    assert plan.reached_end_of_history is False
    # Binary search jumped straight to page 14 without scanning pages 2..13!
    assert len(fetched_pages) <= 8


def test_collect_incremental_uses_yckceo_index_and_skips_all_deleted_ids() -> None:
    # Sparse live IDs: [212, 211, 204, 199, 192, 100, 5, 1] (205 deleted holes!)
    live_ids = (212, 211, 204, 199, 192, 100, 5, 1)
    page1 = YckceoIndexPage(page=1, ids=live_ids, total_count=len(live_ids), total_pages=1)

    fetched_json_ids: list[int] = []

    def _download(url: str, _timeout: int) -> Any:
        sid = int(url.rsplit("/", 1)[-1].removesuffix(".json"))
        fetched_json_ids.append(sid)
        return [{"sourceUrl": f"https://rss-{sid}.example", "sourceName": f"R{sid}"}]

    record = SourceListRecord(
        url="https://www.yckceo.com/yuedu/rsss/json/id/{id}.json",
        source_type="rss",
        increment_start=0,
        increment_stop=200,
        increment_cursor=None,
    )

    # Run 1: incremental gets [204, 211, 212], history_limit=3 gets [199, 192, 100]
    r1 = collect_incremental_source_list(
        record,
        mode="incremental_and_history",
        history_limit=3,
        max_retries=0,
        retry_backoff_base=0.0,
        request_interval=0.0,
        download_fn=_download,
        index_fetch_fn=lambda _p: page1,
    )
    assert fetched_json_ids == [204, 211, 212, 199, 192, 100]  # ZERO deleted IDs probed!
    assert r1.new_hits == 3
    assert r1.new_stop == 213
    assert r1.history_hits == 3
    assert r1.new_cursor == 100
    assert r1.history_done is False

    # Run 2: resume from cursor=100 -> fetches remaining live IDs [5, 1] and marks history_done!
    fetched_json_ids.clear()
    record.increment_stop = r1.new_stop
    record.increment_cursor = r1.new_cursor
    r2 = collect_incremental_source_list(
        record,
        mode="incremental_and_history",
        history_limit=3,
        max_retries=0,
        retry_backoff_base=0.0,
        request_interval=0.0,
        download_fn=_download,
        index_fetch_fn=lambda _p: page1,
    )
    assert fetched_json_ids == [5, 1]
    assert r2.new_hits == 0
    assert r2.history_hits == 2
    assert r2.new_cursor == 0
    assert r2.history_done is True


def test_yckceo_index_discovery_failure_aborts_cleanly_preserving_cursor() -> None:
    def _fail_index(_p: int) -> YckceoIndexPage:
        raise requests.ConnectionError("Connection reset by peer")

    record = SourceListRecord(
        url="https://www.yckceo.com/yuedu/rsss/json/id/{id}.json",
        source_type="rss",
        increment_start=0,
        increment_stop=200,
        increment_cursor=150,
    )
    res = collect_incremental_source_list(
        record,
        mode="incremental_and_history",
        max_retries=0,
        retry_backoff_base=0.0,
        request_interval=0.0,
        download_fn=lambda _u, _t: [],
        index_fetch_fn=_fail_index,
    )
    assert res.aborted_by_errors is True
    assert res.new_cursor == 150
    assert res.sample_errors
    assert "列表页获取失败" in res.sample_errors[0]


def test_shared_host_pacer_throttles_four_concurrent_yckceo_sources_together() -> None:
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor

    from funread.legado.manage.source import get_host_pacer, reset_host_pacers

    reset_host_pacers()
    try:
        p1 = get_host_pacer("https://www.yckceo.com/yuedu/rsss/json/id/1.json", 0.04)
        p2 = get_host_pacer("https://yckceo.com/yuedu/shuyuan/json/id/2.json", 0.04)
        assert p1 is p2

        timestamps: list[float] = []
        ts_lock = threading.Lock()

        def _timed_download(url: str, _timeout: int) -> Any:
            with ts_lock:
                timestamps.append(time.monotonic())
            return [{"sourceUrl": url, "sourceName": "S"}]

        def _run_one(kind: str):
            rec = SourceListRecord(
                url=f"https://www.yckceo.com/yuedu/{kind}/json/id/{{id}}.json",
                source_type="rss" if kind.startswith("rss") else "book",
                increment_start=0,
                increment_stop=10,
                increment_cursor=None,
            )
            page = YckceoIndexPage(page=1, ids=(3, 2, 1), total_count=3, total_pages=1)
            return collect_incremental_source_list(
                rec,
                mode="history_only",
                history_limit=3,
                max_workers=1,
                max_retries=0,
                retry_backoff_base=0.0,
                request_interval=0.04,
                download_fn=_timed_download,
                index_fetch_fn=lambda _p: page,
            )

        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=4) as ex:
            results = list(ex.map(_run_one, ("shuyuan", "shuyuans", "rss", "rsss")))
        elapsed = time.monotonic() - t0

        # 4 sources * 3 IDs = 12 total requests sharing ONE 0.04s host pacer -> >= 11 * 0.04s
        assert all(r.history_hits == 3 for r in results)
        assert len(timestamps) == 12
        assert elapsed >= 11 * 0.04 * 0.85

        # Verify penalize() pauses all threads on the same host
        p1.penalize(0.12)
        t_before = time.monotonic()
        p2.wait()
        assert time.monotonic() - t_before >= 0.09
    finally:
        reset_host_pacers()
