"""Tests for two-phase incremental-first + reverse history backfill collection."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, inspect, text

from funread.legado.manage.source import (
    SourceListRecord,
    collect_incremental_source_list,
    init_source_db,
    is_incremental_source,
)
from funread.legado.manage.source.storage import _migrate_source_list_records_table


def _fake_repo(data: dict[int, Any]):
    calls: list[int] = []

    def _download(url: str, _timeout: int) -> Any:
        sid = int(url.rsplit("/", 1)[-1].removesuffix(".json"))
        calls.append(sid)
        if sid not in data:
            raise json.JSONDecodeError("not json", "<html>跳转提示</html>", 0)
        return data[sid]

    return _download, calls


def test_two_phase_incremental_first_then_reverse_history() -> None:
    # Existing known range is [0, 10). New IDs exist at 10 and 12 (with hole at 11).
    # History has valid IDs at 9, 7, 5, 2, 0; ID 8 returns empty list (treated as miss).
    repo = {
        0: [{"bookSourceUrl": "https://s0.example"}],
        2: [{"bookSourceUrl": "https://s2.example"}],
        5: [{"bookSourceUrl": "https://s5a.example"}, {"bookSourceUrl": "https://s5b.example"}],
        7: [{"bookSourceUrl": "https://s7.example"}],
        8: [],  # empty list should count as a miss
        9: [{"bookSourceUrl": "https://s9.example"}],
        10: [{"bookSourceUrl": "https://s10.example"}],
        12: [{"bookSourceUrl": "https://s12a.example"}, {"bookSourceUrl": "https://s12b.example"}],
    }
    fetcher, calls = _fake_repo(repo)
    record = SourceListRecord(
        url="https://www.yckceo.com/yuedu/shuyuan/json/id/{id}.json",
        source_type="book",
        increment_start=0,
        increment_stop=10,
        increment_cursor=None,
    )
    assert is_incremental_source(record) is True

    batches: list[tuple[list[Any], int, int | None]] = []
    progress_events: list[tuple[int, int, str]] = []

    result = collect_incremental_source_list(
        record,
        mode="incremental_and_history",
        history_limit=4,
        max_new_ids=50,
        max_consecutive_misses=3,
        max_workers=1,
        download_fn=fetcher,
        on_batch=lambda payloads, stop, cursor: batches.append((list(payloads), stop, cursor)),
        on_progress=lambda done, total, detail: progress_events.append((done, total, detail)),
    )

    # Phase 1 runs FIRST: probes 10 (hit), 11 (miss 1), 12 (hit), 13..15 (3 consecutive misses -> stop)
    assert calls[:6] == [10, 11, 12, 13, 14, 15]
    # Phase 2 runs SECOND: sweeps downward from original_stop - 1 = 9 for history_limit=4 -> 9, 8, 7, 6
    assert calls[6:] == [9, 8, 7, 6]

    assert result.original_stop == 10
    assert result.new_stop == 13  # max valid id 12 + 1
    assert result.new_probed == 6
    assert result.new_hits == 2
    assert result.new_items == 3  # 1 from id=10, 2 from id=12
    assert result.history_probed == 4
    assert result.history_hits == 2  # id=9 and id=7 (id=8 is [], id=6 missing)
    assert result.history_items == 2
    assert result.new_cursor == 6
    assert result.history_done is False
    assert batches  # streamed incrementally
    assert progress_events


def test_resumable_reverse_history_backfill_until_complete() -> None:
    repo = {
        0: [{"sourceUrl": "https://r0.example"}],
        1: [{"sourceUrl": "https://r1.example"}],
        3: [{"sourceUrl": "https://r3.example"}],
        5: [{"sourceUrl": "https://r5.example"}],
    }
    fetcher, calls = _fake_repo(repo)
    record = SourceListRecord(
        url="https://www.yckceo.com/yuedu/rss/json/id/{id}.json",
        source_type="rss",
        increment_start=0,
        increment_stop=6,
        increment_cursor=None,
    )

    # Run 1: history_limit=3 -> sweeps 5, 4, 3; cursor becomes 3
    r1 = collect_incremental_source_list(
        record,
        mode="history_only",
        history_limit=3,
        max_workers=2,
        download_fn=fetcher,
    )
    assert r1.new_probed == 0
    assert r1.history_probed == 3
    assert r1.history_hits == 2  # 5 and 3
    assert r1.new_cursor == 3
    assert r1.history_done is False

    # Run 2: resume from cursor=3 with history_limit=3 -> sweeps 2, 1, 0; cursor becomes 0 (done)
    record.increment_cursor = r1.new_cursor
    r2 = collect_incremental_source_list(
        record,
        mode="history_only",
        history_limit=3,
        max_workers=2,
        download_fn=fetcher,
    )
    assert r2.history_probed == 3
    assert r2.history_hits == 2  # 1 and 0
    assert r2.new_cursor == 0
    assert r2.history_done is True

    # Run 3: cursor is already at start (0) -> Phase 2 is a no-op
    record.increment_cursor = r2.new_cursor
    calls.clear()
    r3 = collect_incremental_source_list(
        record,
        mode="history_only",
        history_limit=3,
        max_workers=2,
        download_fn=fetcher,
    )
    assert calls == []
    assert r3.history_probed == 0
    assert r3.history_done is True


def test_incremental_only_mode_preserves_cursor_and_stops_on_budget() -> None:
    repo = {i: [{"bookSourceUrl": f"https://s{i}.example"}] for i in range(100, 120)}
    fetcher, _calls = _fake_repo(repo)
    record = SourceListRecord(
        url="https://example.com/{id}.json",
        source_type="book",
        increment_start=0,
        increment_stop=100,
        increment_cursor=50,
    )

    result = collect_incremental_source_list(
        record,
        mode="incremental_only",
        max_new_ids=5,
        max_consecutive_misses=10,
        max_workers=2,
        download_fn=fetcher,
    )
    assert result.new_probed == 5
    assert result.new_hits == 5
    assert result.new_stop == 105
    assert result.history_probed == 0
    assert result.new_cursor == 50
    assert result.history_done is False


def test_collect_incremental_rejects_invalid_record() -> None:
    record = SourceListRecord(
        url="https://example.com/plain.json",
        source_type="book",
    )
    assert is_incremental_source(record) is False
    with pytest.raises(ValueError, match="incrementing sources"):
        collect_incremental_source_list(record)


def test_source_list_migration_adds_increment_cursor(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy.db"
    db_url = f"sqlite:///{db_path}"
    engine = create_engine(db_url, future=True)
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE source_list_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url VARCHAR(1024) NOT NULL UNIQUE,
                    source_type VARCHAR(32) NOT NULL,
                    source_count INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    last_queried_at TIMESTAMP NOT NULL
                )
                """
            )
        )

    _migrate_source_list_records_table(engine)
    cols = {c["name"] for c in inspect(engine).get_columns("source_list_records")}
    assert "increment_start" in cols
    assert "increment_stop" in cols
    assert "increment_cursor" in cols

    # Also verify full init_source_db works idempotently on a fresh DB
    fresh_url = f"sqlite:///{tmp_path / 'fresh.db'}"
    init_source_db(database_url=fresh_url)
    fresh_cols = {
        c["name"]
        for c in inspect(create_engine(fresh_url, future=True)).get_columns("source_list_records")
    }
    assert "increment_cursor" in fresh_cols


def test_transient_errors_retry_and_protect_cursor_from_skipping() -> None:
    import requests

    from funread.legado.manage.source.storage import _classify_fetch_error

    # Verify error classification: rate-limit HTML vs genuine missing HTML
    kind_missing, _, _ = _classify_fetch_error(
        json.JSONDecodeError("x", "<html><p class='error'>数据不存在或已删除</p></html>", 0)
    )
    assert kind_missing == "missing"
    kind_rate, retryable, _ = _classify_fetch_error(
        json.JSONDecodeError("x", "<html>请求过于频繁，请稍后再试</html>", 0)
    )
    assert (kind_rate, retryable) == ("error", True)

    # Simulate: id=9 succeeds, id=8 fails transiently once then succeeds on retry,
    # id=7 always times out -> cursor MUST NOT skip past id=7!
    attempts: dict[int, int] = {}

    def _flaky_download(url: str, _timeout: int) -> Any:
        sid = int(url.rsplit("/", 1)[-1].removesuffix(".json"))
        attempts[sid] = attempts.get(sid, 0) + 1
        if sid == 9:
            return [{"sourceUrl": "https://r9.example"}]
        if sid == 8:
            if attempts[sid] == 1:
                raise requests.Timeout("transient timeout")
            return [{"sourceUrl": "https://r8.example"}]
        if sid == 7:
            raise requests.Timeout("persistent timeout")
        return [{"sourceUrl": f"https://r{sid}.example"}]

    record = SourceListRecord(
        url="https://www.yckceo.com/yuedu/rsss/json/id/{id}.json",
        source_type="rss",
        increment_start=0,
        increment_stop=10,
        increment_cursor=None,
    )
    result = collect_incremental_source_list(
        record,
        mode="history_only",
        history_limit=5,
        max_workers=1,
        max_retries=1,
        retry_backoff_base=0.0,
        request_interval=0.0,
        max_consecutive_errors=5,
        download_fn=_flaky_download,
    )
    # id=9 hit, id=8 retried & hit, id=7 failed -> safe_cursor stops at 8 (so next run retries 7!)
    assert attempts[8] == 2
    assert attempts[7] == 2
    assert result.history_hits == 4  # 9, 8, 6, 5 all ingested (no wasted work)
    assert result.history_errors == 1
    assert result.new_cursor == 8  # will retry 7 on next run!
    assert result.history_done is False
    assert result.sample_errors


def test_consecutive_errors_trip_circuit_breaker_without_advancing_cursor() -> None:
    import requests

    def _always_blocked(_url: str, _timeout: int) -> Any:
        raise requests.ConnectionError("proxy blocked")

    record = SourceListRecord(
        url="https://www.yckceo.com/yuedu/rsss/json/id/{id}.json",
        source_type="rss",
        increment_start=0,
        increment_stop=200,
        increment_cursor=None,
    )
    result = collect_incremental_source_list(
        record,
        mode="history_only",
        history_limit=200,
        max_workers=1,
        max_retries=0,
        retry_backoff_base=0.0,
        request_interval=0.0,
        max_consecutive_errors=4,
        download_fn=_always_blocked,
    )
    assert result.aborted_by_errors is True
    assert result.history_errors >= 4
    assert result.new_cursor is None  # did NOT advance cursor past failed IDs!
    assert result.history_done is False


def test_add_source_detail_urls_batch(tmp_path: Path) -> None:
    from funread.legado.manage.source import add_source_detail_urls_batch

    db_url = f"sqlite:///{tmp_path / 'batch.db'}"
    first = add_source_detail_urls_batch(
        ["a.example", "b.example", "a.example"], "book", database_url=db_url
    )
    assert set(first.keys()) == {"a.example", "b.example"}
    assert first["a.example"] != first["b.example"]

    second = add_source_detail_urls_batch(["b.example", "c.example"], "book", database_url=db_url)
    assert second["b.example"] == first["b.example"]
    assert second["c.example"] not in first.values()
