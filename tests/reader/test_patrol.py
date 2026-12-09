"""Tests for independent concurrent source-pool patrol and conflict L1 racing."""

from __future__ import annotations

import pytest

from funread.legado.reader import (
    CandidateProbeResult,
    SourceRegistry,
    list_source_candidates,
    patrol,
    patrol_conflict_sites,
    patrol_source_pool,
    set_source_manual_lock,
    storage,
)


def _book(idx: int, *, search_url: str = "/search?q={{key}}", host: str | None = None) -> dict:
    domain = host or f"patrol-{idx}.example.com"
    return {
        "bookSourceName": f"巡检书源-{idx}",
        "bookSourceUrl": f"https://{domain}",
        "searchUrl": search_url,
        "ruleSearch": {"bookList": ".item", "name": "h3@text", "bookUrl": "a@href"},
        "ruleBookInfo": {"tocUrl": "#toc@href"},
        "ruleToc": {"chapterList": ".chap", "chapterName": "a@text", "chapterUrl": "a@href"},
        "ruleContent": {"content": "#content@text"},
    }


@pytest.fixture
def db_url(tmp_path):
    return f"sqlite:///{tmp_path / 'patrol.db'}"


def test_patrol_source_pool_concurrent_probe_and_auto_disable(tmp_path, db_url, monkeypatch):
    reg = SourceRegistry(cache_root=str(tmp_path / "hubs"), source_type="book", database_url=db_url)
    assert reg.ingest([[_book(1), _book(2), _book(3)]], origin_label="seed") == 3
    prefs = storage.list_source_prefs("book", database_url=db_url)
    # 锁定 3 号源，即使探测失败也不应被自动停用
    set_source_manual_lock("book", prefs[2].url_id, True, database_url=db_url)

    def fake_probe(raw, source_type="book", keyword="斗破"):
        if "patrol-1" in str(raw.get("bookSourceUrl", "")):
            return CandidateProbeResult(
                ok=True, stage="content", elapsed_ms=90, summary="正文 1000 字", stages_passed=4
            )
        return CandidateProbeResult(
            ok=False, stage="search", elapsed_ms=300, error="timeout", stages_passed=0
        )

    monkeypatch.setattr(patrol, "probe_source_rules", fake_probe)

    rep = patrol_source_pool(
        "book",
        limit=10,
        workers=3,
        untested_only=True,
        domain_cooldown_s=0.0,
        disable_after_failures=1,
        database_url=db_url,
    )
    assert rep.probed == 3
    assert rep.passed == 1
    assert rep.failed == 2
    assert rep.disabled == 1  # 仅 2 号源自动停用，3 号锁定源保持启用

    after = {
        p.url_id: p
        for p in storage.list_source_prefs("book", enabled_only=False, database_url=db_url)
    }
    assert after[prefs[0].url_id].last_test_ok is True
    assert after[prefs[0].url_id].enabled is True
    assert after[prefs[1].url_id].last_test_ok is False
    assert after[prefs[1].url_id].enabled is False
    assert after[prefs[2].url_id].last_test_ok is False
    assert after[prefs[2].url_id].enabled is True


def test_patrol_reserves_room_for_retesting_while_new_sources_remain(db_url, monkeypatch):
    seeds = [
        {"source_type": "book", "url_id": uid, "source_json": _book(uid)} for uid in range(1, 9)
    ]
    storage.upsert_source_prefs(seeds, database_url=db_url)
    storage.record_source_test("book", 8, ok=True, database_url=db_url)
    storage.record_source_test("book", 7, ok=True, database_url=db_url)
    monkeypatch.setattr(
        patrol,
        "probe_source_rules",
        lambda *args, **kwargs: CandidateProbeResult(ok=True, stage="content", elapsed_ms=1),
    )

    report = patrol_source_pool(
        "book", limit=5, workers=1, untested_only=False, database_url=db_url
    )
    rows = {
        row.url_id: row.test_count for row in storage.list_source_prefs("book", database_url=db_url)
    }

    assert report.passed == 5
    assert [rows[uid] for uid in range(1, 9)] == [1, 1, 1, 1, 0, 0, 1, 2]


def test_patrol_conflict_sites_races_promotes_winner_and_rejects_loser(
    tmp_path, db_url, monkeypatch
):
    reg = SourceRegistry(cache_root=str(tmp_path / "hubs"), source_type="book", database_url=db_url)
    good = _book(1, search_url="/good/search?q={{key}}", host="race.example.com")
    bad = _book(1, search_url="/broken/search?q={{key}}", host="race.example.com")
    assert reg.ingest([[good, bad]], origin_label="seed") == 1
    uid = storage.list_source_prefs("book", database_url=db_url)[0].url_id

    def fake_race(candidates, source_type="book", keyword="斗破", max_workers=4):
        out = []
        for cid, raw, _ in candidates:
            ok = raw.get("searchUrl") == "/good/search?q={{key}}"
            out.append(
                (
                    cid,
                    CandidateProbeResult(
                        ok=ok,
                        stage="content" if ok else "search",
                        elapsed_ms=80 if ok else 400,
                        summary="正文 800 字" if ok else "",
                        error="" if ok else "搜索空",
                        stages_passed=4 if ok else 0,
                    ),
                )
            )
        out.sort(key=lambda pair: (0 if pair[1].ok else 1, pair[1].elapsed_ms))
        return out

    monkeypatch.setattr(patrol, "race_candidate_rules", fake_race)

    rep = patrol_conflict_sites(
        "book",
        limit=10,
        workers=2,
        reject_failed=True,
        lock_winners=False,
        database_url=db_url,
    )
    assert rep.sites_processed == 1
    assert rep.resolved_l1 == 1
    assert rep.rejected_candidates == 1

    active = list_source_candidates("book", uid, include_rejected=False, database_url=db_url)
    assert len(active) == 1
    assert active[0].status == "promoted"
    pref = storage.list_source_prefs("book", database_url=db_url)[0]
    assert pref.last_test_ok is True
