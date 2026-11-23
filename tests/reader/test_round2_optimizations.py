"""第二轮后端优化测试：批量已读统计消除 N+1、OPML SSRF 拦截、SourceRegistry 有界 LRU 缓存。"""

from concurrent.futures import ThreadPoolExecutor

from funread.base import config
from funread.legado.reader import storage
from funread.legado.reader.registry import SourceRegistry
from funread.legado.reader.rss_service import RssService


def test_subscriptions_batches_read_counts_without_n_plus_one(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "_INITIALIZED_DATABASES", set())
    db_url = f"sqlite:///{tmp_path / 'rss-batch.db'}"
    config.set_overrides(database_url=db_url)
    storage.init_reader_db(db_url)

    sub1 = storage.upsert_subscription(
        {"kind": "feed", "feed_url": "https://a.example.com/rss", "title": "A"},
        user_id=1,
        database_url=db_url,
    )
    sub2 = storage.upsert_subscription(
        {"kind": "feed", "feed_url": "https://b.example.com/rss", "title": "B"},
        user_id=1,
        database_url=db_url,
    )
    storage.set_article_state(sub1, "k1", user_id=1, read=True, database_url=db_url)
    storage.set_article_state(sub1, "k2", user_id=1, read=True, database_url=db_url)
    storage.set_article_state(sub2, "k3", user_id=1, read=False, database_url=db_url)

    #  断言逐条 count_read 不会被调用
    def forbid_single(*args, **kwargs):
        raise AssertionError("subscriptions() 不应再逐条调用 count_read()")

    monkeypatch.setattr(storage, "count_read", forbid_single)
    svc = RssService(database_url=db_url)
    items = {item["sub_id"]: item for item in svc.subscriptions(user_id=1)}
    assert items[sub1]["read_count"] == 2
    assert items[sub2]["read_count"] == 0


def test_import_opml_skips_private_and_loopback_urls(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "_INITIALIZED_DATABASES", set())
    db_url = f"sqlite:///{tmp_path / 'opml-ssrf.db'}"
    config.set_overrides(database_url=db_url)
    storage.init_reader_db(db_url)

    opml = """<?xml version="1.0" encoding="UTF-8"?>
    <opml version="2.0"><body>
      <outline text="Public" xmlUrl="https://blog.example.com/feed.xml" />
      <outline text="Loopback" xmlUrl="http://127.0.0.1:18811/api/v1/sources" />
      <outline text="LAN" xmlUrl="http://192.168.1.10/rss" />
      <outline text="Metadata" xmlUrl="http://169.254.169.254/latest/meta-data/" />
    </body></opml>
    """
    svc = RssService(database_url=db_url)
    report = svc.import_opml(opml, user_id=1)
    assert report == {"imported": 1, "skipped": 3, "total": 4}
    subs = svc.subscriptions(user_id=1)
    assert [s["feed_url"] for s in subs] == ["https://blog.example.com/feed.xml"]


def test_registry_spec_cache_is_bounded_and_thread_safe(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "_INITIALIZED_DATABASES", set())
    monkeypatch.setattr("funread.legado.reader.registry.MAX_SPEC_CACHE", 4)
    db_url = f"sqlite:///{tmp_path / 'registry-lru.db'}"
    config.set_overrides(database_url=db_url)
    storage.init_reader_db(db_url)

    records = [
        {
            "source_type": "book",
            "url_id": i,
            "name": f"源 {i}",
            "source_json": {
                "bookSourceName": f"源 {i}",
                "bookSourceUrl": f"https://s{i}.example.com",
            },
            "enabled": True,
            "is_complete": True,
        }
        for i in range(1, 12)
    ]
    storage.upsert_source_prefs(records, database_url=db_url)
    registry = SourceRegistry(cache_root=str(tmp_path), source_type="book", database_url=db_url)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(registry.load_spec, list(range(1, 12)) * 3))
    assert all(spec is not None for spec in results)
    assert len(registry._specs) <= 4


def test_shelf_batches_progress_without_n_plus_one(tmp_path, monkeypatch):
    from funread.legado.reader.service import ReaderService

    monkeypatch.setattr(storage, "_INITIALIZED_DATABASES", set())
    db_url = f"sqlite:///{tmp_path / 'shelf-batch.db'}"
    config.set_overrides(database_url=db_url)
    storage.init_reader_db(db_url)

    k1 = storage.upsert_shelf_book(
        {"name": "书一", "author": "甲", "chapter_count": 10}, user_id=1, database_url=db_url
    )
    k2 = storage.upsert_shelf_book(
        {"name": "书二", "author": "乙", "chapter_count": 5}, user_id=1, database_url=db_url
    )
    storage.save_progress(
        k1, chapter_index=3, chapter_name="第四章", user_id=1, database_url=db_url
    )

    def forbid_single(*args, **kwargs):
        raise AssertionError("shelf() 不应再逐本调用 get_progress()")

    monkeypatch.setattr(storage, "get_progress", forbid_single)
    svc = ReaderService(database_url=db_url)
    books = {item["book_key"]: item for item in svc.shelf(user_id=1)}
    assert books[k1]["progress"]["chapter_index"] == 3
    assert books[k1]["unread"] == 6
    assert books[k2]["progress"] is None
    assert books[k2]["unread"] == 5


def test_download_chapters_checks_cached_indexes_once(tmp_path, monkeypatch):
    from funread.legado.engine import Chapter
    from funread.legado.reader.service import ReaderService

    monkeypatch.setattr(storage, "_INITIALIZED_DATABASES", set())
    db_url = f"sqlite:///{tmp_path / 'download-batch.db'}"
    config.set_overrides(database_url=db_url)
    storage.init_reader_db(db_url)

    storage.save_cached_chapter(
        "bk1", 0, "https://e.example/0", "第一章", "正文一", database_url=db_url
    )
    storage.save_cached_chapter(
        "bk1", 1, "https://e.example/1", "第二章", "正文二", database_url=db_url
    )

    def forbid_get_cached(*args, **kwargs):
        raise AssertionError("已缓存章节不应逐条调用 get_cached_chapter()")

    monkeypatch.setattr(storage, "get_cached_chapter", forbid_get_cached)
    svc = ReaderService(database_url=db_url)
    stats = svc.download_chapters(
        "bk1",
        1,
        [
            Chapter(index=0, name="第一章", url="https://e.example/0"),
            Chapter(index=1, name="第二章", url="https://e.example/1"),
        ],
        interval=0,
    )
    assert stats == {"total": 2, "downloaded": 0, "cached": 2, "failed": 0}


def test_explore_sources_filter_is_case_insensitive(tmp_path, monkeypatch):
    from funread.legado.reader.service import ReaderService

    monkeypatch.setattr(storage, "_INITIALIZED_DATABASES", set())
    db_url = f"sqlite:///{tmp_path / 'explore-ci.db'}"
    config.set_overrides(database_url=db_url)
    storage.init_reader_db(db_url)

    storage.upsert_source_prefs(
        [
            {
                "source_type": "book",
                "url_id": 10,
                "name": "NovelHub",
                "source_json": {
                    "bookSourceName": "NovelHub",
                    "bookSourceUrl": "https://novel.example.com",
                    "exploreUrl": "玄幻::https://novel.example.com/xuanhuan",
                    "ruleExplore": {
                        "bookList": "class.item",
                        "name": "tag.a@text",
                        "bookUrl": "tag.a@href",
                    },
                },
                "enabled": True,
                "is_complete": True,
                "has_explore": True,
            }
        ],
        database_url=db_url,
    )
    svc = ReaderService(cache_root=str(tmp_path), database_url=db_url)
    assert svc.explore_sources(q="novel")["total"] == 1
    assert svc.explore_sources(q="HUB")["total"] == 1
