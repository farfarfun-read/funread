"""覆盖合并/校验任务入口的 config 解析容错路径。

``MergeSourceTask``/``CheckSourceStatusTask`` 解析数据库地址与缓存根目录时走
``funread.base.config`` 的 ``resolve_database_url``/``resolve_cache_root``
而不是直读 funsecret。静态订阅发布器 ``SnapshotBuilder`` / ``GitHubPublisher``
的完整测试见 ``tests/test_publish_snapshot.py``。
"""

import funsecret
import pytest

import funread.base.config as config
import funread.legado.manage.source.check.task as check_module
import funread.legado.manage.source.merge.task as merge_module

# ---------------------------------------------------------------------------
# MergeSourceTask / CheckSourceStatusTask 的 read_secret 容错路径
# ---------------------------------------------------------------------------


class _NoopMerger:
    """满足 SourceMerger 协议但从不被调用的占位实现（limit=0 不会触发合并）。"""

    def merge_sources(self, source_type, hostname, versions):
        raise AssertionError("merge_sources should not be called when limit=0")


def test_merge_source_task_runs_without_configured_database(monkeypatch, tmp_path):
    def _raise_key_error(**kwargs):
        raise KeyError("not configured")

    monkeypatch.setattr(merge_module, "read_secret", _raise_key_error)

    task = merge_module.MergeSourceTask(path=str(tmp_path))
    stats = task.run_rss(merger=_NoopMerger(), limit=0)

    assert stats == {"processed": 0, "merged": 0, "skipped": 0, "failed": 0}


def test_merge_source_task_rejects_unsupported_source_type(tmp_path):
    task = merge_module.MergeSourceTask(path=str(tmp_path))
    with pytest.raises(ValueError, match="Unsupported source type"):
        task.run_source(source_type="unknown")


def test_check_source_status_task_runs_without_configured_database(monkeypatch, tmp_path):
    """secret 没配时任务也要能跑完，不能抛。

    任务本身不再直读 funsecret —— 直读会绕过 config.toml，本地跑一次
    探活就写到生产库里。所以这里 patch 的是 ``config`` 真正用的那个接缝，并把兜底
    路径也指到 tmp_path，避免测试往真实的 ~/.cache 里建库。
    """

    def _raise_value_error(**kwargs):
        raise ValueError("not configured")

    fallback = tmp_path / "fallback" / "funread.db"
    config.clear_overrides()
    monkeypatch.setattr(funsecret, "read_secret", _raise_value_error)
    monkeypatch.setattr(config, "DEFAULT_DATABASE_PATH", fallback)
    monkeypatch.setattr(config, "DEFAULT_DATABASE_URL", f"sqlite:///{fallback}")

    task = check_module.CheckSourceStatusTask(path=str(tmp_path))
    stats = task.run_book(limit=0)

    assert stats == {"processed": 0, "available": 0, "unavailable": 0, "failed": 0}


def test_check_source_status_task_rejects_unsupported_source_type(tmp_path):
    task = check_module.CheckSourceStatusTask(path=str(tmp_path))
    with pytest.raises(ValueError, match="Unsupported source type"):
        task.run_source(source_type="unknown")
