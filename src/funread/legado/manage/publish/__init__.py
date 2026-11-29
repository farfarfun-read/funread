"""B 端源池静态订阅发布模块（纯 GitHub 分片快照 + 双端导入 HTML + 自更新主入口）。"""

from .github import GitHubPublisher, PublishReport
from .snapshot import (
    DEFAULT_DIST_DIR,
    DEFAULT_PART_MAX_BYTES,
    DEFAULT_PART_MAX_ITEMS,
    DEFAULT_PUBLISH_BRANCH,
    DEFAULT_PUBLISH_REPO,
    ENTRY_SCHEMA_VERSION,
    BucketStats,
    PublishConfig,
    SnapshotBundle,
    SnapshotPreview,
    build_publish_snapshot,
    is_github_publish_configured,
    preview_publish_snapshot,
    resolve_publish_config,
)

__all__ = [
    "BucketStats",
    "DEFAULT_DIST_DIR",
    "DEFAULT_PART_MAX_BYTES",
    "DEFAULT_PART_MAX_ITEMS",
    "DEFAULT_PUBLISH_BRANCH",
    "DEFAULT_PUBLISH_REPO",
    "ENTRY_SCHEMA_VERSION",
    "GitHubPublisher",
    "PublishConfig",
    "PublishReport",
    "SnapshotBundle",
    "SnapshotPreview",
    "build_publish_snapshot",
    "is_github_publish_configured",
    "preview_publish_snapshot",
    "resolve_publish_config",
]
