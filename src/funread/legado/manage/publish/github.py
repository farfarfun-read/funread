"""GitHub 静态订阅快照发布器（基于 fundrive GithubDrive，支持 SHA256 增量发布与旧目录清理）。"""

from __future__ import annotations

import posixpath
from dataclasses import dataclass
from typing import Any, Callable, Optional

import requests
from farlog import getLogger

from .snapshot import PublishConfig, SnapshotBundle, resolve_publish_config

try:
    from fundrive.drives.github import GithubDrive
except ImportError:  # pragma: no cover - fundrive 仅要求 Python >= 3.12
    GithubDrive = None

logger = getLogger("funread")


@dataclass(frozen=True)
class PublishReport:
    repo: str
    branch: str
    dist_dir: str
    release_id: str
    entry_url: str
    portal_url: str
    total_files: int
    uploaded: int
    skipped: int
    deleted: int
    legacy_deleted: int = 0


class GitHubPublisher:
    """把 `SnapshotBundle` 增量推送到 GitHub 仓库（如 `farfarfun-read/funread-cache`）。

    依赖可选包 ``fundrive``（要求 Python >= 3.12）。未安装时仅在真正构造
    ``GitHubPublisher`` 时抛出清晰的 ``ImportError``，不影响本地模块导入与离线测试。
    """

    def __init__(
        self,
        publish_config: Optional[PublishConfig] = None,
        *,
        drive: Optional[Any] = None,
    ) -> None:
        if drive is None and GithubDrive is None:
            raise ImportError(
                "GitHubPublisher 需要可选依赖 fundrive（Python >= 3.12）："
                "请执行 `pip install funread[publish]`"
            )
        self.config = publish_config or resolve_publish_config()
        if drive is not None:
            self.drive = drive
            return
        if not self.config.repo_owner or not self.config.repo_name:
            raise ValueError(f"无效的 GitHub 仓库配置：{self.config.repo!r}")
        self.drive = GithubDrive(access_token=self.config.github_token or None)
        self.drive.login(
            access_token=self.config.github_token or None,
            repo_owner=self.config.repo_owner,
            repo_name=self.config.repo_name,
            branch=self.config.branch,
        )

    def _remote_path(self, rel_path: str) -> str:
        rel = rel_path.lstrip("/")
        if self.config.normalized_dist_dir:
            return f"{self.config.normalized_dist_dir}/{rel}"
        return rel

    def fetch_remote_manifest(self) -> Optional[dict[str, Any]]:
        """拉取远端现有的 manifest.json 以支持 SHA256 增量发布（首次发布时返回 None）。"""
        url = f"{self.config.raw_base_url}manifest.json"
        headers: dict[str, str] = {"Accept": "application/json"}
        token = getattr(self.drive, "access_token", None) or self.config.github_token
        if token:
            headers["Authorization"] = f"token {token}"
        try:
            resp = requests.get(url, headers=headers, timeout=12)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, dict) else None
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"拉取远端 manifest.json 失败，将回退为全量发布：{exc}")
            return None

    def _delete_tree(self, remote_dir: str) -> int:
        """递归删除远端指定目录下的全部文件（用于清理旧版 funread/ 快照目录）。"""
        deleted = 0
        try:
            files = list(self.drive.get_file_list(remote_dir))
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"列出远端目录文件失败 ({remote_dir})：{exc}")
            files = []
        for f in files:
            fid = getattr(f, "fid", None) or (f.get("fid") if isinstance(f, dict) else None)
            if fid and self.drive.delete(fid):
                deleted += 1

        try:
            dirs = list(self.drive.get_dir_list(remote_dir))
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"列出远端目录子目录失败 ({remote_dir})：{exc}")
            dirs = []
        for d in dirs:
            fid = getattr(d, "fid", None) or (d.get("fid") if isinstance(d, dict) else None)
            if fid:
                deleted += self._delete_tree(fid)
        return deleted

    def publish(
        self,
        bundle: SnapshotBundle,
        *,
        force: bool = False,
        cleanup_legacy: bool = False,
        legacy_dir: str = "funread",
        on_progress: Optional[Callable[[int, int, str], None]] = None,
    ) -> PublishReport:
        """执行增量发布：仅上传内容有变化的文件，清理过期分片，最后原子更新 manifest.json。"""
        remote_manifest = None if force else self.fetch_remote_manifest()
        remote_files: dict[str, dict[str, Any]] = (
            remote_manifest.get("files", {})
            if isinstance(remote_manifest, dict) and isinstance(remote_manifest.get("files"), dict)
            else {}
        )
        local_index: dict[str, dict[str, Any]] = bundle.manifest.get("files", {})
        release_id = str(bundle.manifest.get("release_id") or "latest")

        # 决定需要上传与跳过的文件（manifest.json 放最后上传）
        non_manifest_paths = [p for p in sorted(bundle.files.keys()) if p != "manifest.json"]
        to_upload: list[str] = []
        skipped = 0
        for rel_path in non_manifest_paths:
            local_sha = (local_index.get(rel_path) or {}).get("sha256")
            remote_sha = (remote_files.get(rel_path) or {}).get("sha256")
            if not force and local_sha and remote_sha == local_sha:
                skipped += 1
            else:
                to_upload.append(rel_path)

        stale_paths = sorted(set(remote_files.keys()) - set(local_index.keys()))
        need_manifest = force or bool(to_upload) or bool(stale_paths) or remote_manifest is None
        if need_manifest and "manifest.json" in bundle.files:
            to_upload.append("manifest.json")
        elif "manifest.json" in bundle.files:
            skipped += 1

        total_ops = len(to_upload) + len(stale_paths)
        done_ops = 0
        uploaded = 0
        deleted = 0

        if on_progress:
            on_progress(
                0,
                max(total_ops, 1),
                f"准备同步：上传 {len(to_upload)} · 跳过 {skipped} · 清理 {len(stale_paths)}",
            )

        for rel_path in to_upload:
            remote_full = self._remote_path(rel_path)
            parent_dir = posixpath.dirname(remote_full)
            filename = posixpath.basename(remote_full)
            content_bytes = bundle.files[rel_path]
            self.drive.upload_file(
                filepath=None,
                fid=parent_dir,
                filename=filename,
                content=content_bytes,
                commit_message=f"publish({release_id}): update {remote_full}",
            )
            uploaded += 1
            done_ops += 1
            if on_progress:
                on_progress(
                    done_ops,
                    max(total_ops, 1),
                    f"已上传 {uploaded}/{len(to_upload)} · 跳过 {skipped} · 清理 {deleted}",
                )

        for rel_path in stale_paths:
            remote_full = self._remote_path(rel_path)
            if self.drive.delete(remote_full):
                deleted += 1
            done_ops += 1
            if on_progress:
                on_progress(
                    done_ops,
                    max(total_ops, 1),
                    f"已上传 {uploaded} · 跳过 {skipped} · 已清理 {deleted}/{len(stale_paths)}",
                )

        legacy_deleted = 0
        if (
            cleanup_legacy
            and legacy_dir
            and legacy_dir.strip("/") != self.config.normalized_dist_dir
        ):
            legacy_deleted = self._delete_tree(legacy_dir.strip("/"))

        return PublishReport(
            repo=self.config.repo,
            branch=self.config.branch,
            dist_dir=self.config.normalized_dist_dir,
            release_id=release_id,
            entry_url=self.config.entry_url,
            portal_url=self.config.portal_url,
            total_files=len(bundle.files),
            uploaded=uploaded,
            skipped=skipped,
            deleted=deleted,
            legacy_deleted=legacy_deleted,
        )
