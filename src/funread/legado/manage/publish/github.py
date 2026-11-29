"""GitHub 静态订阅快照发布器（复用 fundrive GithubDrive，基于 Git Data API 单 Commit 原子发布）。

为什么不用 Contents API 逐文件上传/删除：
- Contents API 每上传或删除 1 个文件就会产生 1 次独立 Git Commit；
- 一次发布几十个分片 + 清理旧目录会瞬间触发几十上百次 GitHub Actions / Pages 构建。
改用 GitHub Git Data API（blobs → tree → commit → ref）后，无论变动多少文件，
每次发布永远只产生 **1 次原子 Commit**（无变动时 0 Commit），同时仍完全复用
`fundrive.GithubDrive` 的登录、`funsecret` Token 与连接会话。
"""

from __future__ import annotations

import base64
import posixpath
from concurrent.futures import ThreadPoolExecutor, as_completed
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
    commit_sha: str = ""


class GitHubPublisher:
    """把 `SnapshotBundle` 以单 Commit 原子增量方式推送到 GitHub 仓库。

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

    def _supports_git_data_api(self) -> bool:
        return bool(
            getattr(self.drive, "session", None) is not None
            and getattr(self.drive, "base_url", None)
            and getattr(self.drive, "headers", None)
            and getattr(self.drive, "repo_str", None)
        )

    def _api_request(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        timeout: int = 30,
    ) -> dict[str, Any]:
        base_url = str(self.drive.base_url).rstrip("/")
        repo_str = str(self.drive.repo_str)
        url = f"{base_url}/repos/{repo_str}/{path.lstrip('/')}"
        resp = self.drive.session.request(
            method,
            url,
            headers=self.drive.headers,
            json=json_body,
            timeout=timeout,
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"GitHub Git Data API 请求失败 ({method} {path}): HTTP {resp.status_code} {resp.text[:300]}"
            )
        return resp.json()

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

    def _delete_tree_contents_api(self, remote_dir: str) -> int:
        """兼容模式（自定义 mock drive）：逐文件递归删除远端旧目录。"""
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
                deleted += self._delete_tree_contents_api(fid)
        return deleted

    def _publish_atomic_git_data_api(
        self,
        bundle: SnapshotBundle,
        *,
        to_upload: list[str],
        stale_paths: list[str],
        skipped: int,
        release_id: str,
        cleanup_legacy: bool,
        legacy_dir: str,
        on_progress: Optional[Callable[[int, int, str], None]],
    ) -> PublishReport:
        """通过 Git Data API 把所有增删改合并为单一原子 Commit 推送到目标分支。"""
        branch = getattr(self.drive, "branch", None) or self.config.branch
        ref_data = self._api_request("GET", f"git/ref/heads/{branch}")
        head_commit_sha = str(ref_data["object"]["sha"])
        commit_data = self._api_request("GET", f"git/commits/{head_commit_sha}")
        base_tree_sha = str(commit_data["tree"]["sha"])

        # 一次性递归列树，精确找出远端需要删除的过期文件与旧目录文件
        legacy_delete_paths: list[str] = []
        clean_legacy_prefix = legacy_dir.strip("/")
        existing_remote_blobs: set[str] = set()
        if stale_paths or (
            cleanup_legacy
            and clean_legacy_prefix
            and clean_legacy_prefix != self.config.normalized_dist_dir
        ):
            tree_listing = self._api_request("GET", f"git/trees/{base_tree_sha}?recursive=1")
            for entry in tree_listing.get("tree", []):
                if entry.get("type") != "blob":
                    continue
                path = str(entry.get("path") or "")
                existing_remote_blobs.add(path)
                if (
                    cleanup_legacy
                    and clean_legacy_prefix
                    and clean_legacy_prefix != self.config.normalized_dist_dir
                    and (path == clean_legacy_prefix or path.startswith(f"{clean_legacy_prefix}/"))
                ):
                    legacy_delete_paths.append(path)

        stale_remote_paths = [
            self._remote_path(p)
            for p in stale_paths
            if not existing_remote_blobs or self._remote_path(p) in existing_remote_blobs
        ]
        legacy_delete_paths = sorted(set(legacy_delete_paths) - set(stale_remote_paths))

        # 若既没有上传文件也没有待删文件，直接 0 Commit 返回
        if not to_upload and not stale_remote_paths and not legacy_delete_paths:
            if on_progress:
                on_progress(1, 1, f"无文件变更，已跳过提交（跳过 {skipped} 个未变文件）")
            return PublishReport(
                repo=self.config.repo,
                branch=branch,
                dist_dir=self.config.normalized_dist_dir,
                release_id=release_id,
                entry_url=self.config.entry_url,
                portal_url=self.config.portal_url,
                total_files=len(bundle.files),
                uploaded=0,
                skipped=skipped,
                deleted=0,
                legacy_deleted=0,
                commit_sha=head_commit_sha,
            )

        total_steps = len(to_upload) + 2  # 创建各 blob + 构建 tree/commit + 更新 ref
        done_steps = 0
        if on_progress:
            on_progress(
                0,
                total_steps,
                f"准备单 Commit 原子发布：上传 {len(to_upload)} · 跳过 {skipped} · "
                f"清理过期 {len(stale_remote_paths)} · 清理旧目录 {len(legacy_delete_paths)}",
            )

        # 并发创建 blob（最大 4 并发，避免触发 GitHub 二级限流）
        blob_shas: dict[str, str] = {}

        def _create_blob(rel_path: str) -> tuple[str, str]:
            encoded = base64.b64encode(bundle.files[rel_path]).decode("ascii")
            res = self._api_request(
                "POST",
                "git/blobs",
                json_body={"content": encoded, "encoding": "base64"},
            )
            return rel_path, str(res["sha"])

        if to_upload:
            workers = max(1, min(4, len(to_upload)))
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(_create_blob, rel) for rel in to_upload]
                for future in as_completed(futures):
                    rel_path, sha = future.result()
                    blob_shas[rel_path] = sha
                    done_steps += 1
                    if on_progress:
                        on_progress(
                            done_steps,
                            total_steps,
                            f"已写入对象 {len(blob_shas)}/{len(to_upload)} · 跳过 {skipped}",
                        )

        tree_entries: list[dict[str, Any]] = []
        for rel_path in to_upload:
            tree_entries.append(
                {
                    "path": self._remote_path(rel_path),
                    "mode": "100644",
                    "type": "blob",
                    "sha": blob_shas[rel_path],
                }
            )
        for remote_path in stale_remote_paths + legacy_delete_paths:
            tree_entries.append(
                {
                    "path": remote_path,
                    "mode": "100644",
                    "type": "blob",
                    "sha": None,
                }
            )

        new_tree = self._api_request(
            "POST",
            "git/trees",
            json_body={"base_tree": base_tree_sha, "tree": tree_entries},
        )
        done_steps += 1
        if on_progress:
            on_progress(done_steps, total_steps, "正在生成单一原子 Commit 并推送分支…")

        total_removed = len(stale_remote_paths) + len(legacy_delete_paths)
        commit_msg = f"publish({release_id}): sync {len(to_upload)} files" + (
            f", remove {total_removed} files" if total_removed else ""
        )
        new_commit = self._api_request(
            "POST",
            "git/commits",
            json_body={
                "message": commit_msg,
                "tree": str(new_tree["sha"]),
                "parents": [head_commit_sha],
            },
        )
        new_commit_sha = str(new_commit["sha"])
        self._api_request(
            "PATCH",
            f"git/refs/heads/{branch}",
            json_body={"sha": new_commit_sha, "force": False},
        )
        done_steps += 1
        if on_progress:
            on_progress(
                done_steps,
                total_steps,
                f"原子发布完成（单 Commit {new_commit_sha[:7]}）：上传 {len(to_upload)} · "
                f"跳过 {skipped} · 清理 {total_removed}",
            )

        return PublishReport(
            repo=self.config.repo,
            branch=branch,
            dist_dir=self.config.normalized_dist_dir,
            release_id=release_id,
            entry_url=self.config.entry_url,
            portal_url=self.config.portal_url,
            total_files=len(bundle.files),
            uploaded=len(to_upload),
            skipped=skipped,
            deleted=len(stale_remote_paths),
            legacy_deleted=len(legacy_delete_paths),
            commit_sha=new_commit_sha,
        )

    def publish(
        self,
        bundle: SnapshotBundle,
        *,
        force: bool = False,
        cleanup_legacy: bool = False,
        legacy_dir: str = "funread",
        on_progress: Optional[Callable[[int, int, str], None]] = None,
    ) -> PublishReport:
        """执行增量发布：仅上传内容有变化的文件，清理过期分片。

        当底层是真实 `fundrive.GithubDrive` 时自动走 **Git Data API 单 Commit 原子发布**，
        彻底避免逐文件 Commit 触发大量 GitHub Actions / Pages 构建。
        """
        remote_manifest = None if force else self.fetch_remote_manifest()
        remote_files: dict[str, dict[str, Any]] = (
            remote_manifest.get("files", {})
            if isinstance(remote_manifest, dict) and isinstance(remote_manifest.get("files"), dict)
            else {}
        )
        local_index: dict[str, dict[str, Any]] = bundle.manifest.get("files", {})
        release_id = str(bundle.manifest.get("release_id") or "latest")

        # 决定需要上传与跳过的文件（manifest.json 放最后）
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

        # 优先使用 Git Data API 单 Commit 原子发布
        if self._supports_git_data_api():
            return self._publish_atomic_git_data_api(
                bundle,
                to_upload=to_upload,
                stale_paths=stale_paths,
                skipped=skipped,
                release_id=release_id,
                cleanup_legacy=cleanup_legacy,
                legacy_dir=legacy_dir,
                on_progress=on_progress,
            )

        # 兼容自定义 mock drive 的逐文件回退路径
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
            legacy_deleted = self._delete_tree_contents_api(legacy_dir.strip("/"))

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
