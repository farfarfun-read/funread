"""Managed content labels and FunRead publication groups."""

from __future__ import annotations

import re
import unicodedata
from collections import defaultdict

from sqlalchemy import JSON, Integer, String, UniqueConstraint, case, func, insert, select, update
from sqlalchemy.orm import Mapped, mapped_column

from .storage import (
    READER_SCHEMA_VERSION,
    ReaderBase,
    ReaderSchemaVersion,
    ReaderSourcePref,
    get_session_factory,
)

GROUP_FIELDS = {"book": "bookSourceGroup", "rss": "sourceGroup"}

CONTENT_GROUPS = {
    "book": {
        "小说": r"小说|网文|网络文学|笔趣",
        "出版与文学": r"出版|名著|期刊|杂志|正版|古典文学",
        "女频与同人": r"女频|耽美|书耽|同人|言情",
        "漫画与图像": r"漫画|条漫|韩漫|国漫|日漫|图片",
        "有声书": r"听书|有声|音频|广播剧",
        "电子书下载": r"下载|电子书|电子版|epub|pdf|mobi",
        "影视视频": r"影视|视频|电影|剧集|短剧",
        "成人内容": r"成人|18禁|r-?18|限制级|🔞",
    },
    "rss": {
        "新闻资讯": r"新闻|资讯|时事",
        "科技与工具": r"科技|编程|W3school|\bAI\b|工具|软件|产品与创新",
        "知识与期刊": r"智库|知识|期刊|科普",
        "阅读与书源": r"阅读|书源|搜书|书单|小说|榜单|legado|源仓库",
        "影视与动漫": r"视频|影视|影視|动漫|电影|短剧|直播",
        "漫画与图像": r"漫画|图片|图文|美图|pixiv|\bimage\b",
        "社区与博客": r"论坛|博客|公众号",
        "生活与娱乐": r"生活|养生|美食|游戏|娱乐|音乐",
        "资源下载": r"下载|资源",
        "成人内容": r"成人|r-?18|18x|18禁|adult|限制级|🔞",
    },
}
BOOK_TYPE_GROUP = {
    "1": "有声书",
    "2": "漫画与图像",
    "3": "电子书下载",
    "4": "影视视频",
}

PLATFORM_GROUPS = {
    "book": {
        "book_verified": ("FunRead·精选", "最新一次平台实测通过"),
        "book_locked": ("FunRead·精修", "人工锁定的启用书源"),
        "book_explore": ("FunRead·发现", "有发现规则的启用书源"),
        "book_all": ("FunRead·书源", "符合默认发布条件的启用书源"),
    },
    "rss": {
        "rss_verified": ("FunRead·精选订阅", "最新一次平台实测通过"),
        "rss_locked": ("FunRead·精修订阅", "人工锁定的启用订阅源"),
        "rss_all": ("FunRead·订阅", "符合默认发布条件的启用订阅源"),
    },
}


class SourceGroup(ReaderBase):
    __tablename__ = "reader_source_groups"
    __table_args__ = (UniqueConstraint("source_type", "name"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_type: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(64), nullable=False)
    classifier_labels: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)


class SourceGroupLink(ReaderBase):
    __tablename__ = "reader_source_group_links"

    source_type: Mapped[str] = mapped_column(String(32), primary_key=True)
    url_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)


def classify_source_groups(source_type: str, raw: dict) -> set[str]:
    tags = raw.get(GROUP_FIELDS[source_type])
    tags = unicodedata.normalize("NFKC", tags) if isinstance(tags, str) else ""
    # Only upstream content labels and media types inform the historical mapping.
    tags = "\n".join(
        tag for tag in re.split(r"[,;，；\n]+", tags) if not tag.strip().startswith("FunRead·")
    )
    groups = {
        name
        for name, pattern in CONTENT_GROUPS[source_type].items()
        if re.search(pattern, tags, re.IGNORECASE)
    }
    if source_type == "book":
        media = BOOK_TYPE_GROUP.get(str(raw.get("bookSourceType", "")))
        if media:
            groups.add(media)
    return groups


def seed_source_groups(session) -> None:
    session.add_all(
        SourceGroup(source_type=source_type, name=name, classifier_labels=[name])
        for source_type, groups in CONTENT_GROUPS.items()
        for name in groups
    )


def lock_source_groups(session) -> None:
    # Catalog edits and initialization share one transaction lock, including on SQLite.
    session.execute(
        update(ReaderSchemaVersion)
        .where(ReaderSchemaVersion.version == READER_SCHEMA_VERSION)
        .values(description=ReaderSchemaVersion.description)
    )


def backfill_source_groups(database_url: str | None = None) -> None:
    """Import old labels once per source, including sources added by later collections."""
    pref = ReaderSourcePref
    pending = (
        pref.source_type.in_(tuple(GROUP_FIELDS)),
        pref.groups_initialized.is_(False),
        pref.source_json.is_not(None),
    )
    with get_session_factory(database_url)() as session:
        if session.scalar(select(pref.url_id).where(*pending).limit(1)) is None:
            return
        lock_source_groups(session)
        classifiers = {
            (group.source_type, label): group.id
            for group in session.scalars(select(SourceGroup))
            for label in group.classifier_labels
        }
        while rows := session.execute(
            select(
                pref.source_type,
                pref.url_id,
                *(
                    pref.source_json[field].as_string().label(field)
                    for field in GROUP_FIELDS.values()
                ),
                pref.source_json["bookSourceType"].as_string().label("bookSourceType"),
            )
            .where(*pending)
            .limit(400)
        ).all():
            links = []
            ids = defaultdict(list)
            for row in rows:
                source_type, url_id = row[:2]
                existing = classify_source_groups(source_type, row._mapping)
                group_ids = {classifiers.get((source_type, label)) for label in existing}
                links.extend(
                    {"source_type": source_type, "url_id": url_id, "group_id": group_id}
                    for group_id in group_ids
                    if group_id is not None
                )
                ids[source_type].append(url_id)
            if links:
                session.execute(insert(SourceGroupLink), links)
            for source_type, url_ids in ids.items():
                session.execute(
                    update(pref)
                    .where(pref.source_type == source_type, pref.url_id.in_(url_ids))
                    .values(groups_initialized=True, updated_at=pref.updated_at)
                )
        session.commit()


def platform_group_checks(pref, source_type: str, *, exclude_failed=True, sql=False):
    latest_passed = pref.last_test_ok.is_(True) if sql else pref.last_test_ok is True
    latest_not_failed = pref.last_test_ok.is_not(False) if sql else pref.last_test_ok is not False
    enabled = pref.enabled
    if exclude_failed:
        enabled &= latest_not_failed | pref.manual_locked
    checks = {
        f"{source_type}_verified": enabled & latest_passed,
        f"{source_type}_locked": enabled & pref.manual_locked,
        f"{source_type}_all": enabled,
    }
    if source_type == "book":
        checks["book_explore"] = enabled & pref.has_explore
    return checks


def source_group_filter(source_type: str, group: str):
    pref = ReaderSourcePref
    link = SourceGroupLink
    if group in PLATFORM_GROUPS[source_type]:
        return (
            pref.source_json.is_not(None)
            & platform_group_checks(pref, source_type, sql=True)[group]
        )
    members = select(link.url_id).where(link.source_type == source_type)
    if group == "ungrouped":
        return pref.source_json.is_not(None) & ~pref.url_id.in_(members)
    return pref.url_id.in_(members.where(link.group_id == int(group)))


def source_group_names(session, source_type: str, ids: list[int] | None = None):
    names = defaultdict(list)
    stmt = (
        select(SourceGroupLink.url_id, SourceGroup.name)
        .join(SourceGroup, SourceGroup.id == SourceGroupLink.group_id)
        .where(SourceGroupLink.source_type == source_type)
        .order_by(SourceGroup.id)
    )
    if ids is not None:
        stmt = stmt.where(SourceGroupLink.url_id.in_(ids))
    for url_id, name in session.execute(stmt):
        names[url_id].append(name)
    return names


def source_group_counts(session, source_type: str):
    counts = dict(
        session.execute(
            select(SourceGroupLink.group_id, func.count())
            .where(SourceGroupLink.source_type == source_type)
            .group_by(SourceGroupLink.group_id)
        ).all()
    )
    for group in session.scalars(
        select(SourceGroup).where(SourceGroup.source_type == source_type).order_by(SourceGroup.id)
    ):
        yield str(group.id), group.name, counts.get(group.id, 0), None
    checks = platform_group_checks(ReaderSourcePref, source_type, sql=True)
    checks["ungrouped"] = source_group_filter(source_type, "ungrouped")
    totals = session.execute(
        select(*(func.count(case((check, 1))) for check in checks.values())).where(
            ReaderSourcePref.source_type == source_type,
            ReaderSourcePref.source_json.is_not(None),
        )
    ).one()
    for key, count in zip(checks, totals):
        name, description = PLATFORM_GROUPS[source_type].get(
            key,
            ("未归类", "尚未关联内容分组"),
        )
        yield key, name, count, description
