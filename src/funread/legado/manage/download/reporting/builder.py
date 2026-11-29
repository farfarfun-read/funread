"""源快照 HTML 报告生成器。"""

import traceback
from datetime import datetime
from typing import Any

from dominate.tags import (
    a,
    b,
    body,
    br,
    div,
    font,
    head,
    hr,
    html,
    img,
    li,
    p,
    style,
    table,
    tbody,
    td,
    th,
    tr,
    ul,
)
from farlog import getLogger

logger = getLogger("funread")

ORG_REPOS = [
    ("funsecret", "farfarfun/funsecret"),
    ("fundrive", "farfarfun/fundrive"),
    ("funread", "farfarfun-read/funread"),
]

# 永久固定主订阅源地址（纯 GitHub 托管，不再维护 Gitee / GitLink 镜像）
RSS_SOURCES = [
    {
        "label": "FunRead App",
        "href": "funread://import/rssSource?src=https://farfarfun-read.github.io/funread-cache/dist/entry.json",
    },
    {
        "label": "开源阅读 (Legado)",
        "href": "legado://import/rssSource?src=https://farfarfun-read.github.io/funread-cache/dist/entry.json",
    },
    {
        "label": "GitHub Raw",
        "href": "legado://import/rssSource?src=https://raw.githubusercontent.com/farfarfun-read/funread-cache/master/dist/entry.json",
    },
]


class BuildInfoSection:
    def generate_build_repo(self, category: str, repo: str) -> None:
        with li(category + ":"):
            a("github", href=f"https://github.com/{repo}")

    def generate_org(self) -> None:
        build_type_div = div()
        build_type_fond = b()
        build_type_fond += font("farfarfun")
        build_type_div += build_type_fond
        with ul():
            for category, repo in ORG_REPOS:
                self.generate_build_repo(category, repo)
            with li("订阅源:"):
                for source in RSS_SOURCES:
                    a(source["label"], href=source["href"])

    def generate(self) -> None:
        br()
        div(b(font("Build Information", color="#0B610B")))
        div(hr(size=2, alignment="center", width="100%"))
        div((b(font("Cause: Started by upstream pipeline job "))))
        self.generate_org()
        img(
            src="https://profile-avatar.csdnimg.cn/2e9aaf5666c044d7aa273e086f9878d0_n1007530194.jpg"
        )
        br()
        p("** This is an automatically generated email by jenkins job. **")
        p("Feel free to connect 1007530194@qq.com if you have any question.")
        p(f"update time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")


class SourceReportBuilder:
    """Build HTML report for uploaded source batches."""

    style_applied = """
        body { font-family: verdana,arial,sans-serif; font-size: 11px; }
        table.gridtable { color: #333333; border-width: 1px; border-color: #666666; border-collapse: collapse; font-size: 11px; }
        table.gridtable th { border-width: 1px; padding: 8px; border-style: solid; border-color: #666666; background-color: #DDEBF7; }
        table.gridtable td { border-width: 1px; padding: 8px; border-style: solid; border-color: #666666; background-color: #ffffff; text-align: center; }
        table.gridtable td.failed { color: #ED5F5F; }
        table.gridtable td.passrate { font-weight: bold; color: green; }
        li { margin-top: 5px; }
        div { margin-top: 10px; }
    """

    def __init__(self, context: Any):
        self.context = context

    @staticmethod
    def format_file_size(size: Any) -> str:
        try:
            value = float(size)
        except (TypeError, ValueError):
            return str(size)
        units = ["B", "KB", "MB", "GB", "TB"]
        unit_index = 0
        while value >= 1024 and unit_index < len(units) - 1:
            value /= 1024
            unit_index += 1
        if unit_index == 0:
            return f"{int(value)} {units[unit_index]}"
        return f"{value:.1f} {units[unit_index]}"

    def extract_source_count(self, file: dict[str, Any]) -> str:
        fid = str(file.get("fid", ""))
        name = str(file.get("name", ""))
        if not name.endswith(".json"):
            return "-"
        if fid in self.context._source_count_cache:
            return self.context._source_count_cache[fid]
        if name in self.context._source_count_cache:
            return self.context._source_count_cache[name]
        count = file.get("source_count")
        if count is None:
            return "-"
        count_text = str(count)
        self.context._remember_source_count(fid, name, count=count_text)
        return count_text

    def set_table_head(self) -> None:
        with tr():
            th("文件")
            th("源个数")
            th("大小")
            th("FunRead 导入")
            th("阅读(Legado) 导入")

    def fill_table_data(self, file: dict[str, Any]) -> None:
        import_kind = (
            "bookSource"
            if str(self.context.source_type).lower() in ("book", "booksource")
            else "rssSource"
        )
        raw_url = f"https://raw.githubusercontent.com/{self.context.repo_str}/master/{file['fid']}"
        data_tr = tr()
        data_tr += td(file["name"])
        data_tr += td(self.extract_source_count(file))
        data_tr += td(self.format_file_size(file.get("size", 0)))
        funread_link = td()
        funread_link += a("FunRead", href=f"funread://import/{import_kind}?src={raw_url}")
        data_tr += funread_link
        legado_link = td()
        legado_link += a("Legado", href=f"legado://import/{import_kind}?src={raw_url}")
        data_tr += legado_link

    def generate_table(self) -> None:
        result_div = div(id="test case result")
        with result_div.add(table(cls="gridtable")).add(tbody()):
            self.set_table_head()
            try:
                files = self.context.drive.get_file_list(self.context.dir_path)
                for file in files:
                    if file["name"].endswith(".json"):
                        self.fill_table_data(file)
            except Exception as e:
                logger.error(f"Failed to generate table: {e}\n{traceback.format_exc()}")

    def generate_html_report(self) -> str:
        html_root = html()
        with html_root.add(head()):
            style(self.style_applied, type="text/css")
        with html_root.add(body()):
            hello_div = div(id="hello")
            hello_div.add(p("Hi All,"))
            hello_div.add(p("This is today's source report"))
            self.generate_table()
            BuildInfoSection().generate()
        return html_root.render()
