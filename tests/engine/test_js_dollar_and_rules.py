"""Legado 模板 `{{$.path}}`、`{{@@rule}}` 与 QuickJS `$` 上下文绑定测试。"""

import pytest

from funread.legado.engine.evaluator import RuleEvaluator
from funread.legado.engine.js import default_js_runtime
from funread.legado.engine.js.base import JsContext
from funread.legado.engine.variables import VariableScope


def test_template_json_dollar_interpolation_without_js():
    ev = RuleEvaluator('{"bookId": 42, "creator": {"user_id": "u9"}}')
    assert ev.template("https://example.com/book/{{$.bookId}}/by/{{$.creator.user_id}}") == (
        "https://example.com/book/42/by/u9"
    )


def test_template_at_at_rule_interpolation_without_js():
    html = '<div><a href="/chapter/123.html">Read</a></div>'
    ev = RuleEvaluator(html, base_url="https://example.com")
    assert ev.template("{{@@a.0@href##chapter##book}}") == "https://example.com/book/123.html"


def test_quickjs_binds_dollar_from_json_result():
    pytest.importorskip("quickjs", reason="需要 funread[js]")
    runtime = default_js_runtime("quickjs")
    ctx = JsContext(
        base_url="https://example.com/",
        result='{"bookId": "99", "tagList": ["玄幻", "热榜"]}',
        variables=VariableScope(),
    )
    assert runtime.eval("$.bookId + ':' + $.tagList.join(',')", ctx) == "99:玄幻,热榜"
