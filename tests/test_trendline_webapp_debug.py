"""trendline-web 的调试开关：默认关，只有显式 FLASK_DEBUG 才打开。

调试页能在 0.0.0.0 上执行任意代码，默认值必须是关。
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import TrendlineWebApp


def test_debug_is_off_by_default(monkeypatch):
    monkeypatch.delenv("FLASK_DEBUG", raising=False)
    assert TrendlineWebApp._debug_enabled() is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", " yes ", "on"])
def test_debug_turns_on_for_explicit_truthy_values(monkeypatch, value):
    monkeypatch.setenv("FLASK_DEBUG", value)
    assert TrendlineWebApp._debug_enabled() is True


@pytest.mark.parametrize("value", ["0", "false", "", "   ", "maybe"])
def test_debug_stays_off_for_anything_else(monkeypatch, value):
    monkeypatch.setenv("FLASK_DEBUG", value)
    assert TrendlineWebApp._debug_enabled() is False
