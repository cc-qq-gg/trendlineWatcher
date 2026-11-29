"""A 股交易日历：历史查行情表，未来查人工维护的休市表。"""

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from astock import holidays


def test_next_trading_day_uses_the_history():
    """行情表里已经有节后第一个交易日时，直接取它（补跑场景）。"""
    sessions = pd.DatetimeIndex(pd.to_datetime(["2026-04-01", "2026-04-02", "2026-04-03", "2026-04-07"]))
    assert holidays.next_trading_day("2026-04-06", sessions, set()) == pd.Timestamp("2026-04-07")


def test_next_trading_day_falls_back_to_the_closed_table():
    """实盘 frame 只到假期前：靠休市表 + 周末规则推出节后第一天。"""
    sessions = pd.DatetimeIndex(pd.to_datetime(["2026-04-01", "2026-04-02", "2026-04-03"]))
    closed = {pd.Timestamp(f"2026-04-{d:02d}") for d in (4, 5, 6)}
    until = pd.Timestamp("2026-04-30")
    assert holidays.next_trading_day("2026-04-06", sessions, closed, until) == pd.Timestamp("2026-04-07")


def test_next_trading_day_returns_none_when_the_table_is_stale():
    """休市表只维护到元旦：春节那段不能瞎猜，返回 None 让调用方回退。"""
    sessions = pd.DatetimeIndex(pd.to_datetime(["2027-01-04", "2027-01-05"]))
    closed, until = {pd.Timestamp("2027-01-01")}, pd.Timestamp("2027-01-31")
    assert holidays.next_trading_day("2027-02-08", sessions, closed, until) is None
    assert holidays.next_trading_day("2027-02-08", sessions, closed, None) is None, "没有 until 就不能推"


def test_next_trading_day_never_returns_a_weekend():
    """整段都在休市表里时不能把周末当交易日，只能给 None。"""
    sessions = pd.DatetimeIndex([])
    closed = {pd.Timestamp(f"2026-04-{d:02d}") for d in range(4, 31)}
    assert holidays.next_trading_day("2026-04-06", sessions, closed, pd.Timestamp("2026-04-30")) is None


def test_load_closed_skips_comments_and_blank_lines(tmp_path):
    path = tmp_path / "closed.txt"
    path.write_text("# 注释\nuntil 2027-12-31\n2027-01-01\n\n2027-02-08  # 春节\n", encoding="utf-8")
    assert holidays.load_closed(path) == {pd.Timestamp("2027-01-01"), pd.Timestamp("2027-02-08")}
    days, until = holidays.load_calendar(path)
    assert days == holidays.load_closed(path)
    assert until == pd.Timestamp("2027-12-31")


def test_load_sessions_tolerates_a_missing_file(tmp_path):
    assert len(holidays.load_sessions(tmp_path / "nope.csv")) == 0


def test_load_sessions_reads_the_price_table(tmp_path):
    path = tmp_path / "index.csv"
    path.write_text("trade_date,code,close\n2026-04-01,sh.000001,1\n2026-04-02,sh.000001,1\n", encoding="utf-8")
    assert list(holidays.load_sessions(path)) == [pd.Timestamp("2026-04-01"), pd.Timestamp("2026-04-02")]


def test_the_shipped_calendar_is_loaded_and_sorted():
    """仓库里那份表必须能被解析，而且声明了覆盖到哪天（否则实盘会静默回退）。"""
    days, until = holidays.load_calendar()
    assert isinstance(days, set)
    assert until is not None and until >= pd.Timestamp("2026-12-31")


def test_the_shipped_calendar_lives_with_the_code():
    """日历是代码的输入：data/ 整个被 gitignore，放那里服务器上就会缺。"""
    assert holidays.CLOSED_PATH.parent == Path(holidays.__file__).resolve().parent
    assert holidays.CLOSED_PATH.exists()


def test_the_builtin_calendar_matches_the_shipped_file():
    """内置兜底表与文件必须同一份数据：只改一边，服务器与本机就会算出不同的长假。"""
    assert holidays.parse_calendar(holidays.BUILTIN_CALENDAR) == holidays.load_calendar()


def test_a_missing_file_still_knows_the_holidays(tmp_path):
    """服务器上文件丢了也不能静默退化：内置表照样推得出节后开市日。"""
    days, until = holidays.load_calendar(tmp_path / "nope.txt")
    assert pd.Timestamp("2026-10-01") in days and until == pd.Timestamp("2027-01-31")

    sessions = pd.DatetimeIndex(pd.to_datetime(["2026-09-30", "2026-10-05"]))
    assert holidays.next_trading_day("2026-10-05", sessions, days, until) == pd.Timestamp("2026-10-08")


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))