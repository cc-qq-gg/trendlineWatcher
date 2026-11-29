"""A 股交易日历：历史取行情表，未来取人工维护的休市表。

为什么要单独一份：回测的 gap 是「节后开市日 − 上次收盘」，而 14:50 的检测
发生在假期内的工作日，只看「今天 − 上次收盘」会把 7 天长假算成 3 天。
`next_trading_day` 把节后开市日找出来，两边口径才对得上。
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
INDEX_PATH = ROOT / "data" / "astock" / "index_daily.csv"
# 日历是代码的输入，必须随代码走：data/ 整个被 gitignore，放那里服务器上就会缺
CLOSED_PATH = Path(__file__).with_name("closed_days.txt")
HORIZON_DAYS = 21        # 未来休市表至少覆盖到 day+21 天，否则算没维护，调用方要回退

# 内置兜底：与 closed_days.txt 同一份数据。文件丢了也不能静默退化到「已休市天数」
# 的旧口径——那会在假期头几天把长假判成短休，整个补丁就漏掉了。
# 两处改一处就会被 test_the_builtin_calendar_matches_the_shipped_file 盯住。
BUILTIN_CALENDAR = """
until 2027-01-31

2026-01-01
2026-01-02

2026-02-16
2026-02-17
2026-02-18
2026-02-19
2026-02-20
2026-02-23

2026-04-06

2026-05-01
2026-05-04
2026-05-05

2026-06-19

2026-09-25

2026-10-01
2026-10-02
2026-10-05
2026-10-06
2026-10-07

2027-01-01
"""


def load_sessions(path: str | Path = INDEX_PATH) -> pd.DatetimeIndex:
    """行情表里的交易日（去重升序）。文件缺失或为空时给空索引，由调用方回退。

    同一张表里还存着 PMI_CN 这类宏观序列（元旦也会有一行），只认 sh./sz. 的行情代码。
    """
    try:
        frame = pd.read_csv(path, usecols=["trade_date", "code"])
    except (FileNotFoundError, ValueError):
        return pd.DatetimeIndex([])
    frame = frame[frame["code"].astype(str).str.startswith(("sh.", "sz."))]
    days = pd.to_datetime(frame["trade_date"], errors="coerce").dropna()
    return pd.DatetimeIndex(days.unique()).sort_values()


def load_closed(path: str | Path | None = None) -> set[pd.Timestamp]:
    """未来休市日（只写法定的工作日休市，周末不用写）；`#` 后面是注释。"""
    return load_calendar(path)[0]


def load_calendar(path: str | Path | None = None) -> tuple[set[pd.Timestamp], pd.Timestamp | None]:
    """休市日 + 覆盖截止日（`until YYYY-MM-DD` 那一行）。

    文件读不到就退到 BUILTIN_CALENDAR：服务器上 data/ 不会入库，宁可用内置表
    也不能静默退回旧口径。截止日不能从休市日推：一月底可能一个工作日都不休，
    但表明明已经维护过了。
    """
    try:
        text = Path(CLOSED_PATH if path is None else path).read_text(encoding="utf-8")
    except OSError:                             # 文件缺失/权限不对都当「没有这份文件」
        text = BUILTIN_CALENDAR
    return parse_calendar(text)


def parse_calendar(text: str) -> tuple[set[pd.Timestamp], pd.Timestamp | None]:
    """解析休市表文本；文件与内置常量共用这一套规则。"""
    days, until = set(), None
    for line in text.splitlines():
        body = line.split("#", 1)[0].strip()
        if not body:
            continue
        if body.lower().startswith("until"):
            parts = body.split(None, 1)
            until = pd.Timestamp(parts[1]) if len(parts) > 1 else None
        else:
            days.add(pd.Timestamp(body))
    return days, until


def next_trading_day(day, sessions, closed, until=None) -> pd.Timestamp | None:
    """day 之后的第一个交易日；历史查行情表，未来按「工作日且不在休市表」推。

    休市表覆盖不到 day+21 天时返回 None —— 宁可让调用方退到旧口径并记日志，
    也不拿不完整的日历去猜。
    """
    day = pd.Timestamp(day).normalize()
    after = sessions[sessions > day]
    if len(after):
        return after[0]
    if until is None or until < day + pd.Timedelta(days=HORIZON_DAYS):
        return None
    cursor = day + pd.Timedelta(days=1)
    for _ in range(HORIZON_DAYS):
        if cursor.weekday() < 5 and cursor not in closed:
            return cursor
        cursor += pd.Timedelta(days=1)
    return None