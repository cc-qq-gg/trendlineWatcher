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
CLOSED_PATH = ROOT / "data" / "astock" / "closed_days.txt"
HORIZON_DAYS = 21        # 未来休市表至少覆盖到 day+21 天，否则算没维护，调用方要回退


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


def load_closed(path: str | Path = CLOSED_PATH) -> set[pd.Timestamp]:
    """未来休市日（只写法定的工作日休市，周末不用写）；`#` 后面是注释。"""
    return load_calendar(path)[0]


def load_calendar(path: str | Path = CLOSED_PATH) -> tuple[set[pd.Timestamp], pd.Timestamp | None]:
    """休市日 + 覆盖截止日（`until YYYY-MM-DD` 那一行）。

    截止日不能从休市日推：一月底可能一个工作日都不休，但表明明已经维护过了。
    """
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return set(), None
    days, until = set(), None
    for line in lines:
        text = line.split("#", 1)[0].strip()
        if not text:
            continue
        if text.lower().startswith("until"):
            until = pd.Timestamp(text.split(None, 1)[1]) if len(text.split(None, 1)) > 1 else None
        else:
            days.add(pd.Timestamp(text))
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