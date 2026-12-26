"""L146064 双动量轮动（规则来自 bigA/momentum_backtest.py，实现重写为纯 numpy）。

规则：window 日涨幅排名第一且严格大于 entry 时持有该标的；持仓失去第一名，或
自身 window 日涨幅跌破 exit_threshold 则平仓；空仓持有国债指数。T 日收盘出信号并按 T 日
收盘价成交，收益自下一交易日起算（position = target.shift(1)），换仓日成本 =
Σ|Δpos| × 单边费率。

与 bigA 的差别只在实现：那边把持仓展开成 one-hot DataFrame 再逐列相乘，这里把
持仓压成一个「持有列号」向量，一次 fancy indexing 出净收益，参数网格能跑到千级
组合（见 search）；口径逐位对齐，等价性由 tests/test_astock_momentum.py 验证。

预设：reference 是 ycyflh L146064 原规则（±0.5%），optimized 是主策略（窗口 20、
开仓 2.75%、平仓 0）。窗口 20 日来自 279 万组全网格（窗口 10-40 × 开仓/平仓
0.05%-15% 步长 0.05%）按 Calmar 寻优：原最优点在开仓 3.45%、平仓 1.05%，现在是
在其邻域内取整的主策略参数。窗口 20 日是唯一回撤可控的窗口，19/21 日的最优点落在
完全不同的阈值上、27 日以后 Calmar 掉到 0.9 以下，所以「窗口」这一维本身就是尖峰
而非平台；优化参数是样本内寻优，不宜外推。

three_window 是候选预设：排序 20 日、开仓 18 日 > 2.5%、平仓 20 日 < 1%，三个窗口
独立。状态机语义与 bigA/reproduce_ycyflh_pair.replica_targets 一致：持仓失去第一名
或平仓窗涨幅跌破 exit_threshold 就离场，仅当「失去第一名且新第一名过开仓线」时直接
换仓；三个窗口相同时退化为单窗（与旧实现逐日一致）。样本内相对 optimized 的增益不
显著（配对检验 t≈1.4，参数邻域是尖峰而非平台），只作对比展示，不替代主策略。
"""

from __future__ import annotations

import itertools
import math
from dataclasses import dataclass

import numpy as np
import pandas as pd

from . import payload

POOL = ["sz.399006", "513100_PX"]          # 列 0、1
BOND = "sh.000012"                          # 列 2：空仓替代
ALL_CODES = POOL + [BOND]
BOND_COL = len(POOL)                        # 目标里的 -1 映射到这一列

WINDOW = 20
ENTRY = 0.0275                              # 主策略（optimized）：开仓阈值
EXIT = 0.0                                  # 主策略（optimized）：平仓阈值
ALL_START = "2014-01-02"                    # 三条池内序列的共同历史起点

PRESETS = {
    "reference": {"label": "参考参数", "window": 20, "entry": 0.005, "exit_threshold": -0.005,
                  "note": "ycyflh L146064 原始规则"},
    "optimized": {"label": "优化参数", "window": 20, "entry": 0.0275, "exit_threshold": 0.0,
                  "note": "主策略：20 日窗口、2.75% 开仓、0 平仓（全网格寻优参数邻域取整）"},
    "three_window": {"label": "三窗参数", "window": 20, "entry_window": 18, "exit_window": 20,
                     "entry": 0.025, "exit_threshold": 0.01,
                     "note": ("候选：排序 20 日 / 开仓 18 日 > 2.5% / 平仓 20 日 < 1%（直接切换）；"
                              "样本内增益不显著（t≈1.4），仅对比展示，不替代主策略")},
}

# BTC 双动量（bigA 宽网格总收益前三）：池内是 BTC 现货与创业板指，空仓仍持国债指数。
# BTC 日线取 07:00 UTC（北京 15:00）收盘口径，与 A 股同一天对齐，见 btcdata.py。
BTC_POOL = ["BTC", "sz.399006"]
BTC_BOND = "sh.000012"
BTC_ALL_CODES = BTC_POOL + [BTC_BOND]
BTC_WINDOW = 24
BTC_ENTRY = 0.095
BTC_EXIT = 0.026
BTC_START = "2019-01-02"                    # BTC 现货 5 分钟线起点
BTC_SPAN_YEARS = (1, 3, 5, 0)               # 样本只有 7 年，10 年档与「全部」重合，去掉
HOLIDAY_MIN_GAP_DAYS = 4                    # 相邻交易日间隔≥N 个自然日算长假（4 = 休市≥3 天；普通周末 3 不算）
HOLIDAY_USDT_YIELD = 0.03                   # 长假空仓现金的年化（bigA 口径，实盘按货币基金）
HOLIDAY_NATURAL_WINDOW = 24                 # 假期内动量回看天数：自然日，不是交易日

BTC_PRESETS = {
    "baseline": {
        "label": "基础版", "window": 24, "entry": 0.095, "exit_threshold": 0.026,
        "variant": "baseline",
        "note": "24 日涨幅二选一（BTC / 创业板指），空仓持国债指数；A 股收盘口径，长假不干预",
    },
    "o1e24": {
        "label": "非交易日 BTC 动量", "window": 24, "entry": 0.095, "exit_threshold": 0.026,
        "variant": "o1e24", "holiday_window": HOLIDAY_NATURAL_WINDOW,
        "note": (f"基础版 + 长假补丁：A 股休市≥{HOLIDAY_MIN_GAP_DAYS}天时按 {HOLIDAY_NATURAL_WINDOW} 自然日"
                 " BTC 动量只开仓不卖出，创业板持仓锁定；空仓按 USDT 3% 计息"),
    },
}

COST_PER_SIDE = 0.0004
RF_ANNUAL = 0.02
TRADING_DAYS = 252
SPAN_YEARS = (1, 3, 5, 10, 0)      # 页面周期按钮：最近 N 年，0 = 全部
LIMITS = {"window": (2, 250), "entry_window": (2, 250), "exit_window": (2, 250),
          "entry": (-0.5, 0.5), "exit_threshold": (-0.5, 0.5), "cost_rate": (0.0, 0.02)}


@dataclass(frozen=True)
class Pool:
    """一套轮动配置：池内标的、空仓替代、默认参数与预设。"""
    key: str
    label: str
    pool: list[str]
    bond: str
    presets: dict
    window: int
    entry: float
    exit_threshold: float
    start: str
    spans: tuple[int, ...] = SPAN_YEARS
    bond_label: str = "国债指数"

    @property
    def all_codes(self) -> list[str]:
        return [*self.pool, self.bond]

    @property
    def bond_col(self) -> int:
        return len(self.pool)


ASHARE = Pool("ashare", "A 股双动量", POOL, BOND, PRESETS, WINDOW, ENTRY, EXIT, ALL_START)
BTC = Pool("btc", "BTC 双动量", BTC_POOL, BTC_BOND, BTC_PRESETS, BTC_WINDOW, BTC_ENTRY, BTC_EXIT,
           BTC_START, BTC_SPAN_YEARS)
POOLS = {item.key: item for item in (ASHARE, BTC)}


def preset(name: str, pool: Pool | None = None) -> dict:
    """按名称取预设副本，未知预设抛 ValueError。"""
    pc = pool or ASHARE
    item = pc.presets.get(name)
    if item is None:
        raise ValueError(f"unknown preset {name!r}, expect {sorted(pc.presets)}")
    return dict(item)


def windows(window: int, entry_window: int | None = None,
            exit_window: int | None = None) -> tuple[int, int, int]:
    """三窗归一成（排序窗, 开仓窗, 平仓窗）；未指定开/平仓窗时与排序窗同窗。"""
    rank_w = int(window)
    return (rank_w, rank_w if entry_window is None else int(entry_window),
            rank_w if exit_window is None else int(exit_window))


def check(window: int, entry: float, exit_threshold: float, cost_rate: float = COST_PER_SIDE,
          entry_window: int | None = None, exit_window: int | None = None) -> None:
    """参数越界在计算之前就报错，接口层统一转 400。"""
    for name, value in (("window", window), ("entry", entry), ("exit_threshold", exit_threshold), ("cost_rate", cost_rate)):
        low, high = LIMITS[name]
        if value is None or (isinstance(value, float) and not math.isfinite(value)):
            raise ValueError(f"{name} must be a finite number")
        if not (low <= value <= high):
            raise ValueError(f"{name}={value!r} out of range [{low}, {high}]")
    for name, value in (("window", window), ("entry_window", entry_window), ("exit_window", exit_window)):
        if value is None:
            if name == "window":
                raise ValueError(f"window={value!r} must be int")
            continue
        low, high = LIMITS[name]
        if isinstance(value, bool) or int(value) != value:
            raise ValueError(f"{name}={value!r} must be int")
        if not (low <= value <= high):
            raise ValueError(f"{name}={value!r} out of range [{low}, {high}]")


def rule_text(window: int, entry: float, exit_threshold: float, bond_label: str = "国债指数",
              entry_window: int | None = None, exit_window: int | None = None) -> str:
    rank_w, entry_w, exit_w = windows(window, entry_window, exit_window)
    if entry_w == rank_w and exit_w == rank_w:
        return (f"{rank_w}日涨幅排名第一且>{entry * 100:+.2f}%时持有，"
                f"失去第一或跌破{exit_threshold * 100:+.2f}%平仓，空仓持{bond_label}")
    return (f"{rank_w}日涨幅排名第一且{entry_w}日涨幅>{entry * 100:+.2f}%时持有，"
            f"失去第一或{exit_w}日涨幅跌破{exit_threshold * 100:+.2f}%平仓，空仓持{bond_label}")


# ---------------- 信号 ----------------

def momentum_returns(prices: np.ndarray, window: int) -> np.ndarray:
    """window 日涨幅，前 window 行为 NaN；形状与 prices 一致。"""
    n = prices.shape[0]
    out = np.full((n, prices.shape[1]), np.nan)
    if n > window:
        out[window:] = prices[window:] / prices[:-window] - 1.0
    return out


def target_index(prices: np.ndarray, window: int = WINDOW, entry: float = ENTRY,
                 exit_threshold: float = EXIT, pool: Pool | None = None,
                 entry_window: int | None = None, exit_window: int | None = None) -> np.ndarray:
    """逐日目标持仓列号：-1 = 空仓（持债），0..k-1 = 池内标的。

    三窗：排序窗 window 定第一名，开仓窗 entry_window 判「新第一名 > entry」，平仓窗
    exit_window 判「持仓 < exit_threshold」。未指定开/平仓窗时与排序窗同窗。

    状态机必须串行推进（今天的持仓取决于昨天），但涨幅、第一名都已向量化，
    循环体只剩几个标量比较，3000 个交易日约 1ms。

    排名只在池内各列之间做，空仓替代品种不参与竞争；热身期任一窗口任一列还没涨幅
    数据就整行跳过，与 bigA replica_targets 的 `np.isnan(...).any()` 同口径。
    语义同 replica_targets：持仓失去第一名或跌破平仓线就离场，只有「失去第一名且
    新第一名过了开仓线」才直接换仓；自己仍是第一名但跌破平仓线时无条件平仓。
    """
    pool_cols = prices[:, :len((pool or ASHARE).pool)]
    rank_w, entry_w, exit_w = windows(window, entry_window, exit_window)
    ret = momentum_returns(pool_cols, rank_w)
    gate = ret if entry_w == rank_w else momentum_returns(pool_cols, entry_w)
    exit_ret = ret if exit_w == rank_w else momentum_returns(pool_cols, exit_w)
    valid = ~(np.isnan(ret).any(axis=1) | np.isnan(gate).any(axis=1) | np.isnan(exit_ret).any(axis=1))
    leaders = np.argmax(np.where(np.isnan(ret), -np.inf, ret), axis=1).tolist()
    gate_cols = [column.tolist() for column in gate.T]
    exit_cols = [column.tolist() for column in exit_ret.T]

    holds = np.full(ret.shape[0], -1, dtype=np.int8)
    holding = -1
    for i in range(ret.shape[0]):
        if not valid[i]:
            continue
        leader = leaders[i]
        if holding >= 0:
            lost = leader != holding
            broke = exit_cols[holding][i] < exit_threshold
            if lost or broke:
                if lost and gate_cols[leader][i] > entry:
                    current = leader
                else:
                    current = -1
            else:
                current = holding
        else:
            current = leader if gate_cols[leader][i] > entry else -1
        holding = current
        holds[i] = current
    return holds


def held_columns(holds: np.ndarray, pool: Pool | None = None) -> np.ndarray:
    """信号滞后一天变成实际持有列；-1 表示空仓无持仓（首日）。"""
    bond_col = (pool or ASHARE).bond_col
    n = holds.shape[0]
    held = np.empty(n, dtype=np.int16)
    held[0] = -1
    held[1:] = np.where(holds[:-1] < 0, bond_col, holds[:-1])
    return held


# ---------------- 净值 ----------------

def net_returns(prices: np.ndarray, held: np.ndarray, cost_rate: float) -> tuple[np.ndarray, np.ndarray]:
    """日净收益与换手额（Σ|Δpos|，满仓换一次 = 2）。

    首日既没有持仓也没有换手，和 bigA 里 positions 全零 + turnover.iloc[0]=0 一致。
    """
    n = prices.shape[0]
    gross = np.zeros(n)
    if n > 1:
        change = prices[1:] / prices[:-1] - 1.0
        open_pos = held[1:] >= 0
        gross[1:][open_pos] = change[np.arange(n - 1)[open_pos], held[1:][open_pos]]

    prev = np.empty(n, dtype=np.int16)
    prev[0] = -1
    prev[1:] = held[:-1]
    swapped = held != prev
    both = swapped & (held >= 0) & (prev >= 0)
    turnover = np.zeros(n)
    turnover[both] = 2.0
    turnover[swapped & ~both] = 1.0
    turnover[0] = 0.0
    return gross - turnover * cost_rate, turnover


# ---------------- 长假补丁 ----------------
# 复刻 bigA 的「非交易日 BTC 动量」（O1e24）：d0 收盘后 A 股进入长假，假期段按 24 自然日
# BTC 动量决定是否进场，只开仓不卖出；d0 已持创业板指则整段锁定。d1 的日收益替换为
# 假期段收益，d1+1 的成本按 |Δ仓位| 修正，其余交易日的持仓与信号完全不动。
#
# 成本口径照抄 bigA：start_legs 在「d0 目标变化」时记 2 腿，而主口径里 债券↔BTC 只记 1 腿，
# 属于 bigA 的已知重复计提；为了两边的净值能逐位对标，这里不改，只在明细里如实展示。


def holiday_action(start_pos: float, end_pos: float, switches: int) -> str:
    """假期内的动作文案，与 bigA._holiday_action 一致。"""
    if switches == 0:
        return "不动"
    if start_pos < 0.5:
        return "买入持有" if end_pos > 0.5 else "买入后卖出"
    return "卖出后买回" if end_pos > 0.5 else "卖出"


# 补丁动作 → 成交方向：以「假期结束时的净仓位」为准，而不是先买还是先卖
HOLIDAY_SIDES = {"买入持有": "holiday-buy", "卖出后买回": "holiday-buy",
                 "买入后卖出": "holiday-sell", "卖出": "holiday-sell"}


def holiday_trades(rows: list[dict] | None, since=None,
                   code: str = BTC_POOL[0]) -> list[dict]:
    """把长假补丁里真正动过手的那几段转成交易行，混进逐笔明细。

    - 「不动」与「创业板锁定」不是成交，只留在页头摘要的计数里；
    - 日期记在 d1（节后首日），因为整段收益就是净值里 d1 的那一根；
    - d1 落在回测窗口之前的不列，否则按 1/3/5 年筛时会冒出窗口外的成交；
    - 价留 None：假期内的 BTC 成交价不在 A 股日线里，不编一个数。
    """
    since = pd.Timestamp(since) if since is not None else None
    out: list[dict] = []
    for row in rows or []:
        side = HOLIDAY_SIDES.get(row.get("action") or "")
        if side is None or int(row.get("switches") or 0) <= 0:
            continue
        if since is not None and pd.Timestamp(row["d1"]) < since:
            continue
        out.append({
            "date": row["d1"],
            "span": f"{row['d0']} → {row['d1']}",
            "code": code, "side": side, "action": row["action"],
            "position": None, "price": None,
            "btc_gap": _num(float(row.get("btc_gap") or 0.0), 6),
            "ret": _num(float(row["ret"]), 6),
        })
    return out


def holiday_overlay(prices: np.ndarray, dates, btc_daily, window: int | None = None,
                    entry: float | None = None, exit_threshold: float | None = None,
                    cost_rate: float = COST_PER_SIDE,
                    pool: Pool | None = None, usdt_yield: float = HOLIDAY_USDT_YIELD,
                    min_gap_days: int = HOLIDAY_MIN_GAP_DAYS,
                    natural_window: int = HOLIDAY_NATURAL_WINDOW, two_way: bool = False,
                    entry_window: int | None = None, exit_window: int | None = None) -> dict:
    """全样本日收益 + 长假补丁：返回补丁净收益、基线净收益与逐次长假明细。

    btc_daily 是按自然日索引的 BTC 日线（07:00 UTC 收盘口径）；假期内按自然日 ffill，
    所以元旦/春节这类「A 股停、币不停」的区间能逐日复利。pairs 只保留
    d0 ≥ 热身日、d0 ≥ BTC 日线起点、d1 ≤ BTC 日线终点的长假，缺数据不猜。

    参数为空时取池配置的默认值（必须与 run/performance 同口径，否则 base_net 会对不上
    主回测）。
    """
    pc = pool or ASHARE
    window = pc.window if window is None else int(window)
    entry = pc.entry if entry is None else float(entry)
    exit_threshold = pc.exit_threshold if exit_threshold is None else float(exit_threshold)
    prices = np.asarray(prices, dtype=float)
    dates = pd.DatetimeIndex(dates)
    n = len(dates)
    warm = max(windows(int(window), entry_window, exit_window))
    if n <= warm + 1:
        raise ValueError(f"行情不足，至少需要 {warm + 2} 个交易日")

    px = pd.to_numeric(pd.Series(btc_daily), errors="coerce").dropna()
    if px.empty:
        raise ValueError("BTC 日线为空")
    px.index = pd.to_datetime(px.index)
    px = px.sort_index()
    px = px[~px.index.duplicated(keep="last")]
    px = px.reindex(pd.date_range(px.index.min(), px.index.max(), freq="D")).ffill()
    pct = px.pct_change().fillna(0.0)
    usdt_day = (1.0 + usdt_yield) ** (1.0 / 365.0) - 1.0

    btc_col = pc.pool.index(BTC_POOL[0])
    targets = target_index(prices, window, entry, exit_threshold, pc, entry_window, exit_window)
    base_net, _ = net_returns(prices, held_columns(targets, pc), cost_rate)

    warmup = dates[warm]
    gaps = pd.Series(dates, index=dates).diff().dt.days
    pairs = [(dates[i - 1], dates[i]) for i in range(1, n)
             if pd.notna(gaps.iloc[i]) and gaps.iloc[i] >= min_gap_days]
    pairs = [(d0, d1) for d0, d1 in pairs
             if d0 >= warmup and d0 >= px.index[0] and d1 <= px.index[-1]]

    def run_gap(d0, d1, start_pos: float):
        """假期逐日推进：先记收益再判动量（收盘信号次日生效）。"""
        pos, value, switches = float(start_pos), 1.0, 0
        day = d0 + pd.Timedelta(days=1)
        while day <= d1:
            value *= 1.0 + (float(pct.loc[day]) if pos > 0.5 else usdt_day)
            if day < d1:
                anchor = day - pd.Timedelta(days=natural_window)
                if anchor in px.index:
                    move = float(px.loc[day] / px.loc[anchor]) - 1.0
                    if pos > 0.5:
                        if two_way and move < exit_threshold:
                            pos, switches = 0.0, switches + 1
                    elif move > entry:
                        pos, switches = 1.0, switches + 1
            day += pd.Timedelta(days=1)
        return value - 1.0, switches, pos

    net = base_net.copy()
    episodes, states = [], []
    for d0, d1 in pairs:
        j = int(dates.get_loc(d1))
        t0, t1 = int(targets[j - 1]), int(targets[j])
        prev_t = int(targets[j - 2]) if j >= 2 else pc.bond_col
        start_pos = 1.0 if t0 == btc_col else 0.0
        t1_pos = 1.0 if t1 == btc_col else 0.0
        locked = t0 >= 0 and t0 != btc_col          # d0 持创业板指：不干预
        base_ret = float(base_net[j])
        row = {
            "d0": d0.strftime("%Y-%m-%d"),
            "d1": d1.strftime("%Y-%m-%d"),
            "days": int((d1 - d0).days),
            "asset_code": pc.all_codes[t0] if t0 >= 0 else pc.bond,
            "asset": pc.all_codes[t0] if t0 >= 0 else "空仓",
            "btc_gap": float(px.loc[d1] / px.loc[d0] - 1.0),
            "base": base_ret,
            "locked": bool(locked),
        }
        if locked:
            row.update({"ret": base_ret, "delta": 0.0, "switches": 0, "action": "创业板锁定"})
            episodes.append(row)
            continue
        gross, switches, end_pos = run_gap(d0, d1, start_pos)
        start_legs = 0.0 if t0 == prev_t else 2.0
        end_legs = 0.0 if end_pos == t1_pos else 1.0 + end_pos
        ret = gross - (start_legs + switches + end_legs) * cost_rate
        row.update({"ret": ret, "delta": ret - base_ret, "switches": switches,
                    "action": holiday_action(start_pos, end_pos, switches)})
        episodes.append(row)
        states.append({"j": j, "ret": ret, "t0": t0, "t1": t1,
                       "t1_pos": t1_pos, "end_pos": end_pos})

    for state in states:
        net[state["j"]] = state["ret"]               # d1 换成整段假期收益
        if state["j"] + 1 < n:                         # d1+1 修正换手成本
            base_legs = 0.0 if state["t0"] == state["t1"] else 2.0
            end_legs = 0.0 if state["end_pos"] == state["t1_pos"] else 1.0 + state["end_pos"]
            net[state["j"] + 1] += (base_legs - end_legs) * cost_rate

    return {
        "net": net,
        "base_net": base_net,
        "episodes": episodes,
        "count": len(episodes),
        "locked": sum(1 for row in episodes if row["locked"]),
        "triggered": sum(1 for row in episodes if row["switches"] > 0),
        "window": int(window),
        "entry": float(entry),
        "exit_threshold": float(exit_threshold),
        "cost_rate": float(cost_rate),
        "usdt_yield": float(usdt_yield),
        "min_gap_days": int(min_gap_days),
        "natural_window": int(natural_window),
    }


def metrics(nav: np.ndarray, years: float) -> dict:
    """CAGR / 年化波动 / Sharpe / 最大回撤 / Calmar，口径与 bigA._series_metrics 一致。"""
    total = float(nav[-1] / nav[0]) if nav.size > 1 else 1.0
    cagr = total ** (1.0 / years) - 1.0 if years > 0 and total > 0 else 0.0
    daily = np.diff(nav) / nav[:-1] if nav.size > 1 else np.empty(0)
    std = float(daily.std(ddof=1)) if daily.size > 1 else 0.0
    vol = std * math.sqrt(TRADING_DAYS)
    sharpe = ((float(daily.mean()) - RF_ANNUAL / TRADING_DAYS) / std * math.sqrt(TRADING_DAYS)
              if std > 0 else 0.0)
    drawdown = nav / np.maximum.accumulate(nav) - 1.0
    maxdd = float(drawdown.min()) if drawdown.size else 0.0
    return {
        "cagr": cagr,
        "vol": vol,
        "sharpe": sharpe,
        "maxdd": maxdd,
        "calmar": cagr / abs(maxdd) if maxdd < 0 else 0.0,
        "drawdown": drawdown,
    }


def elapsed_years(dates: pd.DatetimeIndex) -> float:
    days = (dates[-1] - dates[0]).days
    return days / 365.25 if days > 0 else len(dates) / TRADING_DAYS


def window_start(dates: pd.DatetimeIndex, years: float | None, start_date: str | None, warmup: int) -> int:
    """窗口起点下标：优先 start_date，其次最近 years 年，都不早于热身期。"""
    lo = min(warmup, len(dates) - 1)
    if start_date:
        cut = max(pd.Timestamp(start_date), dates[lo])
    elif years:
        cut = max(dates[-1] - pd.Timedelta(days=int(365 * years)), dates[lo])
    else:
        return lo
    return int(dates.searchsorted(cut, side="left"))


# ---------------- 明细 ----------------

def _num(value: float, digits: int) -> float | None:
    """取整并挡掉非有限数（JSON 不接受 NaN/Infinity）。"""
    return round(value, digits) if math.isfinite(value) else None


def episodes(dates: pd.DatetimeIndex, prices: np.ndarray, holds: np.ndarray,
             nav: np.ndarray, cost_rate: float, lo: int,
             pool: Pool | None = None) -> tuple[list[dict], list[dict], list[dict]]:
    """按信号日切持仓段，并汇出逐笔成交与年度统计（口径同 bigA._l146064_trade_log）。

    成交价取信号日收盘价；段收益按段首/段尾收盘价计算，费后收益开、平各收一次单边
    成本（换仓是真实的双边成交，切去持币国债也要付费）；窗口首日继承的仓位没有买入
    记录，不收开仓成本；未平仓段收益是浮动收益。
    """
    pc = pool or ASHARE
    n = len(dates)
    labels = dates.strftime("%Y-%m-%d").tolist()        # 逐段取 DatetimeIndex 标量太贵，先摊平
    bounds = (np.flatnonzero(np.diff(holds[lo:]) != 0) + lo + 1).tolist()
    starts = [lo, *bounds]
    segments: list[dict] = []
    for position, start in enumerate(starts):
        closed = position + 1 < len(starts)
        # 换仓日既是旧段的收尾也是新段的开头：买卖同日按同一根收盘价成交，
        # 这样相邻段的段收益连乘就还原回策略净值
        close_idx = starts[position + 1] if closed else n - 1
        col = int(holds[start])
        open_col = col if col >= 0 else pc.bond_col
        open_price = float(prices[start, open_col])
        close_price = float(prices[close_idx, open_col])
        gross = close_price / open_price - 1.0
        inherited = position == 0 and col >= 0
        open_cost = 0.0 if inherited else cost_rate
        close_cost = cost_rate if closed else 0.0
        segments.append({
            "code": pc.bond if col < 0 else pc.all_codes[col],
            "open_date": labels[start],
            "close_date": labels[close_idx],
            "open_price": _num(open_price, 4),
            "close_price": _num(close_price, 4),
            "gross_ret": _num(gross, 6),
            "net_ret": _num(gross - open_cost - close_cost, 6),
            "days": int(close_idx - start),
            "closed": bool(closed),
            "in_pool": col >= 0,
        })

    # 每次换仓拆成「买入新的 + 卖掉旧的」两条成交记录，换仓之间按时间倒序（最新在前）
    trades: list[dict] = []
    for index in range(len(segments) - 1, 0, -1):
        cur, prev = segments[index], segments[index - 1]
        trades.append({"date": cur["open_date"], "code": cur["code"], "side": "buy",
                       "position": "0%→100%", "price": cur["open_price"], "ret": None})
        trades.append({"date": prev["close_date"], "code": prev["code"], "side": "sell",
                       "position": "100%→0%", "price": prev["close_price"], "ret": prev["net_ret"]})

    years = dates[lo:].year.to_numpy()      # 与 nav 等长：nav 已经是裁好窗口的净值
    pool_rows = [row for row in segments if row["in_pool"]]
    by_year: dict[int, list[dict]] = {}
    for row in pool_rows:
        by_year.setdefault(int(row["close_date"][:4]), []).append(row)
    yearly = []
    # 以窗口内的每个年份为基准，而不是只看有持仓的年份：全年空仓（一直持债）也是
    # 一年的业绩，缺了这行「每年收益」就会跳年
    for year in sorted({int(item) for item in years}, reverse=True):
        items = by_year.get(year, [])
        inside = np.flatnonzero(years == year)
        before = np.flatnonzero(years < year)
        base = float(nav[before[-1]]) if before.size else float(nav[0])
        yearly.append({
            "year": year,
            "count": len(items),
            # 没有池内持仓段时胜率与均持无定义，给 None 让前端显示「—」
            "win_rate": _num(sum(1 for item in items if item["net_ret"] > 0) / len(items), 6) if items else None,
            "avg_days": _num(sum(item["days"] for item in items) / len(items), 2) if items else None,
            "return": _num(float(nav[inside[-1]]) / base - 1.0, 6),
        })
    return trades, segments, yearly


# ---------------- 组装 ----------------

def _monthly_win_rate(nav: np.ndarray, bench: np.ndarray, dates: pd.DatetimeIndex) -> float:
    """月度收益跑赢创业板指的比例（月末对月末，口径同 bigA 的 resample('ME').last()）。"""
    period = dates.to_period("M").astype("int64").to_numpy()
    # 变化点 +1 是新月份的首日，所以月末下标要再退一格；最后补上当月最后一个交易日
    edges = np.flatnonzero(np.diff(period) != 0)
    month_ends = np.append(edges, len(period) - 1)
    if month_ends.size < 2:
        return 0.0
    strat = nav[month_ends[1:]] / nav[month_ends[:-1]] - 1.0
    base = bench[month_ends[1:]] / bench[month_ends[:-1]] - 1.0
    return float((strat > base).mean())


def engine(prices: np.ndarray, window: int, entry: float, exit_threshold: float,
           cost_rate: float = COST_PER_SIDE, pool: Pool | None = None,
           entry_window: int | None = None, exit_window: int | None = None) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """全历史信号：(目标列号, 滞后持有列号, 净收益, 换手额)。

    参数网格每换一次阈值就要重跑一遍状态机，但只有这一步和参数有关，
    后面的分段统计都是在净收益数组上切片，所以寻优不额外吃性能。
    """
    holds = target_index(prices, int(window), float(entry), float(exit_threshold), pool,
                         entry_window, exit_window)
    held = held_columns(holds, pool)
    net, turnover = net_returns(prices, held, cost_rate)
    return holds, held, net, turnover


def performance(prices: np.ndarray, dates: pd.DatetimeIndex, window: int | None = None,
                entry: float | None = None, exit_threshold: float | None = None,
                cost_rate: float = COST_PER_SIDE,
                years: float | None = None, start_date: str | None = None,
                pool: Pool | None = None, net_override: np.ndarray | None = None,
                entry_window: int | None = None, exit_window: int | None = None) -> dict:
    """只算指标不算明细，给参数对比与网格寻优复用（一次调用约 2ms）。

    参数为空时取池配置的默认值；start_date 为空表示不裁起点（从热身期末开始），
    由调用方决定是否传池起点——直接在这里兑底会用 start_date 把 years 挡掉。
    热身期取三窗最大值：三个窗口都出涨幅之后才可能有信号。
    """
    pc = pool or ASHARE
    window = pc.window if window is None else window
    entry = pc.entry if entry is None else entry
    exit_threshold = pc.exit_threshold if exit_threshold is None else exit_threshold
    check(window, entry, exit_threshold, cost_rate, entry_window, exit_window)
    holds, held, net_all, turnover_all = engine(prices, window, entry, exit_threshold, cost_rate, pc,
                                                entry_window, exit_window)
    lo = window_start(dates, years, start_date, max(windows(window, entry_window, exit_window)))
    span = slice(lo, len(dates))
    if net_override is not None and len(net_override) != len(dates):
        raise ValueError("net_override 必须与完整行情等长")
    # 补丁只重写日收益，持仓/换手仍是基线：假期内的额外一手不计进 turnover
    seg = net_all[span] if net_override is None else np.asarray(net_override, dtype=float)[span]
    nav = 100.0 * np.cumprod(1.0 + seg) / (1.0 + seg[0])
    turn = turnover_all[span].copy()
    turn[0] = 0.0                       # 窗口首日沿用上一段持仓，不算一次换仓
    span_years = elapsed_years(dates[span])
    stats = metrics(nav, span_years)
    # 开仓/换仓计数先在全历史上 shift 再切窗口，否则窗口首日已持仓会被误记成一次开仓
    in_pool = holds >= 0
    prev_in_pool = np.append(False, in_pool[:-1])
    prev_hold = np.append(holds[0], holds[:-1])
    return {
        "holds": holds,
        "held": held,
        "net": seg,
        "nav": nav,
        "turnover": turn,
        "lo": lo,
        "years": span_years,
        "stats": stats,
        "switches": int((turn > 1e-12).sum()),
        "turnover_annual": float(turn.sum()) / span_years if span_years > 0 else 0.0,
        "entries": int((in_pool & ~prev_in_pool)[span].sum()),
        "hold_changes": int((in_pool & (holds != prev_hold))[span].sum()),
        "bond_pct": float((held[span] == pc.bond_col).mean()),
    }


def spans(prices: np.ndarray, dates: pd.DatetimeIndex, window: int | None = None,
          entry: float | None = None, exit_threshold: float | None = None,
          cost_rate: float = COST_PER_SIDE,
          years_list: tuple[int, ...] | None = None, pool: Pool | None = None,
          net_override: np.ndarray | None = None,
          entry_window: int | None = None, exit_window: int | None = None) -> list[dict]:
    """各周期（最近 N 年 / 0 表示全部）的区间总收益，给页面周期按钮直接用。

    只复用 performance（一次约 2ms），不构造净值序列与逐笔——按钮上只要两个数。
    years=0 与前端「全部」按钮同值，落到池配置的起点；有 years 时不能同时给 start_date，
    否则 window_start 里 start_date 会压过 years，1/3/5/10 年档全被拉成全历史。
    """
    pc = pool or ASHARE
    out = []
    for years in (pc.spans if years_list is None else years_list):
        perf = performance(prices, dates, window, entry, exit_threshold, cost_rate,
                           years=int(years) or None,
                           start_date=None if years else pc.start, pool=pc,
                           net_override=net_override,
                           entry_window=entry_window, exit_window=exit_window)
        nav = perf["nav"]
        out.append({
            "years": int(years),
            "start": dates[perf["lo"]].strftime("%Y-%m-%d"),
            "end": dates[-1].strftime("%Y-%m-%d"),
            "total": float(nav[-1] / nav[0] - 1.0),
            "cagr": perf["stats"]["cagr"],
        })
    return out


def run(closes: pd.DataFrame, window: int | None = None, entry: float | None = None,
        exit_threshold: float | None = None, cost_rate: float = COST_PER_SIDE,
        years: float | None = None, start_date: str | None = None, detail: bool = True,
        pool: Pool | None = None, net_override: np.ndarray | None = None,
        holiday_rows: list[dict] | None = None,
        entry_window: int | None = None, exit_window: int | None = None) -> dict:
    """双动量轮动回测主入口，返回前端可直接渲染的结构。

    信号一律在完整历史上算完再裁窗口，否则窗口首日会被热身期污染。
    window/entry/exit_threshold 为空时取池配置的默认值（A 股或 BTC）。
    net_override 只换日收益（长假补丁）：指标/净值走补丁，逐笔仍按基线持仓切段；
    holiday_rows 是补丁里真正动过手的长假段，作为 holiday-buy/holiday-sell
    混进 trades（日期记在节后首日），持仓与净值都不受它影响。
    """
    pc = pool or ASHARE
    window = pc.window if window is None else window
    entry = pc.entry if entry is None else entry
    exit_threshold = pc.exit_threshold if exit_threshold is None else exit_threshold
    rank_w, entry_w, exit_w = windows(int(window), entry_window, exit_window)
    missing = [code for code in pc.all_codes if code not in closes.columns]
    if missing:
        raise ValueError(f"缺少指数数据: {', '.join(missing)}")
    if len(closes) <= max(rank_w, entry_w, exit_w) + 1:
        raise ValueError(f"指数数据不足，至少需要 {max(rank_w, entry_w, exit_w) + 2} 个共同交易日")
    dates = closes.index
    prices = closes[pc.all_codes].to_numpy(dtype=float)

    base = performance(prices, dates, window, entry, exit_threshold, cost_rate, years, start_date, pc,
                       entry_window=entry_window, exit_window=exit_window)
    perf = base if net_override is None else performance(
        prices, dates, window, entry, exit_threshold, cost_rate, years, start_date, pc,
        net_override=net_override, entry_window=entry_window, exit_window=exit_window)
    lo = perf["lo"]
    span = slice(lo, len(dates))
    window_dates = dates[span]
    stats = perf["stats"]

    metrics_rows = [{
        "code": "STRATEGY",
        "cagr": stats["cagr"], "vol": stats["vol"], "sharpe": stats["sharpe"],
        "maxdd": stats["maxdd"], "calmar": stats["calmar"],
        "total": float(perf["nav"][-1] / perf["nav"][0] - 1.0),
        "turnover": perf["turnover_annual"], "switches": perf["switches"],
        "entries": perf["entries"], "hold_changes": perf["hold_changes"],
        "bond_pct": perf["bond_pct"],
        "win_rate": 0.0,
    }]
    bench_navs = {}
    for col, code in enumerate(pc.all_codes):
        series = prices[span, col]
        bench_navs[code] = 100.0 * series / series[0]
        bench = metrics(bench_navs[code], perf["years"])
        metrics_rows.append({
            "code": code, "cagr": bench["cagr"], "vol": bench["vol"], "sharpe": bench["sharpe"],
            "maxdd": bench["maxdd"], "calmar": bench["calmar"],
            "total": float(bench_navs[code][-1] / 100.0 - 1.0),
            "turnover": 0.0, "switches": 0, "entries": 0, "hold_changes": 0,
            "bond_pct": 1.0 if code == pc.bond else 0.0, "win_rate": 0.0,
        })
    metrics_rows[0]["win_rate"] = _monthly_win_rate(perf["nav"], bench_navs[pc.pool[0]], window_dates)

    result = {
        "meta": {
            "strategy": "momentum",
            "start": window_dates[0].strftime("%Y-%m-%d"),
            "end": window_dates[-1].strftime("%Y-%m-%d"),
            "bars": len(window_dates),
            "years": round(perf["years"], 3),
            "pool": list(pc.pool),
            "bond": pc.bond,
            "pool_key": pc.key,
            "window": int(window),
            "entry_window": entry_w,
            "exit_window": exit_w,
            "entry": float(entry),
            "exit_threshold": float(exit_threshold),
            "cost_rate": float(cost_rate),
            "rule": rule_text(int(window), float(entry), float(exit_threshold), pc.bond_label,
                              entry_window, exit_window),
            "signal_lag_days": 1,
            "net_source": "baseline" if net_override is None else "holiday_overlay",
        },
        "metrics": payload.round_numbers(metrics_rows),
        "series": [],
        "drawdown": [],
        "trades": [],
        "episodes": [],
        "yearly": [],
        "sensitivity": [],
    }
    if not detail:
        return result

    result["series"] = (
        [{"code": "STRATEGY", "points": payload.points(window_dates, perf["nav"])}]
        + [{"code": code, "points": payload.points(window_dates, bench_navs[code])} for code in pc.all_codes]
    )
    result["drawdown"] = payload.points(window_dates, np.minimum(stats["drawdown"], 0.0))
    # 明细以基线持仓为准：补丁不改持仓，按补丁净值切段会得到对不上的段收益；
    # 补丁的成交单独插进来（holiday-buy/sell），日期记节后首日，收益就是净值那一根
    trades, segments, yearly = episodes(dates, prices, base["holds"], base["nav"],
                                        cost_rate, base["lo"], pc)
    result["trades"] = sorted(trades + holiday_trades(holiday_rows, window_dates[0]),
                              key=lambda row: row["date"], reverse=True)
    result["episodes"] = segments
    result["yearly"] = yearly

    for label, override in (
        ("成本×2", {"cost_rate": cost_rate * 2}),
        ("成本×3", {"cost_rate": cost_rate * 3}),
        (f"窗口{int(window) - 1}", {"window": int(window) - 1}),
        (f"窗口{int(window) + 1}", {"window": int(window) + 1}),
        (f"开仓{entry * 50:.2f}%", {"entry": entry * 0.5}),
        (f"开仓{entry * 200:.2f}%", {"entry": entry * 2}),
    ):
        params = {"window": window, "entry_window": entry_window, "exit_window": exit_window,
                  "entry": entry, "exit_threshold": exit_threshold, "cost_rate": cost_rate}
        params.update(override)
        try:
            other = performance(prices, dates, years=years, start_date=start_date, pool=pc, **params)
        except ValueError:
            continue
        row = other["stats"]
        # stats 里还挂着逐根 drawdown 数组，只取标量，别把它带进 JSON
        result["sensitivity"].append({
            "label": label, "switches": other["switches"],
            "cagr": row["cagr"], "sharpe": row["sharpe"], "maxdd": row["maxdd"], "calmar": row["calmar"],
        })
    result["sensitivity"] = payload.round_numbers(result["sensitivity"])
    return result


def period_ranges(dates: pd.DatetimeIndex, window: int,
                  train: tuple[str, str] = ("2014-01-02", "2020-12-31"),
                  test_start: str = "2021-01-01") -> dict[str, tuple[int, int]]:
    """分段回测的下标区间；all 从共同历史起点算，train/test 用来判断是否样本内自嗨。"""
    n = len(dates)
    ranges = {
        "all": (window_start(dates, None, ALL_START, window), n),
        "train": (int(dates.searchsorted(pd.Timestamp(train[0]))),
                  int(dates.searchsorted(pd.Timestamp(train[1]), side="right"))),
        "test": (int(dates.searchsorted(pd.Timestamp(test_start))), n),
    }
    for years in (1, 3, 5, 10):
        ranges[str(years)] = (window_start(dates, float(years), None, window), n)
    return ranges


def search(prices: np.ndarray, dates: pd.DatetimeIndex, grid,
           cost_rate: float = COST_PER_SIDE, periods: tuple[str, ...] | None = None,
           train: tuple[str, str] = ("2014-01-02", "2020-12-31"),
           test_start: str = "2021-01-01") -> list[dict]:
    """参数网格寻优：每个组合给出各分段的 CAGR/Sharpe/回撤与换仓次数。

    这就是得出 optimized 预设的那把尺子。每个组合只跑一遍状态机，分段只在切好的
    净收益数组上重定基，所以千级网格也只是秒级；只看全样本 CAGR 会挑到尖峰，必须
    同时看窗口邻域和验证段，样本内外都站得住才算平台。
    """
    rows = []
    for window, entry, exit_threshold in grid:
        _, _, net, turnover = engine(prices, window, entry, exit_threshold, cost_rate)
        ranges = period_ranges(dates, int(window), train, test_start)
        item = {"window": int(window), "entry": float(entry), "exit_threshold": float(exit_threshold)}
        for label in (periods or tuple(ranges)):
            lo, hi = ranges[label]
            if hi - lo < 2:
                continue
            seg = net[lo:hi]
            nav = 100.0 * np.cumprod(1.0 + seg) / (1.0 + seg[0])
            stats = metrics(nav, elapsed_years(dates[lo:hi]))
            item[f"{label}_cagr"] = round(stats["cagr"], 6)
            item[f"{label}_sharpe"] = round(stats["sharpe"], 4)
            item[f"{label}_maxdd"] = round(stats["maxdd"], 6)
        lo_all, hi_all = ranges["all"]
        span = slice(lo_all, hi_all)
        item["switches"] = int((turnover[span] > 1e-12).sum())
        rows.append(item)
    return rows


def grid_coarse():
    """粗网格：窗口 5-40 日 × 开仓 0-5% × 平仓 0 至 -4%，用于定位平台在哪个区域。"""
    return list(itertools.product(
        range(5, 41, 5),
        (0.0, 0.005, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05),
        (0.0, -0.005, -0.01, -0.02, -0.03, -0.04),
    ))


def grid_fine():
    """细网格：窗口 16-24 日 × 开仓 1.5-5%（步长 0.25%）× 平仓 0 至 -1%。"""
    return [
        (window, 0.015 + 0.0025 * step, exit_threshold)
        for window in range(16, 25)
        for step in range(15)
        for exit_threshold in (0.0, -0.0025, -0.005, -0.01)
    ]


def _row_text(tag: str, row: dict) -> str:
    stats = row.get("stats", row)
    return (f"{tag:<26} CAGR {stats['cagr'] * 100:>6.2f}%  Sharpe {stats['sharpe']:>5.2f}  "
            f"最大回撤 {stats['maxdd'] * 100:>7.2f}%  Calmar {stats['calmar']:>5.2f}  "
            f"换仓 {row.get('switches', 0):>4}")


if __name__ == "__main__":
    import argparse
    import time

    from . import data

    parser = argparse.ArgumentParser()
    parser.add_argument("--grid", choices=("coarse", "fine"), help="跑参数网格而不是打印锚点")
    parser.add_argument("--top", type=int, default=12)
    parser.add_argument("--sort", default="all_cagr", help="网格排序字段")
    args = parser.parse_args()

    closes = data.load_closes(ALL_CODES)
    dates, prices = closes.index, closes[ALL_CODES].to_numpy(dtype=float)
    print(f"样本 {dates[0].date()} → {dates[-1].date()}，{len(dates)} 个共同交易日")

    if args.grid:
        started = time.perf_counter()
        rows = search(prices, dates, grid_coarse() if args.grid == "coarse" else grid_fine())
        frame = pd.DataFrame(rows)
        print(f"{len(rows)} 个组合，耗时 {time.perf_counter() - started:.1f}s"
              f"（{(time.perf_counter() - started) / max(len(rows), 1) * 1000:.1f} ms/个）")
        columns = [c for c in ("window", "entry", "exit_threshold", "all_cagr", "all_sharpe",
                               "all_maxdd", "10_cagr", "train_cagr", "test_cagr", "test_sharpe",
                               "switches") if c in frame.columns]
        for _, row in frame.sort_values(args.sort, ascending=False).head(args.top)[columns].iterrows():
            print(f"w={int(row.window):>2} e={row.entry * 100:>5.2f}% x={row.exit_threshold * 100:>6.2f}% " +
                  " ".join(f"{col.removesuffix('_cagr').removesuffix('_sharpe').removesuffix('_maxdd')}"
                           f"={row[col]:.4f}" for col in columns[3:-1]) + f" n={int(row.switches)}")
    else:
        for name, item in PRESETS.items():
            perf = performance(prices, dates, item["window"], item["entry"], item["exit_threshold"],
                               entry_window=item.get("entry_window"),
                               exit_window=item.get("exit_window"))
            print(_row_text(f"{name} {item['label']}", {**perf, "stats": perf["stats"]}))
        for window in (19, 20, 21):
            perf = performance(prices, dates, window, ENTRY, 0.0)
            print(_row_text(f"邻域 窗口{window}", {**perf, "stats": perf["stats"]}))
