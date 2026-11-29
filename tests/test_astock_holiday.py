"""长假补丁（复刻 bigA 的「非交易日 BTC 动量 O1e24」）：只开仓、锁创业板、USDT 计息。

全部用合成行情，不联网、不读真实 CSV；口径逐条对应 bigA momentum_backtest.build_btc_holiday_nets。
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from astock import momentum

BTC = momentum.BTC_POOL[0]
GEM = momentum.BTC_POOL[1]
BOND = momentum.BTC_BOND


def long_holiday_setup(gem_step=1.0, holiday_gain=0.20, holiday_tail=0.0):
    """两次开盘之间跨 18 天（1/23 → 2/10），假期内 BTC 单边上涨 holiday_gain。

    创业板指与国债指数横盘；window=2、entry=2% 时假期前必然空仓，
    补丁要做的就是把「假期内 BTC 上涨」吃进 d1 那一天。
    """
    dates = pd.DatetimeIndex(
        list(pd.bdate_range("2020-01-02", periods=16))        # 01-02 ~ 01-23
        + list(pd.bdate_range("2020-02-10", periods=16))      # 02-10 ~ 03-02
    )
    calendar = pd.date_range("2019-12-01", "2020-03-31", freq="D")
    holiday = (calendar > pd.Timestamp("2020-01-23")) & (calendar < pd.Timestamp("2020-02-10"))
    # 假期前半段按 holiday_gain 涨到位，后半段按 holiday_tail 回吐（0 = 不回吐）
    marks = np.flatnonzero(holiday)
    half = max(len(marks) // 2, 1)
    head = np.cumsum(holiday & (np.arange(len(calendar)) < marks[half]))
    tail = np.cumsum(holiday & (np.arange(len(calendar)) >= marks[half]))
    daily = (1.0 + holiday_gain) ** (1.0 / half) - 1.0
    tail_daily = (1.0 + holiday_tail) ** (1.0 / max(len(marks) - half, 1)) - 1.0
    btc = pd.Series(100.0 * (1.0 + daily) ** head * (1.0 + tail_daily) ** tail, index=calendar)
    gem = 100.0 * gem_step ** np.arange(len(dates))
    prices = np.column_stack([np.interp(
        dates.view("int64"), btc.index.view("int64"), btc.to_numpy()), gem, np.full(len(dates), 100.0)])
    return dates, prices, btc


def overlay(prices, dates, btc, **kwargs):
    params = {"window": 2, "entry": 0.02, "exit_threshold": -0.005,
              "pool": momentum.BTC, "natural_window": 2}
    params.update(kwargs)
    return momentum.holiday_overlay(prices, dates, btc, **params)


def test_overlay_defaults_follow_the_pool_parameters():
    """不传参数时必须用池默认（BTC 是 24/9.5%/2.6%），否则 base_net 会与主回测对不上。"""
    dates, prices, btc = long_holiday_setup()
    _, _, engine_net, _ = momentum.engine(
        prices, momentum.BTC.window, momentum.BTC.entry, momentum.BTC.exit_threshold,
        momentum.COST_PER_SIDE, momentum.BTC)

    patch = momentum.holiday_overlay(prices, dates, btc, pool=momentum.BTC)

    np.testing.assert_allclose(patch["base_net"], engine_net, rtol=0, atol=1e-15)


def test_holiday_patch_buys_bitcoin_and_books_the_gap_on_d1():
    """d0 空仓 + 假期内 BTC +20%：补丁开仓一次并持有到 d1，d1 吃下整段涨幅。"""
    dates, prices, btc = long_holiday_setup()
    result = overlay(prices, dates, btc)

    assert result["count"] == 1
    assert result["locked"] == 0
    assert result["triggered"] == 1
    episode = result["episodes"][0]
    assert (episode["d0"], episode["d1"]) == ("2020-01-23", "2020-02-10")
    assert episode["locked"] is False
    assert episode["switches"] == 1
    assert episode["action"] == "买入持有"

    at_d1 = list(dates).index(pd.Timestamp("2020-02-10"))
    assert result["base_net"][at_d1] == pytest.approx(0.0)      # 基线空仓持债，假期零收益
    assert result["net"][at_d1] > 0.10                          # 补丁吃到大半涨幅


def test_holiday_patch_locks_when_gem_is_held_at_d0():
    """d0 持创业板指时整段锁定：不干预 A 股信号，补丁净值与基线逐位相同。"""
    dates, prices, btc = long_holiday_setup(gem_step=1.03)
    result = overlay(prices, dates, btc)

    assert result["count"] == 1
    assert result["locked"] == 1
    assert result["triggered"] == 0
    assert result["episodes"][0]["locked"] is True
    assert result["episodes"][0]["action"] == "创业板锁定"
    np.testing.assert_allclose(result["net"], result["base_net"], rtol=0, atol=0)


def test_holiday_patch_only_buys_and_never_sells_inside_the_gap():
    """假期先涨后跌：只开仓不卖出，回吐全部吃满，比基线空仓更差也不跑。"""
    dates, prices, btc = long_holiday_setup(holiday_gain=0.25, holiday_tail=-0.20)
    result = overlay(prices, dates, btc)

    episode = result["episodes"][0]
    assert episode["switches"] == 1 and episode["action"] == "买入持有"
    assert episode["ret"] < episode["base"], "跌回去也必须拿着，不能偷偷择时卖出"

    two_way = overlay(prices, dates, btc, two_way=True)
    assert two_way["episodes"][0]["switches"] == 2, "two_way 才允许假期内卖出"


def test_holiday_patch_earns_usdt_interest_while_waiting():
    """BTC 假期不动手：空仓现金按 3% 年化逐日计息，净值与 bigA 同口径。"""
    dates, prices, btc = long_holiday_setup(holiday_gain=0.0)
    result = overlay(prices, dates, btc, usdt_yield=0.03)

    usdt_day = (1.0 + 0.03) ** (1.0 / 365.0) - 1.0
    holiday_days = (pd.Timestamp("2020-02-10") - pd.Timestamp("2020-01-23")).days
    episode = result["episodes"][0]
    assert episode["switches"] == 0 and episode["action"] == "不动"
    assert episode["ret"] == pytest.approx((1.0 + usdt_day) ** holiday_days - 1.0, rel=1e-9)


def test_run_takes_the_patched_net_but_keeps_trades_on_baseline():
    """净值/区间收益走补丁，逐笔与年度统计仍用基线持仓：与 bigA 的明细口径一致。"""
    dates, prices, btc = long_holiday_setup()
    frame = pd.DataFrame(prices, index=dates, columns=momentum.BTC_ALL_CODES)
    params = {"window": 2, "entry": 0.02, "exit_threshold": -0.005, "pool": momentum.BTC}
    patch = momentum.holiday_overlay(prices, dates, btc, natural_window=2, **params)

    base = momentum.run(frame, **params)
    patched = momentum.run(frame, net_override=patch["net"], **params)

    assert patched["metrics"][0]["total"] > base["metrics"][0]["total"]
    assert patched["trades"] == base["trades"], "补丁不动 A 股信号，逐笔必须原样"
    assert patched["yearly"] == base["yearly"]
    assert patched["meta"]["net_source"] == "holiday_overlay"
    assert base["meta"]["net_source"] == "baseline"

    rows = momentum.spans(prices, dates, years_list=(0,), net_override=patch["net"], **params)
    assert rows[0]["total"] == pytest.approx(patched["metrics"][0]["total"], abs=1e-6)   # metrics 已取整