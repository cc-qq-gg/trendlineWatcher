"""BTC 双动量的 14:50 检测：A 股交易日走盘中价，长假走 OKX 现价 + 24 自然日动量。

全部用合成行情与注入的报价源，不联网、不碰 SMTP。
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from astock import daily, daily_btc, momentum


@pytest.fixture(autouse=True)
def _compare_in_tmp(tmp_path, monkeypatch):
    """对照表默认落在仓库 data/ 下：测试一律挪到临时目录，别把真实表写脏。"""
    monkeypatch.setattr(daily, "COMPARE_PATH", tmp_path / "intraday_compare.csv")


def btc_frame(days=120, last="2026-02-13", step=1.01):
    """BTC 单边上涨、创业板与国债横盘：动量二选一里 BTC 一直第一。"""
    dates = pd.bdate_range(end=last, periods=days, name="trade_date")
    return pd.DataFrame({
        momentum.BTC_POOL[0]: 100.0 * step ** np.arange(days),
        momentum.BTC_POOL[1]: np.full(days, 100.0),
        momentum.BTC_BOND: np.full(days, 100.0),
    }, index=dates)[momentum.BTC_ALL_CODES]


def holiday_series(start="2026-01-01", end="2026-03-10", gain=0.25):
    """自然日 BTC 日线：02-14 起按 gain 涨到位，用来模拟春节期间的行情。

    起点必须早于「检测日 − 24 个自然日」，否则回看锚点落空、动量算不出来。
    """
    calendar = pd.date_range(start, end, freq="D")
    moving = calendar >= pd.Timestamp("2026-02-14")
    steps = np.cumsum(moving)
    return pd.Series(100.0 * (1.0 + gain) ** (steps / max(steps.max(), 1)), index=calendar)


def fetch_ok(codes, today, trace):
    return {code: 100.0 for code in codes}


def fetch_traced(codes, today, trace):
    """真实取数会给每个代码记下来源；A 股三家都命中东财日K。"""
    trace.update({code: daily.PRIMARY_SOURCE for code in codes})
    return {code: 100.0 for code in codes}


class Mailer:
    def __init__(self):
        self.calls = []

    def __call__(self, subject, body, html_body=None):
        self.calls.append((subject, body, html_body))


def test_okx_price_retries_after_a_timeout():
    """实盘一天只有 14:50 一次机会：读超时要重试，不能因为一次抖了就放弃当天判定。"""
    class Flaky:
        def __init__(self):
            self.calls = 0

        def publicGetMarketTicker(self, params):
            self.calls += 1
            if self.calls < 3:
                raise RuntimeError("RequestTimeout")
            return {"data": [{"last": "123.45"}]}

    client = Flaky()
    slept = []
    assert daily_btc.okx_price(client=client, sleeper=slept.append) == 123.45
    assert client.calls == 3
    assert len(slept) == 2


def test_okx_price_gives_up_after_the_retries():
    """重试用尽：把最后一个异常抛出去，由 run 转成提醒邮件，不能静默假成功。"""
    class Dead:
        def publicGetMarketTicker(self, params):
            raise RuntimeError("RequestTimeout")

    with pytest.raises(RuntimeError):
        daily_btc.okx_price(client=Dead(), retries=2, sleeper=lambda seconds: None)


def test_okx_price_raises_the_default_http_timeout(monkeypatch):
    """公共配置只给 3 秒，对走代理的 OKX 太短：检测层自己放宽，不动交易侧配置。"""
    seen = {}

    class Client:
        def publicGetMarketTicker(self, params):
            return {"data": [{"last": "1"}]}

    from btc_strategy import okx_history

    def fake_create(config):
        seen.update(config)
        return Client()

    monkeypatch.setattr(okx_history, "create_exchange", fake_create)
    daily_btc.okx_price()
    assert seen["timeout"] >= 15000


def test_trading_day_reports_the_target_with_btc_pool():
    """A 股 14:50 有报价：BTC 用现价、A 股用盘中价，信号走 BTC 池。"""
    result = daily_btc.run(
        today="2026-02-13", now=pd.Timestamp("2026-02-13 14:50"),
        frame=btc_frame(), fetch=fetch_ok, quote=lambda: 52000.0,
        log_path="/tmp/astock_btc_test_log.txt")

    assert result["reason"] == "dry-run"
    assert result["mode"] == "trading"
    assert "BTC" in result["body"] and "创业板指" in result["body"]
    assert result["signal"]["target_code"] in set(momentum.BTC_ALL_CODES)


def test_holiday_buys_bitcoin_once_the_break_passes_the_threshold():
    """春节第 7 天、A 股无报价、24 自然日动量超阈值：发出「长假买入」并带上 OKX 现价。"""
    result = daily_btc.run(
        today="2026-02-20", now=pd.Timestamp("2026-02-20 14:50"),
        frame=btc_frame(), daily_series=holiday_series(), fetch=lambda codes, day, trace: {},
        quote=lambda: 125.0, log_path="/tmp/astock_btc_test_log.txt")

    assert result["reason"] == "dry-run"
    assert result["mode"] == "holiday"
    signal = result["signal"]
    assert signal["action"] == "长假买入"
    assert signal["days"] >= momentum.HOLIDAY_MIN_GAP_DAYS
    assert signal["momentum"] > momentum.BTC_ENTRY
    assert "长假买入" in result["subject"]
    assert "125" in result["body"], "现价要出现在正文里"


def test_holiday_waits_when_momentum_is_below_the_entry_line():
    """假期内 BTC 没走出来：只记录、不发信，避免每天一封噪音。"""
    result = daily_btc.run(
        today="2026-02-20", now=pd.Timestamp("2026-02-20 14:50"),
        frame=btc_frame(), daily_series=holiday_series(gain=0.01), fetch=lambda codes, day, trace: {},
        quote=lambda: 101.0, log_path="/tmp/astock_btc_test_log.txt")

    assert result["mode"] == "holiday"
    assert result["signal"]["action"] == "长假不动"
    assert result["reason"] == "holiday-no-op"


def gap_frame():
    """春节前后两张表拼起来：02-13 收市后一直休到 02-24，之后行情照旧。

    补跑 --date 时 frame 里已经有比检测日更新的收盘，"距上一个交易日几天"
    必须看检测日之前的最后一行，而不是整张表的最末行。
    """
    head = pd.bdate_range(end="2026-02-13", periods=120, name="trade_date")
    tail = pd.bdate_range("2026-02-24", "2026-03-31", name="trade_date")
    dates = head.append(tail)
    n = len(dates)
    return pd.DataFrame({
        momentum.BTC_POOL[0]: 100.0 * 1.01 ** np.arange(n),
        momentum.BTC_POOL[1]: np.full(n, 100.0),
        momentum.BTC_BOND: np.full(n, 100.0),
    }, index=dates)[momentum.BTC_ALL_CODES]


def test_backfill_counts_days_from_the_last_close_before_the_date():
    """补跑 02-20：table 里已有 02-24 以后的收盘，仍应认 02-13 为上一个交易日 → 长假。"""
    result = daily_btc.run(
        today="2026-02-20", now=pd.Timestamp("2026-02-20 14:50"),
        frame=gap_frame(), daily_series=holiday_series(), fetch=lambda codes, day, trace: {},
        quote=lambda: 125.0, log_path="/tmp/astock_btc_test_log.txt")

    assert result["mode"] == "holiday"
    assert result["signal"]["days"] == 7, "02-13 → 02-20 是 7 个自然日"
    assert result["signal"]["action"] == "长假买入"


def test_pool_line_lists_bitcoin_once():
    """BTC 的中文名就是代码，不能再拼成「BTC BTC」。"""
    result = daily_btc.run(
        today="2026-02-13", now=pd.Timestamp("2026-02-13 14:50"),
        frame=btc_frame(), fetch=fetch_traced, quote=lambda: 52000.0,
        log_path="/tmp/astock_btc_test_log.txt")

    assert "池  BTC · 创业板指 sz.399006 · 国债指数 sh.000012" in result["body"]
    assert "BTC BTC" not in result["html"]


def test_okx_is_not_reported_as_a_fallback_source():
    """BTC 走 OKX 是设计如此，不能被写成「东财日K 不可用，已切备用源」。"""
    result = daily_btc.run(
        today="2026-02-13", now=pd.Timestamp("2026-02-13 14:50"),
        frame=btc_frame(), fetch=fetch_traced, quote=lambda: 52000.0,
        log_path="/tmp/astock_btc_test_log.txt")

    assert "东财日K / OKX" in result["body"]
    assert "备用源" not in result["body"]


def test_four_day_break_counts_as_a_holiday():
    """清明（04-03 周五收市 → 04-07 周二开市，间隔 4 天）从这一档起算长假。"""
    result = daily_btc.run(
        today="2026-04-07", now=pd.Timestamp("2026-04-07 14:50"),
        frame=btc_frame(last="2026-04-03"),
        daily_series=holiday_series(start="2025-12-01", end="2026-04-30"),
        fetch=lambda codes, day, trace: {}, quote=lambda: 160.0,
        log_path="/tmp/astock_btc_test_log.txt")

    assert result["mode"] == "holiday"
    assert result["signal"]["days"] == 4
    assert result["signal"]["action"] == "长假买入"


def test_missing_calendar_file_falls_back_to_the_builtin_table(tmp_path, monkeypatch):
    """服务器上没合上休市表：内置表顶上，4 天长假照样认出来，而且日志留痕。"""
    monkeypatch.setattr(daily_btc.holidays, "CLOSED_PATH", tmp_path / "gone.txt")
    log = tmp_path / "daily_btc_log.txt"
    result = daily_btc.run(
        today="2026-04-07", now=pd.Timestamp("2026-04-07 14:50"),
        frame=btc_frame(last="2026-04-03"),
        daily_series=holiday_series(start="2025-12-01", end="2026-04-30"),
        fetch=lambda codes, day, trace: {}, quote=lambda: 160.0,
        log_path=log)

    assert result["mode"] == "holiday" and result["signal"]["days"] == 4
    assert "calendar-builtin" in log.read_text(encoding="utf-8")


def test_holiday_inside_the_break_uses_the_next_trading_day():
    """清明 04-06（假期唯一工作日）：只能算出「已休 3 天」，
    但整段到 04-07 开市是 4 天，靠休市表算对才不会被判成短休。"""
    result = daily_btc.run(
        today="2026-04-06", now=pd.Timestamp("2026-04-06 14:50"),
        frame=btc_frame(last="2026-04-03"),
        daily_series=holiday_series(start="2025-12-01", end="2026-04-30"),
        fetch=lambda codes, day, trace: {}, quote=lambda: 160.0,
        calendar=(set(), pd.Timestamp("2026-04-30")),
        log_path="/tmp/astock_btc_test_log.txt")

    assert result["mode"] == "holiday"
    assert result["signal"]["days"] == 3, "假期第 3 天，但整段是 4 天"
    assert result["signal"]["action"] == "长假买入"


def test_stale_calendar_falls_back_to_the_old_gap_rule():
    """休市表没维护到这段：退回「已休市天数」，宁可漏也不把交易日当假期。"""
    result = daily_btc.run(
        today="2026-04-06", now=pd.Timestamp("2026-04-06 14:50"),
        frame=btc_frame(last="2026-04-03"),
        daily_series=holiday_series(start="2025-12-01", end="2026-04-30"),
        fetch=lambda codes, day, trace: {}, quote=lambda: 160.0,
        calendar=(set(), pd.Timestamp("2026-03-31")),
        log_path="/tmp/astock_btc_test_log.txt")

    assert result["mode"] == "short-break"
    assert result["sent"] is False
    assert "signal" not in result


def test_holiday_is_decided_on_the_first_closed_workday():
    """春节 02-16 是假期第一个工作日：日历知道 02-24 才开市，整段 11 天，
    不用再等「已休满 N 天」；动量不够就安静地不动。"""
    result = daily_btc.run(
        today="2026-02-16", now=pd.Timestamp("2026-02-16 14:50"),
        frame=btc_frame(), daily_series=holiday_series(gain=0.01), fetch=lambda codes, day, trace: {},
        quote=lambda: 101.0, log_path="/tmp/astock_btc_test_log.txt")

    assert result["mode"] == "holiday"
    assert result["signal"]["days"] == 3, "假期第 3 天（02-13 → 02-16），不等于整段长度"
    assert result["signal"]["action"] == "长假不动"
    assert result["reason"] == "holiday-no-op"


def test_holiday_mail_carries_the_no_stop_loss_caveat():
    """只开仓不卖出是这条策略最大的风险，邮件必须把「没有止损」写在明面上。"""
    mailer = Mailer()
    result = daily_btc.run(
        today="2026-02-24", now=pd.Timestamp("2026-02-24 14:50"),
        frame=btc_frame(), daily_series=holiday_series(), fetch=lambda codes, day, trace: {},
        quote=lambda: 125.0, send=True, mailer=mailer,
        log_path="/tmp/astock_btc_test_log.txt")

    assert result["sent"] is True and len(mailer.calls) == 1
    subject, body, html_body = mailer.calls[0]
    assert "长假买入" in subject
    assert "止损" in body and "止损" in html_body
    # 门槛按整段假期算，文案要跟着走，不能还写「第 N 个自然日」
    assert f"≥{momentum.HOLIDAY_MIN_GAP_DAYS} 天算长假" in body
    assert f"≥{momentum.HOLIDAY_MIN_GAP_DAYS} 天的长假" in html_body


def test_missing_history_sends_a_notice_instead_of_crashing():
    """日线只有一两天时算不出 24 自然日动量：发提醒邮件，不能带着 traceback 死掉。"""
    short = pd.Series([100.0, 101.0], index=pd.to_datetime(["2026-02-18", "2026-02-19"]))
    result = daily_btc.run(
        today="2026-02-20", now=pd.Timestamp("2026-02-20 14:50"),
        frame=btc_frame(), daily_series=short, fetch=lambda codes, day, trace: {},
        quote=lambda: 125.0, log_path="/tmp/astock_btc_test_log.txt")

    # 算不出动量时走「提醒」分支，mode 统一报 error，方便 launchd 日志一眼看出不是 happy path
    assert result["mode"] == "error"
    assert result["reason"] == "fetch-error"
    assert "日线" in result["body"]


def test_main_prints_the_reading_when_the_holiday_does_not_trigger(monkeypatch, capsys):
    """长假未触发时没有邮件正文，CLI 也要能说清楚为什么没动手（不能 KeyError）。"""
    monkeypatch.setattr(daily_btc, "run", lambda **kw: {
        "sent": False, "mode": "holiday", "reason": "holiday-no-op", "date": "2026-02-20",
        "signal": {"momentum": 0.01, "entry": 0.095, "days": 7}})

    assert daily_btc.main(["--date", "2026-02-20"]) == 0
    out = capsys.readouterr().out
    assert "holiday-no-op" in out and "动量 +1.00%" in out and "第 7 天" in out


def test_holiday_mail_failure_is_reported_instead_of_sent(tmp_path):
    """长假买入这封信发不出去时，必须记 mail-error：不能把「没收到信」伪装成「已发」。"""
    def broken(*args, **kwargs):
        raise RuntimeError("邮件发送失败（重试 3 次）：timed out")

    result = daily_btc.run(
        today="2026-02-24", now=pd.Timestamp("2026-02-24 14:50"),
        frame=btc_frame(), daily_series=holiday_series(), fetch=lambda codes, day, trace: {},
        quote=lambda: 125.0, send=True, mailer=broken, log_path=tmp_path / "log.txt")

    log_text = (tmp_path / "log.txt").read_text(encoding="utf-8")
    assert result["mode"] == "holiday" and result["reason"] == "mail-error"
    assert result["sent"] is False
    assert "mail-error" in log_text and "sent " not in log_text


def test_main_exits_non_zero_when_the_mail_did_not_go_out(monkeypatch):
    """launchd/pm2 只认退出码：邮件没发出去，退出码必须是 1。"""
    monkeypatch.setattr(daily_btc, "run", lambda **kw: {
        "sent": False, "mode": "holiday", "reason": "mail-error", "date": "2026-02-24",
        "subject": "BTC 双动量 2026-02-24 长假买入（长假第 11 天）", "body": "正文"})

    assert daily_btc.main(["--date", "2026-02-24"]) == 1


def test_trading_run_leaves_an_intraday_snapshot_for_the_other_momentum(tmp_path):
    """BTC 版先跑也要把 A 股盘中价落盘：后跑的 A 股版就不用再请求一遍。"""
    compare = tmp_path / "intraday_compare.csv"
    now = pd.Timestamp("2026-02-13 14:50")

    daily_btc.run(today="2026-02-13", now=now, frame=btc_frame(), fetch=fetch_traced,
                  quote=lambda: 52000.0, log_path=tmp_path / "log.txt", compare_path=compare)

    frame = daily.load_compare(compare)
    day = frame[frame["trade_date"] == "2026-02-13"]
    assert set(day["code"]) == {momentum.BTC_POOL[1], momentum.BTC_BOND}, "BTC 不进对照表"
    assert set(day["snapshot_price"]) == {100.0}
    assert set(day["snapshot_at"]) == {"14:50:00"}
    assert set(day["snapshot_source"]) == {daily.PRIMARY_SOURCE}, "来源要照抄 trace"


def test_trading_day_sends_when_quotes_are_complete():
    """交易日正常路径：一封邮件、正文含结论与参数、HTML 同步生成。"""
    mailer = Mailer()
    result = daily_btc.run(
        today="2026-02-13", now=pd.Timestamp("2026-02-13 14:50"),
        frame=btc_frame(), fetch=fetch_ok, quote=lambda: 52000.0,
        send=True, mailer=mailer, log_path="/tmp/astock_btc_test_log.txt")

    assert result["sent"] is True and len(mailer.calls) == 1
    subject, body, html_body = mailer.calls[0]
    assert subject.startswith("BTC 双动量")
    assert "结论" in body and "参数" in body
    assert "<div" in html_body