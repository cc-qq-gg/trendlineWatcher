"""BTC 双动量的 14:50 检测：A 股交易日走盘中价，长假走 OKX 现价 + 24 自然日动量。

与 A 股版（astock.daily）的分工：

- 共用 `daily.fetch_today`（创业板指/国债指数的四源兜底）与 `daily.detect/render`（pool=BTC）；
- BTC 现价走 OKX 公共 ticker：BTC 7×24，而回测口径是 07:00 UTC（北京 15:00）的收盘，
  14:50 那一刻当天还没定稿，只能用现价估算，正文必须写明；
- 长假（A 股无报价且整段假期 ≥ HOLIDAY_MIN_GAP_DAYS 个自然日）不套「换仓/维持」模板，
  改发长假专版：24 自然日动量 > 开仓线就买入、持有到节后，只开仓不卖出；
- 「整段假期」看 `holidays.next_trading_day`：历史查行情表，未来查
  astock/closed_days.txt（随代码入库；每年 11 月补一次，丢了还有内置表兜底）；
  日历没维护到时退回「已休市天数」并记 calendar-miss —— 宁可漏判，也不把交易日当假期。

    python -m astock.daily_btc                 # 只打印，不发信
    python -m astock.daily_btc --send          # launchd/手动发信
    python -m astock.daily_btc --date 2026-02-20
"""

from __future__ import annotations

import argparse
import html
import time
from pathlib import Path

import pandas as pd

from . import daily, holidays, momentum, service

ROOT = Path(__file__).resolve().parent.parent
LOG_PATH = ROOT / "data" / "astock" / "daily_btc_log.txt"
INST_ID = "BTC-USDT"
OKX_TIMEOUT_MS = 20000                   # 公共配置只给 3s，走代理经常不够
OKX_RETRIES = 3                        # 14:50 一天就一次机会，抖一下不能直接放弃当天

REASON_TEXT = {"fetch-error": "OKX 或 A 股行情取不到"}


def okx_price(client=None, *, retries: int = OKX_RETRIES, sleeper=time.sleep) -> float:
    """OKX 最新成交价（公共接口，只读，不带任何交易权限）。"""
    from btc_strategy import okx_history

    last_error = None
    for attempt in range(retries):
        try:
            if client is None:
                from config_constants import OKEX_READONLY_CONFIG

                client = okx_history.create_exchange({**OKEX_READONLY_CONFIG, "timeout": OKX_TIMEOUT_MS})
            payload = client.publicGetMarketTicker({"instId": INST_ID})
            rows = payload.get("data") or []
            if not rows:
                raise ValueError("OKX ticker 没有返回数据")
            return float(rows[0]["last"])
        except Exception as exc:                       # noqa: BLE001 —— ccxt 网络异常类型不固定
            last_error = exc
            if attempt + 1 < retries:
                sleeper(1.0)
    raise last_error


def holiday_momentum(daily_series: pd.Series, price: float, today: pd.Timestamp,
                     window: int = momentum.HOLIDAY_NATURAL_WINDOW) -> float:
    """24 自然日动量：今天用现价，回看锚点用日线收盘（自然日，不是交易日）。"""
    px = pd.to_numeric(pd.Series(daily_series), errors="coerce").dropna()
    if px.empty:
        raise ValueError("BTC 日线为空")
    px.index = pd.to_datetime(px.index)
    px = px.sort_index()
    px = px[~px.index.duplicated(keep="last")]
    px.loc[today.normalize()] = float(price)          # 现价覆盖当天 07:00 的收盘
    px = px.sort_index()
    anchor = today.normalize() - pd.Timedelta(days=int(window))
    idx = int(px.index.searchsorted(anchor, side="right")) - 1
    if idx < 0:
        raise ValueError(f"BTC 日线不足 {window} 个自然日")
    return float(price) / float(px.iloc[idx]) - 1.0


def _prior_close(frame: pd.DataFrame, day: pd.Timestamp) -> pd.Timestamp | None:
    """检测日之前最后一个收盘日。

    `--date` 补跑时 frame 里已经有更晚的收盘，直接用 index[-1] 会把「休了几天」算成负数。
    """
    prior = frame.index[frame.index < day.normalize()]
    return prior[-1] if len(prior) else None


def classify(day: pd.Timestamp, frame: pd.DataFrame, live: dict | None,
             calendar: tuple | None = None) -> str:
    """weekend / trading / holiday / short-break：先看周末，再看 A 股有没有报价。"""
    if day.weekday() >= 5:
        return "weekend"
    if live:
        return "trading"
    if _prior_close(frame, day) is None:
        return "holiday"
    gap, _ = holiday_gap(day, frame, *(calendar or ((), None)))
    return "holiday" if gap >= momentum.HOLIDAY_MIN_GAP_DAYS else "short-break"


def holiday_gap(day: pd.Timestamp, frame: pd.DataFrame, closed=(), until=None) -> tuple[int, bool]:
    """整段假期长度（节后开市日 − 上次收盘，与回测同口径）+ 是否用到了日历。

    实盘只能在假期内的工作日跑，直接看「今天 − 上次收盘」会把 7 天长假算成 3 天；
    日历缺失时退回旧口径并返回 False，由调用方记 calendar-miss，避免静默漏判。
    """
    last = _prior_close(frame, day)
    if last is None:
        return 0, False
    nxt = holidays.next_trading_day(day, frame.index, closed, until)
    if nxt is None:
        return int((day.normalize() - last.normalize()).days), False
    return int((nxt - last).days), True


def _money(value: float) -> str:
    return f"{value:,.2f}"


def render_holiday(signal: dict, fetched_at: str) -> tuple[str, str, str]:
    """长假专版：结论 + 动量读数 + 现价 + 风险，纯文本与 HTML 共用同一批数字。"""
    action = signal["action"]
    subject = f"BTC 双动量 {signal['date']} {action}（长假第 {signal['days']} 天）"
    hit = action == "长假买入"
    head = (f"动量 {signal['momentum'] * 100:+.2f}%"
            f"（开仓线 {signal['entry'] * 100:.2f}% · {signal['window']} 自然日）")
    lines = [
        f"BTC 双动量 · {signal['date']} {fetched_at}（长假第 {signal['days']} 天，A 股休市）",
        "",
        f"结论  {action}",
        f"      {head}",
        f"现价  OKX {INST_ID} {_money(signal['price'])}",
    ]
    if hit:
        lines += [
            "      今天收盘前买入 BTC 现货，持有到节后首个交易日收盘",
            "风险  只开仓不卖出：节内下跌没有止损，也不会自动离场",
        ]
    else:
        lines += ["      动量没到开仓线，长假期间不动手（空仓按货币基金计息）"]
    lines += [
        "提示  如果假期前已按基础版持有 BTC，忽略本提示，不要重复买入",
        "",
        (f"参数  {signal['window']} 自然日 / 开仓 {signal['entry'] * 100:.2f}% / "
         f"单边 {signal['cost_bp']:g}bp"),
        (f"说明  回测按假期首日入场估算；实盘在假期首个工作日就按整段假期长度判定，"
         f"≥{signal['min_gap_days']} 天算长假。"),
    ]
    return subject, "\n".join(lines), _holiday_html(signal, fetched_at, hit, head)


def _holiday_html(signal: dict, fetched_at: str, hit: bool, head: str) -> str:
    esc = html.escape
    color = "#1a7f37" if hit else "#57606a"
    risk = ('<div style="margin-top:10px;color:#0969da;font-size:13px">'
            "风险：只开仓不卖出，节内下跌没有止损</div>" if hit else "")
    return (
        f'<div style="font:14px/1.65 {daily.HTML_FONT};color:#1f2328;max-width:480px">'
        f'<div style="font-size:17px;font-weight:600">BTC 双动量 · {esc(signal["date"])} '
        f'{esc(fetched_at)}</div>'
        f'<div style="color:{daily.GREY};font-size:12px;margin-top:2px">'
        f'长假第 {signal["days"]} 天 · A 股休市 · 现价来自 OKX</div>'
        f'<div style="margin-top:18px;font-size:20px;font-weight:600;color:{color}">'
        f'{esc(signal["action"])}</div>'
        f'<div style="color:{daily.INK2};font-size:13px;margin-top:2px">{esc(head)}</div>'
        f'<table width="100%" style="border-collapse:collapse;margin-top:14px;font-size:14px">'
        f'<tr><td style="padding:6px 0">现价</td><td align="right" style="font-weight:600">'
        f'{esc(_money(signal["price"]))}</td></tr>'
        f'<tr><td style="padding:6px 0;border-top:1px solid {daily.RULE}">开仓线</td>'
        f'<td align="right" style="border-top:1px solid {daily.RULE}">'
        f'{signal["entry"] * 100:.2f}%</td></tr></table>'
        f'{risk}'
        f'<div style="margin-top:14px;color:{daily.GREY};font-size:12px;line-height:1.7">'
        f'如果假期前已按基础版持有 BTC，忽略本提示，不要重复买入。<br>'
        f'回测按假期首日入场估算；实盘在假期首个工作日就按整段假期长度判定，只做 ≥'
        f'{signal["min_gap_days"]} 天的长假。</div></div>'
    )


def _notify(reason: str, detail: str, today: str, now: pd.Timestamp, *, send: bool,
            mailer, log_path) -> dict:
    subject, body = daily.render_failure(today, REASON_TEXT.get(reason, reason), detail,
                                         now.strftime("%H:%M"), pool=momentum.BTC)
    error = daily.send_mail(subject, body, mailer=mailer) if send else None
    if error:
        daily.log(f"mail-error {today} {error}", log_path, now)
    else:
        daily.log(f"{'notice' if send else 'dry-run-notice'} {subject}", log_path, now)
    return {"sent": bool(send) and not error, "mode": "error",
            "reason": "mail-error" if error else reason, "date": today,
            "subject": subject, "body": body}


def run(*, send: bool = False, today: str | None = None, now: pd.Timestamp | None = None,
        mailer=None, fetch=None, quote=None, frame: pd.DataFrame | None = None,
        daily_series: pd.Series | None = None, path: str | Path | None = None,
        calendar: tuple | None = None, compare_path: str | Path | None = None,
        log_path: str | Path = LOG_PATH) -> dict:
    """跑一次 BTC 检测；返回 {sent, mode, reason, subject, body, signal}，不抛业务异常。"""
    now = now or pd.Timestamp.now()
    today = today or now.strftime("%Y-%m-%d")
    day = pd.Timestamp(today)
    if day.weekday() >= 5:
        daily.log(f"skip weekend {today}", log_path, now)
        return {"sent": False, "mode": "weekend", "reason": "weekend", "date": today}

    frame = frame if frame is not None else service.btc_closes_frame(path)
    fetch = fetch or daily.fetch_today
    quote = quote or okx_price
    btc_code = momentum.BTC_POOL[0]
    ashare_codes = [code for code in momentum.BTC_POOL if code != btc_code] + [momentum.BTC_BOND]

    trace: dict[str, str] = {}
    try:
        ashare = fetch(ashare_codes, today, trace)
    except Exception as exc:                       # noqa: BLE001 —— A 股取不到就当休市继续判长假
        daily.log(f"ashare-fetch-error {today} {type(exc).__name__}", log_path, now)
        ashare = {}
    btc = None
    try:
        btc = float(quote())
    except Exception as exc:                       # noqa: BLE001
        daily.log(f"btc-quote-error {today} {type(exc).__name__}: {exc}", log_path, now)

    if calendar is None:
        calendar = holidays.load_calendar()
        if not holidays.CLOSED_PATH.exists():
            # 服务器上漏合了休市表：内置表顶上，但要在日志里留下痕迹
            daily.log(f"calendar-builtin {today}（休市表文件缺失，已用内置表）", log_path, now)
    mode = classify(day, frame, ashare, calendar)
    last_close = _prior_close(frame, day)
    gap_days, from_calendar = holiday_gap(day, frame, *calendar)
    days = 0 if last_close is None else int((day.normalize() - last_close.normalize()).days)
    if mode == "short-break":
        daily.log(f"skip short-break {today} days={gap_days}", log_path, now)
        return {"sent": False, "mode": mode, "reason": "short-break", "date": today}
    if last_close is not None and not from_calendar:
        # 日历没维护到这段：判定退回了「已休市天数」，要留痕，否则漏判会变成玄学
        daily.log(f"calendar-miss {today} gap={gap_days}（休市表未覆盖，已回退）", log_path, now)
    if btc is None:
        return _notify("fetch-error", "OKX 现价取不到", today, now,
                       send=send, mailer=mailer, log_path=log_path)

    cost_bp = momentum.COST_PER_SIDE * 10000
    if mode == "trading":
        missing = [code for code in ashare_codes if code not in ashare]
        if missing:
            detail = "、".join(daily._name(code) for code in missing)
            daily.log(f"incomplete {today} missing={','.join(missing)}", log_path, now)
            return _notify("fetch-error", f"缺 {detail}", today, now,
                           send=send, mailer=mailer, log_path=log_path)
        live = {btc_code: btc, **ashare}
        if today == now.strftime("%Y-%m-%d") and now.time() < daily.SNAPSHOT_DEADLINE:
            # 与 A 股版共用同一张对照表：先跑的那个把盘中价落盘，后跑的 fetch_today 直接复用
            try:
                daily.log_snapshot(ashare, trace, today, now, compare_path)
            except Exception as exc:               # noqa: BLE001
                daily.log(f"snapshot-error {type(exc).__name__}: {exc}", log_path, now)
        signal = daily.detect(daily.overlay(frame, today, live), pool=momentum.BTC)
        sources = {**trace, btc_code: "OKX"}
        subject, body = daily.render(signal, cost_bp, now.strftime("%H:%M"), sources,
                                     pool=momentum.BTC)
        html_body = daily.render_html(signal, cost_bp, now.strftime("%H:%M"), sources,
                                      pool=momentum.BTC)
        if send:
            error = daily.send_mail(subject, body, html_body, mailer=mailer)
            if error:
                daily.log(f"mail-error {today} {error}", log_path, now)
                return {"sent": False, "mode": mode, "reason": "mail-error", "date": today,
                        "subject": subject, "body": body, "html": html_body, "signal": signal}
            daily.log(f"sent {subject}", log_path, now)
        else:
            daily.log(f"dry-run {subject}", log_path, now)
        return {"sent": bool(send), "mode": mode, "reason": "sent" if send else "dry-run",
                "date": today, "subject": subject, "body": body, "html": html_body,
                "signal": signal}

    series = daily_series if daily_series is not None else service.btc_daily_series()
    try:
        value = holiday_momentum(series, btc, day)
    except ValueError as exc:                     # 日线不足时不发信号，只提醒
        daily.log(f"btc-daily-error {today} {exc}", log_path, now)
        return _notify("fetch-error", str(exc), today, now,
                       send=send, mailer=mailer, log_path=log_path)
    signal = {
        "date": today, "days": days, "momentum": value, "price": btc,
        "entry": momentum.BTC_ENTRY, "window": momentum.HOLIDAY_NATURAL_WINDOW,
        "min_gap_days": momentum.HOLIDAY_MIN_GAP_DAYS, "cost_bp": cost_bp,
        "action": "长假买入" if value > momentum.BTC_ENTRY else "长假不动",
    }
    if signal["action"] == "长假不动":
        # 假期间天天空手不值得每天一封：只落日志，等触发或节后第一封
        daily.log(f"holiday-no-op {today} day={days} momentum={value:+.4f}", log_path, now)
        return {"sent": False, "mode": mode, "reason": "holiday-no-op", "date": today,
                "signal": signal}

    subject, body, html_body = render_holiday(signal, now.strftime("%H:%M"))
    if send:
        error = daily.send_mail(subject, body, html_body, mailer=mailer)
        if error:
            daily.log(f"mail-error {today} {error}", log_path, now)
            return {"sent": False, "mode": mode, "reason": "mail-error", "date": today,
                    "subject": subject, "body": body, "html": html_body, "signal": signal}
        daily.log(f"sent {subject}", log_path, now)
    else:
        daily.log(f"dry-run {subject}", log_path, now)
    return {"sent": bool(send), "mode": mode, "reason": "sent" if send else "dry-run",
            "date": today, "subject": subject, "body": body, "html": html_body,
            "signal": signal}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BTC 双动量每日 14:50 检测 + 邮件")
    parser.add_argument("--send", action="store_true", help="真的发邮件（默认只打印）")
    parser.add_argument("--date", help="覆盖日期（YYYY-MM-DD），补跑用")
    parser.add_argument("--cron", nargs="?", const=daily.CRON_WINDOW, metavar="HH:MM-HH:MM",
                        help=f"cron 模式：只在窗口内执行（默认 {daily.CRON_WINDOW}）")
    args = parser.parse_args(argv)

    now = daily._now()
    if args.cron and not daily.in_cron_window(now, args.cron):
        print(f"{now:%H:%M} 不在 {args.cron} 窗口内，cron 模式跳过（本次不干活）")
        return 0
    if args.date and args.date != now.strftime("%Y-%m-%d"):
        print(f"注意：补跑 {args.date} 时 BTC 用的是当前 OKX 现价，动量读数仅供对照")
    result = run(send=args.send, today=args.date, now=now)
    if result["mode"] in {"weekend", "short-break"}:
        print(f"{result['date']} 非交易日（{result['mode']}），跳过")
        return 0
    if "body" not in result:
        # 长假未触发不发信，但手动跑的人要知道当时动量离开仓线多远
        signal = result.get("signal") or {}
        detail = (f"动量 {signal['momentum'] * 100:+.2f}%"
                  f"（开仓线 {signal['entry'] * 100:.2f}% · 第 {signal['days']} 天）"
                  if signal else result.get("reason", ""))
        print(f"{result['date']} 未触发（{result['reason']}）：{detail}")
        return 0
    print(result["subject"])
    print()
    print(result["body"])
    return 1 if result["reason"] in REASON_TEXT or result["reason"] == "mail-error" else 0


if __name__ == "__main__":
    raise SystemExit(main())