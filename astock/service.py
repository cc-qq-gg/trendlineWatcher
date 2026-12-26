"""按参数缓存指数关系与轮动回测结果；请求路径只读 CSV，绝不联网。

两个视图的耗时差得很远：关系图全量 56ms、轮动一次 20ms（含六档敏感性），
但都远高于缓存命中，所以按参数做 LRU。数据刷新是独立动作——`refresh()` 起
后台线程跑增量采集，接口立刻返回，前端轮询 meta 里的 refresh 状态，首屏不会
被 3 秒的采集卡住。
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from pathlib import Path

import pandas as pd

from . import btcdata, data, momentum, payload, relation

DEFAULT_YEARS = relation.PERCENTILE_YEARS
DEFAULT_START = momentum.ALL_START
BTC_DEFAULT_START = momentum.BTC_START

STATE_CACHE = 4                     # 参数组合只有几十种，留 4 份够来回切（8 份在这个机器上白占几十 MB）
_CLOSES: dict[str, tuple[tuple, pd.DataFrame]] = {}   # path → (文件指纹, 宽表)
_RELATION: OrderedDict[tuple, tuple[tuple, dict]] = OrderedDict()
_MOMENTUM: OrderedDict[tuple, tuple[tuple, dict]] = OrderedDict()
_BTC_FRAME: dict[tuple, tuple[tuple, pd.DataFrame]] = {}   # (指纹, BTC+A股宽表)
_BTC_DAILY: dict[str, tuple[tuple, pd.Series]] = {}         # 指纹 → BTC 自然日日线（长假补丁用）

_REFRESH = {"running": False, "started_at": None, "last": None, "error": None}
_LOCK = threading.Lock()


def _key(path) -> str:
    return str(Path(path) if path else data.DEFAULT_PATH)


def _stamp(path: str | Path) -> tuple[int, int]:
    """文件的 (mtime_ns, size)：写库换掉文件后缓存要自己作废，不能等人点刷新。"""
    try:
        info = Path(path).stat()
    except OSError:
        return (0, 0)
    return (info.st_mtime_ns, info.st_size)


def closes(path: str | Path | None = None) -> pd.DataFrame:
    """三列宽表（顺序池内两列 + 国债指数），解析一次反复用。"""
    root = _key(path)
    stamp = _stamp(root)
    hit = _CLOSES.get(root)
    if hit is not None and hit[0] == stamp:
        return hit[1]
    frame = data.load_closes(momentum.ALL_CODES, root)
    _CLOSES[root] = (stamp, frame)
    return frame


def _remember(cache: OrderedDict, key: tuple, value: dict) -> dict:
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > STATE_CACHE:
        cache.popitem(last=False)
    return value


# ---------------- 指数关系 ----------------

def relations(codes: list[str] | None = None, start: str | None = None,
              years: int = relation.PERCENTILE_YEARS, path: str | Path | None = None) -> dict:
    """多条序列同轴对比（原始点位 / 滚动分位 / ERP）。"""
    if not (2 <= int(years) <= 20):
        raise ValueError(f"years={years!r} 需在 [2, 20] 之间")
    root = _key(path)
    key = (root, tuple(codes or ()), start, int(years))
    stamp = _stamp(root)
    hit = _RELATION.get(key)
    if hit is not None and hit[0] == stamp:
        _RELATION.move_to_end(key)
        return hit[1]
    started = time.perf_counter()
    result = relation.build(codes, start, int(years), root)
    result["meta"]["elapsed_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
    _remember(_RELATION, key, (stamp, result))
    return result


# ---------------- 双动量轮动 ----------------

def _resolve(preset: str, window, entry, exit_threshold, cost_rate,
             pool: momentum.Pool | None = None,
             entry_window: int | None = None, exit_window: int | None = None) -> dict:
    """预设打底，显式参数覆盖；两边都不给就用该池的默认参数。

    开/平仓窗未指定时沿用预设自己的（单窗预设即排序窗）；三窗预设能原样落到回测。
    """
    base = momentum.preset(preset, pool)
    rank_w = base["window"] if window is None else int(window)
    # 单窗预设没有开/平仓窗字段：显式改排序窗时跟着改，保持「改窗口=同窗」的旧语义；
    # 三窗预设自带开/平仓窗，显式改排序窗不乱动它们，要改得单独传 entry_window/exit_window。
    params = {
        "window": rank_w,
        "entry_window": int(base.get("entry_window", rank_w)
                            if entry_window is None else entry_window),
        "exit_window": int(base.get("exit_window", rank_w)
                           if exit_window is None else exit_window),
        "entry": base["entry"] if entry is None else float(entry),
        "exit_threshold": base["exit_threshold"] if exit_threshold is None else float(exit_threshold),
        "cost_rate": momentum.COST_PER_SIDE if cost_rate is None else float(cost_rate),
    }
    momentum.check(**params)
    return params


def momentum_view(preset: str = "optimized", window: int | None = None, entry: float | None = None,
                  exit_threshold: float | None = None, cost_rate: float | None = None,
                  years: float | None = None, start: str | None = momentum.ALL_START,
                  detail: bool = True, path: str | Path | None = None,
                  entry_window: int | None = None, exit_window: int | None = None) -> dict:
    """L146064 双动量轮动回测（净值 / 指标 / 逐笔 / 敏感性）。"""
    params = _resolve(preset, window, entry, exit_threshold, cost_rate,
                      entry_window=entry_window, exit_window=exit_window)
    root = _key(path)
    key = (root, preset, params["window"], params["entry_window"], params["exit_window"],
           params["entry"], params["exit_threshold"], params["cost_rate"], years, start, bool(detail))
    stamp = _stamp(root)
    hit = _MOMENTUM.get(key)
    if hit is not None and hit[0] == stamp:
        _MOMENTUM.move_to_end(key)
        return hit[1]
    started = time.perf_counter()
    result = momentum.run(closes(root), years=years, start_date=start, detail=bool(detail), **params)
    # 周期按钮上要显示各区间收益：顺手算掉（5 个区间约 10ms），省掉前端再发 5 次请求
    frame = closes(root)
    result["spans"] = payload.round_numbers(momentum.spans(
        frame[momentum.ALL_CODES].to_numpy(dtype=float), frame.index, **params))
    result["meta"]["preset"] = preset
    result["meta"]["label"] = momentum.preset(preset)["label"]
    result["meta"]["elapsed_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
    _remember(_MOMENTUM, key, (stamp, result))
    return result


def presets() -> list[dict]:
    """两个预设的口径对比，前端下拉框直接用。"""
    return [{"key": name, **momentum.preset(name)} for name in momentum.PRESETS]


# ---------------- BTC 双动量 ----------------

def _btc_stamp(root: str) -> tuple:
    """BTC 视图的指纹：5 分钟源 + A 股库文件，任一变了结果就得重算。"""
    try:
        info = Path(btcdata.DEFAULT_SOURCE).stat()
        src = (info.st_mtime_ns, info.st_size)
    except OSError:
        src = (0, 0)
    return src + _stamp(root) + (btcdata.CUTOFF_MINUTES,)


def btc_closes_frame(path: str | Path | None = None) -> pd.DataFrame:
    """BTC 日线 + A 股交易日的宽表，按两个源文件的 (mtime, size) 失效。

    BTC 5 分钟线由 btc-strategy-worker 每 4 小时维护，新 K 线到盘就会让这份缓存重建；
    重建本身是 831k 行的首次解析（约 2s），但 btcdata 已经把聚合结果落成 50KB 小文件。
    """
    root = _key(path)
    source, cache = Path(btcdata.DEFAULT_SOURCE), Path(btcdata.DEFAULT_CACHE)
    src, index = source.stat(), Path(root).stat()
    stamp = (src.st_mtime_ns, src.st_size, index.st_mtime_ns, index.st_size)
    key = (root, str(source), str(cache))
    hit = _BTC_FRAME.get(key)
    if hit is not None and hit[0] == stamp:
        return hit[1]
    ashare = data.load_closes(
        [code for code in momentum.BTC_POOL if code != btcdata.BTC_CODE] + [momentum.BTC_BOND], root)
    frame = btcdata.btc_closes(ashare, source, cache)
    _BTC_FRAME[key] = (stamp, frame)
    return frame


def btc_daily_series() -> pd.Series:
    """BTC 自然日日线（含周末与 A 股假期）：长假补丁要按自然日逐日复利。

    与 btc_closes_frame 不同，这里不做 A 股日历 join，所以春节、国庆这些
    休市段的 BTC 涨跌不会丢；指纹只看 5 分钟源文件（缓存由它派生）。
    """
    source = Path(btcdata.DEFAULT_SOURCE)
    src = source.stat()
    stamp = (src.st_mtime_ns, src.st_size, btcdata.CUTOFF_MINUTES)
    hit = _BTC_DAILY.get("key")
    if hit is not None and hit[0] == stamp:
        return hit[1]
    daily = btcdata.load_btc_daily(source, Path(btcdata.DEFAULT_CACHE))
    _BTC_DAILY["key"] = (stamp, daily)
    return daily


def btc_view(preset: str = "baseline", window: int | None = None, entry: float | None = None,
             exit_threshold: float | None = None, cost_rate: float | None = None,
             years: float | None = None, start: str | None = None,
             detail: bool = True, path: str | Path | None = None,
             entry_window: int | None = None, exit_window: int | None = None) -> dict:
    """BTC 双动量回测（池 = BTC 现货 + 创业板指，空仓持国债指数）。

    两档共用同一套信号参数：baseline 是纯 A 股收盘口径，o1e24 在其上只补长假一段
    （净值走补丁，逐笔/年度统计仍是基线，meta.net_source 会如实标注）。
    """
    pc = momentum.BTC
    base = momentum.preset(preset, pc)
    variant = base.get("variant", "baseline")
    params = _resolve(preset, window, entry, exit_threshold, cost_rate, pc,
                      entry_window=entry_window, exit_window=exit_window)
    root = _key(path)
    key = ("btc", root, preset, variant, params["window"], params["entry_window"],
           params["exit_window"], params["entry"], params["exit_threshold"],
           params["cost_rate"], years, start, bool(detail))
    stamp = _btc_stamp(root)
    hit = _MOMENTUM.get(key)
    if hit is not None and hit[0] == stamp:
        _MOMENTUM.move_to_end(key)
        return hit[1]
    started = time.perf_counter()
    frame = btc_closes_frame(path)
    prices = frame[pc.all_codes].to_numpy(dtype=float)
    patch = None
    net = None
    if variant == "o1e24":
        patch = momentum.holiday_overlay(prices, frame.index, btc_daily_series(), pool=pc, **params)
        net = patch["net"]
    result = momentum.run(frame, years=years, start_date=start, detail=bool(detail), pool=pc,
                          net_override=net, **params,
                          # 补丁里真正动过手的长假段混进逐笔明细（只列窗口内的）
                          holiday_rows=patch["episodes"] if patch else None)
    result["spans"] = payload.round_numbers(momentum.spans(
        prices, frame.index, pool=pc, net_override=net, **params))
    result["meta"]["preset"] = preset
    result["meta"]["label"] = base["label"]
    result["meta"]["variant"] = variant
    result["meta"]["note"] = base.get("note", "")
    if patch is not None:
        # 两档全样本总收益都摊在这里，页头直接显示补丁带来的超额，不用再发一次请求
        base_spans = momentum.spans(prices, frame.index, pool=pc)
        result["holiday"] = payload.round_numbers({
            "count": patch["count"], "locked": patch["locked"], "triggered": patch["triggered"],
            "min_gap_days": patch["min_gap_days"], "natural_window": patch["natural_window"],
            "usdt_yield": patch["usdt_yield"],
            "base_total": base_spans[-1]["total"], "total": result["spans"][-1]["total"],
            "delta": result["spans"][-1]["total"] - base_spans[-1]["total"],
            "episodes": patch["episodes"],
        })
    result["meta"]["elapsed_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
    _remember(_MOMENTUM, key, (stamp, result))
    return result


def btc_presets() -> list[dict]:
    """BTC 的两档：基础版与长假补丁版（参数相同，只差补丁开关）。"""
    return [{"key": name, **momentum.preset(name, momentum.BTC)} for name in momentum.BTC_PRESETS]


# ---------------- 概览与刷新 ----------------

def btc_coverage() -> dict:
    """BTC 日线覆盖（未 join）：分钟线还没同步时给 missing=True，页面照常渲染。"""
    try:
        # 显式传路径：默认参数在 def 时就绑定了，指向模块属性才能被测试/部署改写
        daily = btcdata.load_btc_daily(btcdata.DEFAULT_SOURCE, btcdata.DEFAULT_CACHE)
    except (OSError, ValueError):
        return {"rows": 0, "start": None, "end": None, "missing": True}
    return {
        "rows": len(daily),
        "start": daily.index[0].strftime("%Y-%m-%d"),
        "end": daily.index[-1].strftime("%Y-%m-%d"),
        "cutoff_utc": f"{btcdata.CUTOFF_MINUTES // 60:02d}:{btcdata.CUTOFF_MINUTES % 60:02d}",
        "missing": False,
    }


def meta(path: str | Path | None = None) -> dict:
    """页面头部：数据覆盖、序列清单、默认参数、刷新状态。"""
    root = _key(path)
    covered = data.coverage(root, required=tuple(momentum.ALL_CODES))
    ends = [row["end"] for row in covered if row["end"]]
    latest = max(ends) if ends else None
    age_days = None
    if latest:
        age_days = round((pd.Timestamp.today().normalize() - pd.Timestamp(latest)).days, 1)
    return payload.round_numbers({
        "coverage": covered,
        "latest": latest,
        "age_days": age_days,
        "stale": bool(age_days is not None and age_days > 4),   # 跨周末 + 一天余量
        "catalog": payload.catalog(),
        "mom_pool": list(momentum.POOL),
        "mom_bond": momentum.BOND,
        "mom_start": momentum.ALL_START,
        "mom_cost_bp": round(momentum.COST_PER_SIDE * 10000, 2),
        "mom_default": {"window": momentum.WINDOW, "entry": momentum.ENTRY,
                        "exit_threshold": momentum.EXIT},
        "presets": presets(),
        "btc_pool": list(momentum.BTC_POOL),
        "btc_bond": momentum.BTC_BOND,
        "btc_start": momentum.BTC_START,
        "btc_spans": list(momentum.BTC_SPAN_YEARS),
        "btc_default": {"window": momentum.BTC_WINDOW, "entry": momentum.BTC_ENTRY,
                        "exit_threshold": momentum.BTC_EXIT},
        "btc_presets": btc_presets(),
        "btc_coverage": btc_coverage(),
        "relation_years": relation.PERCENTILE_YEARS,
        # 关系图默认勾选的三条，前端照这个清单点亮 chip，不要在 JS 里再抄一份
        "relation_default_codes": list(relation.DEFAULT_CODES),
        "refresh": {key: _REFRESH[key] for key in ("running", "started_at", "error")},
        "refresh_last": _REFRESH["last"],
    })


def refresh(path: str | Path | None = None) -> dict:
    """起后台线程做增量采集；已经在跑就直接返回，不排队。"""
    if not _LOCK.acquire(blocking=False):
        return {"started": False, "reason": "已有刷新任务在跑"}
    try:
        if _REFRESH["running"]:
            return {"started": False, "reason": "已有刷新任务在跑"}
        _REFRESH.update(running=True, started_at=pd.Timestamp.now().isoformat(), error=None)
        root = _key(path)
    finally:
        _LOCK.release()

    def worker() -> None:
        try:
            # 时间闸：15:05 之前当日 K 线没定稿，后台刷新只补到前一交易日，写不进盘中快照
            result = data.sync(root, cutoff=data.settled_cutoff())
            _CLOSES.pop(root, None)                 # 数据换了，缓存全部作废
            _RELATION.clear()
            _MOMENTUM.clear()
            _REFRESH["last"] = result
        except Exception as exc:                     # noqa: BLE001 —— 刷新失败不该打挂服务
            _REFRESH["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            _REFRESH["running"] = False

    threading.Thread(target=worker, name="astock-sync", daemon=True).start()
    return {"started": True}


_ENSURE = {"at": 0.0, "interval": 10.0}      # 每次 GET 都 stat 一下文件太碎，10 秒一次够了


def ensure_data(path: str | Path | None = None) -> bool:
    """库缺序列就后台起一次采集；返回「现在有没有数据」。

    服务器首次部署时 data/astock/index_daily.csv 还不存在（该目录不入库），
    页面不能干等人工去跑 CLI：第一次访问自动补全，前端轮询 meta 直到出数。
    已在采集时不重复排队（refresh 自己幂等）。
    """
    if path is None:
        now = time.monotonic()
        if now - _ENSURE["at"] < _ENSURE["interval"]:
            return bool(_CLOSES)
        _ENSURE["at"] = now
    root = _key(path)
    if not closes(root).empty:
        return True
    refresh(root)
    return False


def summary(path: str | Path | None = None) -> str:
    """CLI 用的一屏摘要：数据覆盖 + 两个预设锚点 + 关系图末值。"""
    info = meta(path)
    lines = [f"数据 {info['latest']}（{info['age_days']} 天前，{'偏旧' if info['stale'] else '新鲜'}）"]
    lines += [f"  {row['code']:>10} {row['name']:<12} {row['rows']:>6} 行 {row['start']} → {row['end']}"
              for row in info["coverage"] if not row["derived"]]
    for item in presets():
        result = momentum_view(item["key"], path=path)
        top = result["metrics"][0]
        lines.append(f"{item['label']:<6} 窗口{item['window']} 开仓{item['entry'] * 100:.2f}% "
                     f"CAGR {top['cagr'] * 100:6.2f}% Sharpe {top['sharpe']:5.2f} "
                     f"回撤 {top['maxdd'] * 100:7.2f}% 换仓 {top['switches']:>4} "
                     f"（{result['meta']['elapsed_ms']} ms）")
    for row in relation.latest_reads(path=path):
        pct = f"{row['percentile']:6.2f}%" if row["percentile"] is not None else "     -"
        lines.append(f"  {row['name']:<14} {row['value']:>10.4f}{row['unit']} 近10年分位 {pct}")
    return "\n".join(lines)


if __name__ == "__main__":
    print(summary())
