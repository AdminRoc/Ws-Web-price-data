#!/usr/bin/env python3
"""Ws-Web-price-data · 日均价聚合(Phase 2) —— 前一日快照 → 日均价 → 系列 → 表格 bundle。

语义(用户需求):
  - 日界 = UTC+8(Asia/Shanghai,恒 +8h 无夏令时);时间戳存 UTC ISO,日期键按 UTC+8;
  - 每次都在“后一日 0 点之后”把时间戳位于前一日范围内的所有均价数据聚合成前一日日均价
    (例如 2026-08-18 的日均价,由 2026-08-18 当天全部快照批次聚合);
  - “临时当日均价”:今日 0 点至现在的全部快照均值(用户查询时由站点/本产物提供);
  - 日均价滚动保留 1000 天;快照保留 7 天。

模式:
  - 默认(完整):聚合昨日日均价(幂等)→ 追加昨日到 series(幂等)→ 重建 table/latest.json
    (含今日临时均价与预测)→ 刷新 meta/latest.json → 清理过期文件;
  - --refresh-bundle:仅重建 table/latest.json + meta/latest.json(供每 2h 快照后同步当日临时均价)。

产物:
  - data/daily/{昨日}.json       { date, tz, generated, items: {slug: {avg,samples,valid,min,max,std}} }
  - data/series/{slug}.json      { slug, name, name_zh, category, days: [{d,avg,std,valid}...] } 保留1000天
  - data/table/latest.json       { generated, day, last_daily, items: {slug: {name,name_zh,category,
                                  today, last_avg, last_avg_day, today_chg, ma3..ma90, std3..std90, chg3..chg90, short_pred, long_pred}} }
  - data/meta/latest.json        站点状态元数据(今日/最近日均价/天数/物品数/快照信息)
"""
import argparse
import hashlib
import json
import math
import os
import statistics
import sys
from datetime import date, datetime, timezone, timedelta

from history_files import json_bytes, read_json, replace_documents, valid_slug

DATA_DIR = os.environ.get("DATA_DIR", "data")
DATA_REVISION = os.environ.get("DATA_REVISION", "")
SCHEMA_VERSION = 2
MODEL_VERSION = "price-model-v1"
SNAPSHOTS_DIR = os.path.join(DATA_DIR, "snapshots")
DAILY_DIR = os.path.join(DATA_DIR, "daily")
SERIES_DIR = os.path.join(DATA_DIR, "series")
TABLE_OUT = os.path.join(DATA_DIR, "table", "latest.json")
META_OUT = os.path.join(DATA_DIR, "meta", "latest.json")
ITEMS_IN = os.path.join(DATA_DIR, "meta", "items.json")

TZ_CN = timezone(timedelta(hours=8))  # Asia/Shanghai = UTC+8,无夏令时

SNAPSHOT_RETENTION_DAYS = 7
DAILY_RETENTION_DAYS = 1000
SERIES_RETENTION_DAYS = 1000
TABLE_MAX_DAYS = 180   # 表格 MA90 + chg90(双窗口)所需上限

# 预测模型参数(与站点 js/model-config.js 保持一致)
SHORT_WINDOWS = (3, 14)
LONG_WINDOWS = (30, 90)
EXTREME_VOL_RATIO = 1.5
BAND_SIGMA = 2.0


def _utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _cn_date(dt=None):
    return (dt or datetime.now(TZ_CN)).strftime("%Y-%m-%d")


def _r2(x):
    return round(x, 2) if x is not None else None


def _r4(x):
    return round(x, 4) if x is not None else None


def _stdev(vals):
    if len(vals) < 2:
        return None
    return statistics.stdev(vals)


def _mean(vals):
    return sum(vals) / len(vals) if vals else None


def load_json(path, default=None):
    _, value = read_json(path)
    return default if value is None else value


def save_json(path, obj):
    """所有当前产物均使用明文 JSON，保留稳定路径与既有 schema。"""
    before, _ = read_json(path)
    replace_documents({path: (before, json_bytes(obj))})


# ── 1. 日均价聚合(前一日)───────────────────────────────────────────────
def closed_day_items(document, day):
    if document.get("date") != day or not isinstance(document.get("items"), dict):
        raise ValueError(f"Invalid historical daily items or date: {day}")
    for slug, row in document["items"].items():
        samples = row.get("samples") if isinstance(row, dict) else None
        if not valid_slug(slug) or type(samples) is not int or samples < 1:
            raise ValueError(f"Invalid daily sample count: {day} {slug}")
        for key in ("avg", "avg_zero", "avg_max"):
            if key != "avg" and key not in row:
                continue
            metric = row if key == "avg" else row[key]
            if not isinstance(metric, dict):
                raise ValueError(f"Invalid daily metric: {day} {slug} {key}")
            avg, valid, std = (metric.get(field) for field in ("avg", "valid", "std"))
            # Legacy rank aggregates contain avg and valid without a deviation.
            if (type(avg) not in (int, float) or not math.isfinite(avg) or avg <= 0
                    or type(valid) is not int or not 0 < valid <= samples
                    or (std is not None and (valid == 1 or type(std) not in (int, float)
                                             or not math.isfinite(std) or std < 0))
                    or (valid > 1 and std is None and (key == "avg" or "std" in metric))):
                raise ValueError(f"Invalid daily values: {day} {slug} {key}")
    return document["items"]


def aggregate_daily(date, force=False, *, series_metadata=None):
    """聚合指定 UTC+8 日期的全部快照批次 → data/daily/{date}.json。幂等。"""
    out_path = os.path.join(DAILY_DIR, f"{date}.json")
    previous_bytes, previous = read_json(out_path)
    if previous is not None:
        prior_items = closed_day_items(previous, date)
        if force:
            raise ValueError(f"Cannot force a new settlement for closed day {date}; review history first")
        if series_metadata is not None:
            replace_documents(plan_series(date, prior_items, series_metadata))
        print(f"  [跳过] {date} 日均价已存在")
        return out_path, True

    snap_path = os.path.join(SNAPSHOTS_DIR, f"{date}.json")
    snap = load_json(snap_path)
    if snap is not None and (snap.get("date") != date or not isinstance(snap.get("batches"), list)):
        raise ValueError(f"Invalid historical snapshot envelope: {snap_path}")
    batches = snap["batches"] if snap is not None else []
    if not batches:
        print(f"  [跳过] {date} 无快照文件或批次为空")
        return None, False

    items = {}
    for batch in batches:
        if not isinstance(batch, dict) or not isinstance(batch.get("items"), dict):
            raise ValueError(f"Invalid historical snapshot batch: {snap_path}")
        for slug, rec in batch["items"].items():
            if not isinstance(rec, dict):
                raise ValueError(f"Invalid historical snapshot item: {slug}")
            items.setdefault(slug, []).append(rec)

    daily_items = {}
    for slug, recs in items.items():
        valid = [r["avg"] for r in recs if r.get("avg") is not None]
        samples = len(recs)
        v = len(valid)
        if v == 0:
            continue
        entry = {
            "avg": round(_mean(valid), 2),
            "samples": samples,
            "valid": v,
            "min": min(valid),
            "max": max(valid),
            "std": _r2(_stdev(valid)),
        }
        # 等级拆分汇总(快照携带 avg_zero/avg_max 时):统计不丢等级信息
        for key in ("avg_zero", "avg_max"):
            rv = [r[key]["avg"] for r in recs
                  if r.get(key) and r[key].get("avg") is not None]
            if rv:
                entry[key] = {"avg": round(_mean(rv), 2), "valid": len(rv), "std": _r2(_stdev(rv))}
        # 求购均价汇总(价差/市场深度统计用)
        buy_avgs = [r["buy_avg"]["avg"] for r in recs
                    if r.get("buy_avg") and r["buy_avg"].get("avg") is not None]
        if buy_avgs:
            entry["buy_avg"] = round(_mean(buy_avgs), 2)
        daily_items[slug] = entry

    total_batches = len(batches)
    captured_total = sum(int(batch.get("captured_items") or 0) for batch in batches)
    planned_total = sum(int(batch.get("planned_items") or 0) for batch in batches)

    doc = {
        "schema_version": SCHEMA_VERSION,
        "data_revision": DATA_REVISION,
        "model_version": MODEL_VERSION,
        "date": date,
        "tz": "Asia/Shanghai (UTC+8)",
        "generated": _utc_now_iso(),
        "quality": {
            "batches": total_batches,
            "planned_items": planned_total,
            "captured_items": captured_total,
            "coverage": _r4(captured_total / planned_total) if planned_total else None,
        },
        "items": daily_items,
    }
    closed_day_items(doc, date)
    updates = {out_path: (previous_bytes, json_bytes(doc))}
    if series_metadata is not None:
        updates.update(plan_series(date, daily_items, series_metadata))
    replace_documents(updates)
    print(f"  [聚合] {date} → {out_path} ({len(daily_items)} 物品)")
    return out_path, False


# ── 2. 系列追加(前一日)─────────────────────────────────────────────────
def plan_series(date, items, items_meta):
    updates = {}
    for slug, entry in items.items():
        if not valid_slug(slug):
            raise ValueError(f"Invalid historical series slug: {slug!r}")
        series_path = os.path.join(SERIES_DIR, f"{slug}.json")
        before, series = read_json(series_path)
        meta = (items_meta or {}).get(slug) or {}
        if series is None:
            series = {
                "slug": slug,
                "name": meta.get("name") or slug,
                "name_zh": meta.get("name_zh") or meta.get("name") or slug,
                "category": meta.get("category") or "other",
                "days": [],
            }
        days = series.get("days")
        if series.get("slug") != slug or not isinstance(days, list):
            raise ValueError(f"Invalid historical series: {series_path}")
        # A stable slug can acquire a new title without a history rekey.
        # Update labels on append and on idempotent replay, never old prices.
        renamed = False
        if "search_aliases" in meta and not meta.get("wm_deleted"):
            for field in ("name", "name_zh"):
                label = meta.get(field)
                if isinstance(label, str) and label.strip() and label != slug and label != series.get(field):
                    series[field] = label
                    renamed = True
        dates = [day.get("d") if isinstance(day, dict) else None for day in days]
        if any(not isinstance(day, str) for day in dates) or sorted(set(dates)) != dates:
            raise ValueError(f"Invalid or repeated dates in historical series: {series_path}")
        day_entry = {
            "d": date,
            "avg": entry["avg"],
            "std": entry.get("std"),
            "valid": entry.get("valid", 0),
        }
        # 等级拆分随系列保存(可分级物品折线图按 0级/满级 分别绘制)
        for rank in ("zero", "max"):
            ranked = entry.get(f"avg_{rank}")
            if ranked:
                day_entry[f"avg_{rank}"] = ranked["avg"]
                for metric in ("valid", "std"):
                    if metric in ranked:
                        day_entry[f"{metric}_{rank}"] = ranked[metric]
        if date in dates:
            existing = days[dates.index(date)]
            # Before ranked statistics were recorded, points had prices only.
            # Never backfill them on retry. Compare every metric that was stored.
            for suffix in ("", "_zero", "_max"):
                for metric in ("avg", "valid", "std"):
                    field = metric + suffix
                    if suffix and metric != "avg" and field not in existing:
                        continue
                    if (existing.get(field) != day_entry.get(field)
                            or isinstance(existing.get(field), bool)
                            or (field in existing and field not in day_entry)):
                        raise ValueError(f"Conflicting closed day {date} for {slug}: {field}")
            if renamed:
                updates[series_path] = (before, json_bytes(series))
            continue
        if dates and date < dates[-1]:
            raise ValueError(f"Late daily aggregate would alter established history: {series_path}")
        days.append(day_entry)
        # 滚动保留 1000 天
        if len(days) > SERIES_RETENTION_DAYS:
            days = days[-SERIES_RETENTION_DAYS:]
        series["days"] = days
        updates[series_path] = (before, json_bytes(series))
    return updates


def append_series(date, items_meta):
    """把某日日均价追加进 data/series/{slug}.json。"""
    daily = load_json(os.path.join(DAILY_DIR, f"{date}.json"))
    if daily is None:
        return 0
    updates = plan_series(date, closed_day_items(daily, date), items_meta)
    replace_documents(updates)
    if updates:
        print(f"  [系列] {date} 追加 {len(updates)} 个物品系列")
    return len(updates)


# ── 3. 预测模型(与 DESIGN §8 / 站点 js/model-config.js 一致)────────────
def _fmt(v):
    return f"{v:.2f}" if v is not None else "—"


def predict_short(P, ma3, ma14, std3, std14, ma30, std30, days):
    """短期预测优先级链:S0 极端震荡 → S1 短期均值回归 → S2 高位回调 → S3 均线交叉。"""
    need = 30
    if any(x is None for x in (ma3, ma14, std14, ma30, std30)):
        return {"label": "数据不足", "cls": "na",
                "detail": f"数据不足:当前累计 {days} 天,短期模型需 {need} 天"}
    # S0: 极端震荡检测(σ3 > 1.5 × σ30)
    if std3 is not None:
        if std30 == 0:
            if std3 > 0:
                return {"label": "震荡剧烈", "cls": "swing",
                        "detail": f"近3日波幅 {_fmt(std3)} 而30日波幅为 0,市场骤然异动,均线信号失效"}
        elif std3 > EXTREME_VOL_RATIO * std30:
            return {"label": "震荡剧烈", "cls": "swing",
                    "detail": f"近3日波幅 {_fmt(std3)} 是30日波幅 {_fmt(std30)} 的 "
                              f"{std3 / std30:.2f} 倍,市场分歧极大,均线信号失效"}
    # S1: 短期均值回归(14 日波动带)
    upper14 = ma14 + BAND_SIGMA * std14
    lower14 = ma14 - BAND_SIGMA * std14
    if P > upper14:
        return {"label": "强烈看跌", "cls": "down",
                "detail": f"最新价 {_fmt(P)} 突破14日波动上轨(MA14 {_fmt(ma14)} + 2σ {_fmt(2 * std14)} "
                          f"= {_fmt(upper14)}),严重超买,回归压力大"}
    if P < lower14:
        return {"label": "强烈看涨", "cls": "up",
                "detail": f"最新价 {_fmt(P)} 跌破14日波动下轨(MA14 {_fmt(ma14)} − 2σ {_fmt(2 * std14)} "
                          f"= {_fmt(lower14)}),严重超卖,均值回归预期强"}
    # S2: 高位回调风险(30 日波动上轨)
    upper30 = ma30 + BAND_SIGMA * std30
    if P > upper30:
        return {"label": "短期看跌回调", "cls": "down",
                "detail": f"最新价 {_fmt(P)} 突破30日波动上轨(MA30 {_fmt(ma30)} + 2σ30 {_fmt(2 * std30)} "
                          f"= {_fmt(upper30)}),超买回调动能大"}
    # S3: 短期均线交叉
    if ma3 > ma14:
        return {"label": "温和看涨", "cls": "up",
                "detail": f"MA3 {_fmt(ma3)} > MA14 {_fmt(ma14)},短期均线多头,价格位于波动带内"}
    return {"label": "温和看跌", "cls": "down",
            "detail": f"MA3 {_fmt(ma3)} < MA14 {_fmt(ma14)},短期均线空头,价格位于波动带内"}


def predict_long(P, ma30, std30, ma90, std90, days):
    """长期预测优先级链:L1 长期均值回归 → L2 长期均线交叉。"""
    need = 90
    if any(x is None for x in (ma30, std30, ma90, std90)):
        return {"label": "数据不足", "cls": "na",
                "detail": f"数据不足:当前累计 {days} 天,长期模型需 {need} 天"}
    upper90 = ma90 + BAND_SIGMA * std90
    lower90 = ma90 - BAND_SIGMA * std90
    if P > upper90:
        return {"label": "看跌·泡沫", "cls": "down",
                "detail": f"最新价 {_fmt(P)} 突破90日波动上轨(MA90 {_fmt(ma90)} + 2σ90 {_fmt(2 * std90)} "
                          f"= {_fmt(upper90)}),存在较大价格泡沫"}
    if P < lower90:
        return {"label": "看涨·低估", "cls": "up",
                "detail": f"最新价 {_fmt(P)} 跌破90日波动下轨(MA90 {_fmt(ma90)} − 2σ90 {_fmt(2 * std90)} "
                          f"= {_fmt(lower90)}),价值被严重低估"}
    if ma30 > ma90:
        return {"label": "看涨", "cls": "up",
                "detail": f"MA30 {_fmt(ma30)} > MA90 {_fmt(ma90)},资金长期持续流入"}
    return {"label": "看跌", "cls": "down",
            "detail": f"MA30 {_fmt(ma30)} < MA90 {_fmt(ma90)},资金长期持续流出"}


# ── 4. 表格 bundle ─────────────────────────────────────────────────────
def _ma_set(history, today_entry, yesterday):
    """由日均价序列 + 今日临时均价计算一组 MA/σ/环比字段(主口径与等级口径共用)。"""
    vals = [value for _, value in history]
    last_day, last_avg = history[-1] if history else (None, None)
    # Preserve the last available quote for filters and forecasts. A gap in
    # this particular rank's history makes the calendar-day comparison absent.
    today_chg = None
    if (last_day == yesterday and last_avg is not None and last_avg > 0
            and today_entry and today_entry["avg"] > 0):
        today_chg = (today_entry["avg"] - last_avg) / last_avg
    values = vals + ([today_entry["avg"]] if today_entry else [])
    if not values:
        return None
    P = values[-1]

    def _win(n):
        if len(values) < n:
            return None, None
        return _mean(values[-n:]), _stdev(values[-n:])

    def _chg(n):
        if len(values) < 2 * n:
            return None
        cur = _mean(values[-n:])
        prev = _mean(values[-2 * n:-n])
        if not cur or not prev:
            return None
        return (cur - prev) / prev

    ma3, std3 = _win(3)
    ma7, std7 = _win(7)
    ma14, std14 = _win(14)
    ma30, std30 = _win(30)
    ma60, std60 = _win(60)
    ma90, std90 = _win(90)
    return {
        "today": today_entry,
        "last_avg": _r2(last_avg),
        "last_avg_day": last_day,
        "today_chg": _r4(today_chg),
        "ma3": _r2(ma3), "std3": _r2(std3), "chg3": _r4(_chg(3)),
        "ma7": _r2(ma7), "std7": _r2(std7), "chg7": _r4(_chg(7)),
        "ma14": _r2(ma14), "std14": _r2(std14), "chg14": _r4(_chg(14)),
        "ma30": _r2(ma30), "std30": _r2(std30), "chg30": _r4(_chg(30)),
        "ma60": _r2(ma60), "std60": _r2(std60), "chg60": _r4(_chg(60)),
        "ma90": _r2(ma90), "std90": _r2(std90), "chg90": _r4(_chg(90)),
        "short_pred": None, "long_pred": None,   # 由调用方补预测
    }


def build_table_bundle(items_meta, today):
    """重建 data/table/latest.json:全物品多窗口均价/波幅/环比 + 短长期预测。
    可分级物品(maxRank>0)额外输出 rank_mas:{'0':{...},'max':{...}} 等级专属统计,
    供前端把搜索结果拆分为 0级/满级 两个对象。"""
    # 物品 → 日均价序列(最近 TABLE_MAX_DAYS 天,按日期升序)
    yesterday = (date.fromisoformat(today) - timedelta(days=1)).isoformat()
    daily_files = []
    if os.path.isdir(DAILY_DIR):
        daily_files = sorted(f for f in os.listdir(DAILY_DIR) if f.endswith(".json"))
    daily_files = daily_files[-TABLE_MAX_DAYS:]

    series_by_slug = {}
    series_zero_by_slug = {}
    series_max_by_slug = {}
    for fname in daily_files:
        day = fname[:-5]
        doc = load_json(os.path.join(DAILY_DIR, fname))
        if not isinstance(doc, dict) or day >= today or doc.get("date") != day:
            raise ValueError(f"Unexpected daily date for {today}: {day}")
        # An unverified or empty sample cannot be a denominator.
        rows = closed_day_items(doc, day) if day == yesterday else doc.get("items") or {}
        for slug, e in rows.items():
            if e.get("avg") is not None:
                series_by_slug.setdefault(slug, []).append((day, e["avg"]))
            if e.get("avg_zero") and e["avg_zero"].get("avg") is not None:
                series_zero_by_slug.setdefault(slug, []).append((day, e["avg_zero"]["avg"]))
            if e.get("avg_max") and e["avg_max"].get("avg") is not None:
                series_max_by_slug.setdefault(slug, []).append((day, e["avg_max"]["avg"]))

    # 今日快照 → 临时当日均价(含等级)
    snap_today = load_json(os.path.join(SNAPSHOTS_DIR, f"{today}.json"))
    today_series = {}
    today_zero = {}
    today_max = {}
    if snap_today:
        if snap_today.get("date") != today:
            raise ValueError(f"Unexpected snapshot date for {today}")
        for batch in (snap_today.get("batches") or []):
            for slug, rec in (batch.get("items") or {}).items():
                if rec.get("avg") is not None:
                    today_series.setdefault(slug, []).append(rec["avg"])
                if rec.get("avg_zero") and rec["avg_zero"].get("avg") is not None:
                    today_zero.setdefault(slug, []).append(rec["avg_zero"]["avg"])
                if rec.get("avg_max") and rec["avg_max"].get("avg") is not None:
                    today_max.setdefault(slug, []).append(rec["avg_max"]["avg"])

    last_daily = daily_files[-1][:-5] if daily_files else None
    items = {}
    all_slugs = (set(series_by_slug) | set(today_series)) & set(items_meta or {})
    for slug in all_slugs:
        meta = (items_meta or {}).get(slug) or {}
        history = series_by_slug.get(slug, [])
        today_avgs = today_series.get(slug)
        today_entry = None
        if today_avgs:
            today_entry = {
                "avg": round(_mean(today_avgs), 2),
                "std": _r2(_stdev(today_avgs)),
                "valid": len(today_avgs),
            }
        ma = _ma_set(history, today_entry, yesterday)
        if ma is None:
            continue
        n_days = len(history) + (1 if today_entry else 0)
        P = (today_entry or {}).get("avg") if today_entry else ma["last_avg"]
        ma["short_pred"] = predict_short(P, ma["ma3"], ma["ma14"], ma["std3"], ma["std14"],
                                         ma["ma30"], ma["std30"], n_days)
        ma["long_pred"] = predict_long(P, ma["ma30"], ma["std30"], ma["ma90"], ma["std90"], n_days)

        entry = {
            "name": meta.get("name") or slug,
            "name_zh": meta.get("name_zh") or meta.get("name") or slug,
            "category": meta.get("category") or "other",
            "max_rank": meta.get("maxRank") or 0,
            "wm_deleted": meta.get("wm_deleted") is True,
        }
        entry.update(ma)

        # 等级拆分统计(可分级物品:0级/满级 各自一套 MA/σ/环比/预测)
        rank_mas = {}
        for rkey, rseries, rtoday in (("0", series_zero_by_slug, today_zero),
                                      ("max", series_max_by_slug, today_max)):
            rank_history = rseries.get(slug, [])
            rt_avgs = rtoday.get(slug)
            if not rank_history and not rt_avgs:
                continue
            rt_entry = None
            if rt_avgs:
                rt_entry = {
                    "avg": round(_mean(rt_avgs), 2),
                    "std": _r2(_stdev(rt_avgs)),
                    "valid": len(rt_avgs),
                }
            rma = _ma_set(rank_history, rt_entry, yesterday)
            if rma is None:
                continue
            r_days = len(rank_history) + (1 if rt_entry else 0)
            rP = rt_entry["avg"] if rt_entry else rma["last_avg"]
            rma["short_pred"] = predict_short(rP, rma["ma3"], rma["ma14"], rma["std3"], rma["std14"],
                                              rma["ma30"], rma["std30"], r_days)
            rma["long_pred"] = predict_long(rP, rma["ma30"], rma["std30"], rma["ma90"], rma["std90"], r_days)
            rank_mas[rkey] = rma
        if rank_mas:
            entry["rank_mas"] = rank_mas
        items[slug] = entry

    bundle = {
        "schema_version": SCHEMA_VERSION,
        "data_revision": DATA_REVISION,
        "model_version": MODEL_VERSION,
        "generated": _utc_now_iso(),
        "tz": "Asia/Shanghai (UTC+8)",
        "day": today,
        "last_daily": last_daily,
        "items": items,
    }
    save_json(TABLE_OUT, bundle)
    print(f"  [bundle] → {TABLE_OUT} ({len(items)} 物品)")
    return bundle


# ── 5. 元数据 ──────────────────────────────────────────────────────────
def build_meta(bundle, daily_files, items_meta, today):
    daily_dates = sorted(f[:-5] for f in daily_files if f.endswith(".json"))
    snap_today = load_json(os.path.join(SNAPSHOTS_DIR, f"{today}.json"))
    last_snapshot = None
    batches_today = 0
    snapshot_generation = None
    if snap_today:
        with open(os.path.join(SNAPSHOTS_DIR, f"{today}.json"), "rb") as snapshot_file:
            snapshot_generation = hashlib.sha256(snapshot_file.read()).hexdigest()
        batches_today = len(snap_today.get("batches") or [])
        bts = snap_today.get("batches") or []
        if bts:
            last_snapshot = bts[-1].get("time")
    meta = {
        "schema_version": SCHEMA_VERSION,
        "data_revision": DATA_REVISION,
        "model_version": MODEL_VERSION,
        "generated": _utc_now_iso(),
        "tz": "Asia/Shanghai (UTC+8)",
        "today": today,
        "last_snapshot": last_snapshot,
        "snapshot_batches_today": batches_today,
        "snapshot_generation": snapshot_generation,
        "last_daily": daily_dates[-1] if daily_dates else None,
        "daily_count": len(daily_dates),
        "oldest_daily": daily_dates[0] if daily_dates else None,
        "newest_daily": daily_dates[-1] if daily_dates else None,
        "total_items": len(items_meta or {}),
        "table_items": len((bundle or {}).get("items") or {}),
    }
    save_json(META_OUT, meta)
    print(f"  [meta] → {META_OUT}")
    return meta


# ── 6. 保留清理 ────────────────────────────────────────────────────────
def cleanup(today):
    day = date.fromisoformat(today)
    removed = 0
    if os.path.isdir(SNAPSHOTS_DIR):
        cutoff = (day - timedelta(days=SNAPSHOT_RETENTION_DAYS)).isoformat()
        for f in os.listdir(SNAPSHOTS_DIR):
            if f.endswith(".json") and f[:-5] < cutoff:
                os.remove(os.path.join(SNAPSHOTS_DIR, f))
                removed += 1
    if os.path.isdir(DAILY_DIR):
        cutoff = (day - timedelta(days=DAILY_RETENTION_DAYS)).isoformat()
        for f in os.listdir(DAILY_DIR):
            if f.endswith(".json") and f[:-5] < cutoff:
                os.remove(os.path.join(DAILY_DIR, f))
                removed += 1
    if removed:
        print(f"  [清理] 移除 {removed} 个过期文件")


# ── 入口 ───────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--refresh-bundle", action="store_true",
                        help="仅重建表格 bundle 与 meta(每 2h 快照后调用)")
    parser.add_argument("--force", action="store_true", help="仅允许未结算日，已有日均价时停止并要求复核")
    args = parser.parse_args()

    today = _cn_date()
    if DATA_REVISION:
        # The fetch may have written just before Beijing midnight. Only use a
        # snapshot written by this run, and use its day throughout aggregation.
        previous_day = (date.fromisoformat(today) - timedelta(days=1)).isoformat()
        for candidate in (today, previous_day):
            snapshot = load_json(os.path.join(SNAPSHOTS_DIR, f"{candidate}.json"))
            if snapshot and snapshot.get("date") == candidate and snapshot.get("data_revision") == DATA_REVISION:
                today = candidate
                break
        else:
            raise ValueError("No snapshot for this run in either of the two latest Beijing days")

    items_meta = (load_json(ITEMS_IN) or {}).get("items") or {}
    daily_files = []
    if os.path.isdir(DAILY_DIR):
        daily_files = sorted(f for f in os.listdir(DAILY_DIR) if f.endswith(".json"))

    if not args.refresh_bundle:
        # 昨日 = 今日 UTC+8 减 1 天(时间戳可能跨 0 点,按 UTC+8 归属日聚合)
        yesterday = (date.fromisoformat(today) - timedelta(days=1)).isoformat()
        print(f"== 日均价聚合(目标日 {yesterday},今日 {today}) ==", flush=True)
        aggregate_daily(yesterday, force=args.force, series_metadata=items_meta)
        cleanup(today)
        if os.path.isdir(DAILY_DIR):
            daily_files = sorted(f for f in os.listdir(DAILY_DIR) if f.endswith(".json"))

    print("== 重建表格 bundle ==", flush=True)
    bundle = build_table_bundle(items_meta, today)
    build_meta(bundle, daily_files, items_meta, today)
    print("完成", flush=True)


if __name__ == "__main__":
    main()
