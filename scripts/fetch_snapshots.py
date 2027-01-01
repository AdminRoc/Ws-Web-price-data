#!/usr/bin/env python3
"""Ws-Web-price-data · 快照抓取(Phase 1) —— 全量均价快照,每次运行一个批次。

口径(与 Public-WM fetch_avg_prices.py 一致):
  - 以 /v2/items 中稳定 id 请求 /v2/orders/itemId/{id};快照仍以当前 slug 作为数据键
  - 样本 = in-game + online 的卖单合并;offline 永不参与
  - count>=3:去掉最低价(第 1 位),取第 2 与第 3 位价格均值 = avg
  - count 1~2:全部价格取平均
  - count=0:avg=null(不参与当日平均,聚合侧跳过)
  - special = count<3
  - 可分级物品(maxRank>0,如 Mod/Arcane)额外输出 avg_zero(0级)/avg_max(满级)/
    max_rank —— 满级与零级价格往往差数倍,分开统计避免信息丢失。

速率(遵守 wfm-docs 官方规则,How-To-Design-The-UI/wfm-docs/docs/rules/overview.md):
  - 公共 API 限速 3 req/s:全局 RateLimiter 强制,任意窗口请求发起速率 ≤3/s;
  - 单个在途请求,严格串行访问。

产物:
  - data/snapshots/{UTC+8当日}.json —— 每日一个文件,内含 batches 数组,本次追加一个批次:
      { date, tz, generated, batches: [ { time, items: { slug: {avg,count,used,special[,avg_zero,avg_max,max_rank]} } } ] }
  - data/meta/items.json —— 物品清单(名称/中文名/类别/maxRank),供站点搜索与筛选

抗劣化设计(2026-08-19 实测 WM 间歇性慢响应后加固):
  - Retry-After 优先(429/509 按响应头等待);
  - 本地指数退避封顶 30s;服务器要求更久时完整等待;单物品最多 4 次尝试;
  - 自适应限速:滚动窗口失败率 >50% 时自动加大请求间隔,恢复后回落;
  - 总时间预算 RUN_TIME_BUDGET:到期或退避时间不足时停止整批,仅在有有效观测时保存;
  - 未抓到的物品不写入批次(由聚合侧按实际样本统计)。

时区(用户要求精准换算):
  - 时间戳一律存 UTC ISO 8601;
  - 日期键按 UTC+8(Asia/Shanghai,无夏令时,恒 +8h)换算 —— 用固定 offset,不依赖 tzdata。

环境变量:
  - DATA_DIR  默认 "data"
  - MAX_ITEMS 默认 0=全量;>0 仅取前 N 个(本地冒烟测试用)
  - MAX_RPS   默认 3.0(wfm-docs 限速,不建议调高)
"""
import asyncio
import json
import math
import os
import random
import sys
import time
from collections import deque
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import quote
from pathlib import Path

from capture_quality import MAX_ISOLATED_ITEMS, sample_digest
from history_files import json_bytes, read_bytes, read_json, replace_documents

from item_identity import (
    build_slug_renames,
    rank_changes,
    identity_document,
    plan_history_rekeys,
    remap_previous_metadata,
    validate_current_items,
    validate_new_slug_history,
)

import aiohttp

DIRECT_URL = "https://api.warframe.market"

# 速率策略(遵守 wfm-docs 官方文档规则 — How-To-Design-The-UI/wfm-docs/docs/rules/overview.md):
#   "The general public API limit is 3 requests per second."
# - 全局令牌式限速器强制 ≤3 req/s(无论并发多少,请求"发起"速率恒定 ≤3/s);
# - 单个在途请求,严格串行访问 WM,避免并发连接;
# - 全量 3837 物品理论最短耗时 ≈ 3837/3 ≈ 21 分钟,预算 35 分钟留足重试余量;
# - 自适应限速仍保留:失败率高时进一步加大间隔,恢复后回落。
CONCURRENCY = 1
MAX_RPS = float(os.environ.get("MAX_RPS", "3.0"))   # wfm-docs 规定的公共 API 限速
STARTUP_JITTER_MAX = 180  # 3min,错峰
BATCH_SIZE = 50
BATCH_PAUSE_MIN = 2
BATCH_PAUSE_MAX = 5
MAX_RETRIES = 4          # 单物品尝试次数(含首次)
BACKOFF_CAP = 30         # 秒,指数退避封顶
RETRY_ROUNDS = 2         # 主循环后对失败 slug 的补跑轮数
RUN_TIME_BUDGET = int(os.environ.get("RUN_TIME_BUDGET", "2100"))  # 秒(35min),到期中断并提交部分批次
ITEMS_TIMEOUT = 30
ITEMS_RETRIES = 5
PROGRESS_EVERY = 300

DATA_DIR = os.environ.get("DATA_DIR", "data")
SCHEMA_VERSION = 2
GENERATOR_VERSION = "fetch-snapshots-v2"
DATA_REVISION = os.environ.get("DATA_REVISION", "working-tree")
MODEL_VERSION = "price-model-v1"
SNAPSHOTS_DIR = os.path.join(DATA_DIR, "snapshots")
DAILY_DIR = os.path.join(DATA_DIR, "daily")
ITEMS_OUT = os.path.join(DATA_DIR, "meta", "items.json")
IDENTITIES_OUT = os.path.join(DATA_DIR, "meta", "wm-identities.json")
MAX_ITEMS = int(os.environ.get("MAX_ITEMS", "0") or 0)

TZ_CN = timezone(timedelta(hours=8))  # Asia/Shanghai = UTC+8,无夏令时

HEADERS = {
    "User-Agent": "ws-web-price-snapshot-bot/1.0 (+https://github.com/AdminRoc/Ws-Web-price-data; hourly avg price snapshots)",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
    "Platform": "pc",
    "Language": "zh-hans",
    "Origin": "https://warframe.market",
    "Referer": "https://warframe.market/",
}


class Throttle:
    """自适应限速:滚动窗口统计失败率,失败率高时加大请求间隔,恢复后回落。"""

    def __init__(self, max_rps):
        self.max_rps = max_rps
        self.cur_delay = 0.0
        self.window = deque(maxlen=60)

    def record(self, ok):
        self.window.append(1 if ok else 0)
        if len(self.window) >= 20:
            rate = sum(self.window) / len(self.window)
            if rate < 0.5:
                self.cur_delay = min(2.0, self.cur_delay + 0.2)
            elif rate > 0.85:
                self.cur_delay = max(0.0, self.cur_delay - 0.1)

    def jitter(self):
        return self.cur_delay + random.random() * 0.05


class RateLimiter:
    """全局请求速率限制器(wfm-docs 规则:公共 API ≤3 req/s)。
    在每次请求"发起"前 wait(),保证任意窗口内请求发起速率不超过 MAX_RPS。"""

    def __init__(self, max_rps):
        self.interval = 1.0 / max_rps
        self._lock = asyncio.Lock()
        # Leave a full interval after the preceding /v2/items request before the
        # first per-item order request, keeping the whole integration under 3/s.
        self._next = time.monotonic() + self.interval

    async def wait(self):
        async with self._lock:
            now = time.monotonic()
            if now < self._next:
                await asyncio.sleep(self._next - now)
                now = time.monotonic()
            self._next = now + self.interval


def _utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _backoff(attempt, resp=None):
    delay = min((2 ** attempt) * 5, BACKOFF_CAP)
    if resp is not None:
        retry_after = resp.headers.get("Retry-After", "")
        try:
            server_delay = float(retry_after)
        except (TypeError, ValueError):
            try:
                retry_at = parsedate_to_datetime(retry_after)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.replace(tzinfo=timezone.utc)
                server_delay = retry_at.timestamp() - time.time()
            except (TypeError, ValueError, OverflowError):
                server_delay = 0
        if math.isfinite(server_delay):
            delay = max(delay, server_delay)
    return delay + random.random() * 2


def calc_avg(orders, rank=None, order_type="sell"):
    """合并口径均价(去最低,取第 2/3 位均值)。
    rank=None 为整体口径;rank=数字 仅统计该等级卖单(用于 avg_zero/avg_max)。
    order_type='sell' 统计卖单;'buy' 统计求购单(同样 in-game+online 样本,供未来价差统计)。"""
    prices = sorted(
        int(o["platinum"]) for o in orders
        if (o.get("type") or o.get("order_type") or o.get("orderType") or "").lower() == order_type
        and o.get("visible", True) is not False
        and o.get("platinum", 0) > 0
        and (o.get("user") or {}).get("status", "").lower() in ("ingame", "online")
        and (rank is None or o.get("rank") == rank)
    )
    count = len(prices)
    if count == 0:
        return {"avg": None, "count": 0, "used": 0, "special": True}
    if count >= 3:
        avg = round((prices[1] + prices[2]) / 2)
        used = 2
    else:
        avg = round(sum(prices) / count)
        used = count
    result = {"avg": avg, "count": count, "used": used}
    if count < 3:
        result["special"] = True
    return result


CATEGORY_PREF = [
    "warframe", "primary", "secondary", "melee", "archwing",
    "mods", "mod", "arcane", "relic", "component", "fish",
    "gem", "misc", "sentinel", "pet", "companion",
]


def _category(tags):
    """WM 官方 tags 按优先序取主类别(与站点 data-source.js categoryOf 一致);
    无命中时退回 tags 首项,再退回 other。"""
    list_tags = tags or []
    for pref in CATEGORY_PREF:
        for t in list_tags:
            if str(t).lower() == pref:
                return pref
    return (list_tags[0] if list_tags else "other") or "other"


# Tau 45.0.2 and DE Public Export. Only apply to the same market ID
# and a known English spelling. Never derive the slug from a title.
_CAUSTIC_NAMES = {
    '6b199c1d093df71c914b40cf': ('Caustic Trigger', 'Caustic Induction', '腐蚀扳机', '腐蚀感应'),
    '6b199c2d093df71c914b40d1': ('Caustic Ravage', 'Caustic Ruinate', '腐蚀破灭', '腐蚀毁灭'),
    '6b199c66093df71c914b40d3': ('Caustic Scope', 'Caustic Fortuity', '腐蚀瞄具', '腐蚀巧合'),
    '6b199c74093df71c914b40d5': ('Caustic Reach', 'Caustic Span', '腐蚀剑风', '腐蚀跨度'),
    '6b199c81093df71c914b40d7': ('Caustic Furor', 'Caustic Bloodlust', '腐蚀狂怒', '腐蚀嗜血'),
    '6b199c92093df71c914b40d9': ('Caustic Edge', 'Caustic Severity', '腐蚀刃缘', '腐蚀威厉'),
    '6b199ca1093df71c914b40db': ('Caustic Ammo Chain', 'Caustic Barillet', '腐蚀弹链', '腐蚀性弹鼓', '腐蚀弹鼓'),
}


# Reviewed against WM ID + gameRef and DE exports, 2026-12-21.
# Search labels never participate in price history identity.
_CATALOGUE_TITLES = {
    '6672377c8ba7c81b70d02ca6': ('Ambulas Arena Simulacrum', 'Ambulas Arena Simulacrum', 'Ambulas 竞技场幻影装置', '智踱恐鸟竞技场幻影装置'),
    '6b1993cd093df71c914b4079': ('Arcane Excision', 'Arcane Excision', '赋能·剔除', '赋能·切除'),
    '6b199307093df71c914b4077': ('Arcane Transposition', 'Arcane Transposition', '赋能·移位', '赋能·转化'),
    '6b199bb9093df71c914b40c5': ('Crack Shot', 'Crack Shot', '精准射手', '神准射手'),
    '60896629ea93740269271781': ('Deimos Heart Scene', 'Deimos Heart Scene', '火卫二之“心”场景', '火卫二之"心"场景'),
    '5d322d0f74bdad027da4d06e': ("Gas City Alad's Laboratory Scene", "Gas City Alad's Laboratory Scene", '集气城市 Alad 的实验室场景', '集气城市阿拉德的实验室场景'),
    '57dbdc825e334907aa8edb65': ('Itzal Harness Blueprint', 'Itzal Harness', '刺影 外甲 蓝图', '刺影 外甲'),
    '57dbdc825e334907aa8edb63': ('Itzal Systems Blueprint', 'Itzal Systems', '刺影 系统 蓝图', '刺影 系统'),
    '57dbdc825e334907aa8edb64': ('Itzal Wings Blueprint', 'Itzal Wings', '刺影 机翼 蓝图', '刺影 机翼'),
    '6ab3f65d626e0c6df7f6c9f5': ("Melica's Laboratory Scene", "Melica's Laboratory Scene", '梅丽卡的实验室场景', '梅利卡的实验室场景'),
    '54d4c727e77989281cc7d753': ('Mutalist Alad V Assassinate (Key)', 'Mutalist Alad V Assassinate (Key)', '异融 Alad V 刺杀 （钥匙）', '异融阿拉德 V 刺杀 （钥匙）'),
    '54d4c752e77989282cc8b0a0': ('Mutalist Alad V Nav Coordinate', 'Mutalist Alad V Nav Coordinate', '异融 Alad V 导航坐标', '异融阿拉德 V 导航坐标'),
    '6939d5e0d6a357b81964f865': ('Primary Debilitate', 'Primary Debilitate', '主要·衰弱', '主要·衰变'),
    '6b199ac0093df71c914b40af': ('Sensate Claws', 'Sensate Claws', '感知之爪', '感知利爪'),
    '6b199ad1093df71c914b40b1': ('Sensate Edge', 'Sensate Edge', '感知边缘', '感知刃缘'),
    '6b1998fe093df71c914b408b': ('Sensate Rounds', 'Sensate Rounds', '感知弹壳', '感知弹头'),
    '6b199a14093df71c914b40a1': ('Sensate Shell', 'Sensate Shell', '感知弹头', '感知弹壳'),
    '6b1989ac093df71c914b3ea8': ('Shotgun Chipflip', 'Shotgun Chipflip', '霰弹枪逆转', '霰弹·逆转'),
}


def _item_meta(it, previous=None):
    previous = previous or {}
    i18n = it.get("i18n") or {}
    zh = (i18n.get("zh-hans") or i18n.get("zh") or {}).get("name") or ""
    en = (i18n.get("en") or {}).get("name") or it.get("item_name") or it.get("url_name") or ""
    names = _CAUSTIC_NAMES.get(it.get("id")) or _CATALOGUE_TITLES.get(it.get("id"))
    aliases = []
    if names and en in names[:2]:
        before, en, old_zh, new_zh, *variants = names
        if not zh or zh in (before, en, old_zh, *variants):
            zh = new_zh
        aliases = [label for label in names if label not in (en, zh)]
        # Do not resurrect swapped names even during a partial catalogue read.
        if en in ("Sensate Rounds", "Sensate Shell"):
            aliases = [label for label in aliases if label != old_zh]
    return {
        **({"search_aliases": aliases} if names and en == names[1] else {}),
        "name": en or previous.get("name") or it.get("slug"),
        "name_zh": zh or previous.get("name_zh") or en or it.get("slug"),
        "wm_deleted": False,
        "category": _category(it.get("tags")),
        "tags": it.get("tags") or [],
        "maxRank": it.get("maxRank") or 0,
        # 未来展示/统计可能需要的元数据(来自 /v2/items,一次性补齐,避免缺数据)
        "thumb": it.get("thumb") or "",
        "icon": it.get("icon") or "",
        "rarity": it.get("rarity"),
        "bulkTradable": bool(it.get("bulkTradable")),
        "tradingTax": it.get("tradingTax"),
        "maxCharges": it.get("maxCharges"),
    }


def _remove_name_collisions(items_meta):
    # A real current title on another item outranks a historical search alias.
    owners = {}
    for slug, meta in items_meta.items():
        for label in (meta.get("name"), meta.get("name_zh")):
            if label:
                owners.setdefault(label.casefold(), set()).add(slug)
    for slug, meta in items_meta.items():
        if meta.get("search_aliases"):
            meta["search_aliases"] = [a for a in meta["search_aliases"]
                                      if not owners.get(a.casefold(), set()) - {slug}]


def response_array(payload):
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError("WM success response must contain a data array")
    return payload["data"]


class RankOutlier(ValueError):
    def __init__(self, limit, rank, condition):
        super().__init__("WM order rank exceeds catalog maximum")
        self.detail = dict(catalog_max=limit, observed_rank=rank, condition=condition)


def order_rows(payload, item_id, max_rank, previous_limit=None):
    orders = response_array(payload)
    clean, rejected = [], []
    active = {"sell": 0, "buy": 0}
    invalid = {"sell": 0, "buy": 0}
    for order in orders:
        if not isinstance(order, dict):
            raise ValueError("WM orders contain a non-object row")
        # itemId is contextual on the official per-item endpoint. When the
        # representation includes it, it must match the requested stable ID.
        if "itemId" in order and order["itemId"] != item_id:
            raise ValueError("WM order belongs to a different item")
        kind = order.get("type", order.get("order_type", order.get("orderType")))
        status = order.get("user")
        rank = order.get("rank")
        if order.get("mod_rank") is not None and (type(order["mod_rank"]) is not int or order["mod_rank"] != rank):
            raise ValueError("WM order has ambiguous rank fields")
        if (kind not in ("sell", "buy") or type(order.get("platinum")) is not int or order["platinum"] <= 0 or
                not isinstance(status, dict) or status.get("status") not in ("online", "ingame", "offline") or
                ("visible" in order and type(order["visible"]) is not bool) or
                (rank is not None and (type(rank) is not int or rank < 0))):
            raise ValueError("WM order has invalid price, type, seller status, visibility or rank")
        visible = status["status"] != "offline" and order.get("visible", True)
        if rank is not None and rank > (max_rank or 0):
            rejected.append(rank)
            invalid[kind] += int(visible)
        else:
            clean.append(order)
            active[kind] += int(visible and rank is not None)

    # Affected sides must retain at least as many active ranked orders as were lost.
    # Validate the entire response first. A later identity/shape conflict must
    # never be hidden by an earlier rank error. Never clamp ranks or infer a cap.
    if rejected:
        condition = "active" if any(invalid.values()) else "all_inactive"
        if not max_rank:
            condition = "unranked"
        elif type(previous_limit) is not int or previous_limit != max_rank:
            condition = "unconfirmed_limit"
        elif clean and all(invalid[k] <= active[k] for k in invalid):
            return clean, len(rejected), max(rejected)
        raise RankOutlier(max_rank, max(rejected), condition)
    return clean, 0, None


async def retry_wait(delay, deadline):
    if delay >= deadline - time.time():
        return False
    await asyncio.sleep(delay)
    return True


async def fetch_items(session, deadline=None):
    """全量物品清单,指数退避重试;失败会中断本次运行(workflow 自动重试)。"""
    url = f"{DIRECT_URL}/v2/items"
    if deadline is None:
        deadline = time.time() + RUN_TIME_BUDGET
    last = None
    for attempt in range(ITEMS_RETRIES):
        remaining = deadline - time.time()
        if remaining <= 0:
            raise TimeoutError("Market catalog retry budget exhausted")
        response = None
        start, status = time.monotonic(), None
        try:
            async with session.get(url, headers=HEADERS,
                                   timeout=aiohttp.ClientTimeout(total=min(ITEMS_TIMEOUT, remaining))) as r:
                status = r.status
                if r.status != 200:
                    response = r
                    last = RuntimeError(f"GET {url} -> HTTP {r.status}")
                    raise last
                payload = await r.json(content_type=None)
                response_array(payload)
                return payload
        except Exception as e:
            _failure({"id": "", "slug": ""}, attempt, start, status, None, e)
            _trace[-1]["stage"] = "catalog"
            last = e
            if attempt < ITEMS_RETRIES - 1:
                if not await retry_wait(_backoff(attempt, response), deadline):
                    raise TimeoutError("Market catalog retry would exceed the capture budget") from e
                continue
            raise
    raise last


# Diagnostics have no role in price calculation or in the committed dataset.
_trace = []
_pass_number = 0


def _failure(item, attempt, start, status, delay, error=None):
    import socket
    import ssl
    if status and status != 200:
        reason = "http_" + str(status)
    elif isinstance(error, TimeoutError):
        reason = "timeout"
    elif isinstance(error, ssl.SSLError):
        reason = "tls"
    elif isinstance(getattr(error, "os_error", error), socket.gaierror):
        reason = "dns"
    elif isinstance(error, json.JSONDecodeError):
        reason = "invalid_json"
    elif isinstance(error, ValueError) and str(error) == "WM order rank exceeds catalog maximum":
        reason = "rank_exceeds_catalog"
    elif isinstance(error, ValueError):
        reason = "identity_conflict" if str(error) == "WM order belongs to a different item" else "invalid_payload"
    elif isinstance(error, ConnectionError) or type(error).__name__ in {
            "ClientConnectorError", "ClientOSError", "ServerDisconnectedError"}:
        reason = "connection"
    else:
        reason = "response_error" if status else "request_error"
    _trace.append(dict(item_id=str(item["id"]), slug=item["slug"], stage="orders",
                       attempt=attempt+1, round=_pass_number, http_status=status,
                       reason=reason, retry_after=delay, at=int(time.time()),
                       **(error.detail if isinstance(error, RankOutlier) else {}),
                       elapsed_ms=round((time.monotonic()-start)*1000)))


def guard_rank_isolation(items, results, failed):
    # A widespread mismatch can mean a protocol change. Keep unaffected samples
    # but do not promote the affected rows into an apparently complete baseline.
    isolated = [item for item in items if results.get(item["slug"], {}).get("rank_excluded")]
    if len(isolated) > MAX_ISOLATED_ITEMS:
        for item in isolated:
            slug = item["slug"]
            failed.add(slug)
            _trace.append(dict(stage="orders", reason="widespread_rank_conflict",
                               slug=slug, item_id=item["id"], excluded=results[slug]["rank_excluded"]))
        print(f"::warning::Widespread rank conflict: {len(isolated)} items; withholding affected samples")


def diagnose(items, results, failed, previous_ids, renames, stopped):
    from collections import Counter
    import re
    previous = []
    history_ok = True
    try:
        for path in sorted(Path(SNAPSHOTS_DIR).glob("????-??-??.json"), reverse=True)[:3]:
            previous.extend(reversed(snapshot_batches(path, path.stem)[1]["batches"]))
            if len(previous) >= 2:
                break
    except (OSError, ValueError, TypeError, AttributeError):
        previous.clear()
        history_ok = False
        print("::warning::Prior Price streak unavailable; retaining current diagnostics")
    old = {new: prior for prior, new in renames.items()}
    affected = []
    isolated = []
    recovered = []
    for item in items:
        slug = item["slug"]
        prior = old.get(slug, slug)
        streak = 0
        if previous_ids.get(prior) == item["id"]:
            for batch in previous[:2]:
                prior_row = batch["items"].get(prior)
                if not isinstance(prior_row, dict) or prior_row.get("error") is not True:
                    break
                streak += 1
        row = results.get(slug, {})
        if row.get("rank_excluded") and slug not in failed:
            consecutive = 1
            if previous_ids.get(prior) == item["id"]:
                for batch in previous[:2]:
                    prior_row = batch["items"].get(prior)
                    if not isinstance(prior_row, dict) or not prior_row.get("rank_excluded"):
                        break
                    consecutive += 1
            isolated.append(dict(slug=slug, item_id=item["id"], excluded=row["rank_excluded"],
                                 kept=row["total"], sell=row["count"], buy=row.get("buy_avg", {}).get("count", 0),
                                 catalog_max=row["max_rank"], consecutive_at_least=consecutive))
        if slug in failed:
            affected.append(dict(slug=slug, item_id=item["id"], consecutive_at_least=streak+1,
                                 identity="same_id" if previous_ids.get(prior)==item["id"] else "unverified"))
        elif slug in results and streak:
            recovered.append(dict(slug=slug, item_id=item["id"], prior_failures=streak))
    for event in _trace:
        event["recovered"] = event["stage"] == "catalog" or (
            event["slug"] in results and event["slug"] not in failed)
        event["terminal_state"] = "recovered" if event["recovered"] else "failed"
    missing = len(items)-len(results)
    reasons = Counter(e["reason"] for e in _trace)
    level = "recovered" if reasons or recovered else "complete"
    if isolated:
        level = "isolated"
    if failed:
        level = "minor" if len(failed)<=3 and len(failed)*1000<=len(items) else "major"
    if any(a["consecutive_at_least"]>=3 for a in affected):
        level = "persistent"
    if missing or stopped or "identity_conflict" in reasons or len(results)==len(failed):
        level = "critical"
    run_id = os.getenv("GITHUB_RUN_ID", "local")
    report = dict(batch_id="github:" + run_id, run_id=run_id, attempt=os.getenv("GITHUB_RUN_ATTEMPT"),
                  stage="orders", severity=level,
                  planned=len(items), successful=len(results)-len(failed), missing=missing,
                  errors=len(failed), budget_stop=stopped, history_ok=history_ok, recovered_items=len(recovered), recoveries=recovered,
                  reasons=reasons, affected=affected, events=_trace, isolated=isolated)
    if os.getenv("PRICE_DIAGNOSTICS"):
        Path(os.environ["PRICE_DIAGNOSTICS"]).write_text(json.dumps(report), encoding="utf8")
        with open(os.environ["GITHUB_STEP_SUMMARY"],"a",encoding="utf8") as out:
            print(f"### Price · {level}\n成功 {report['successful']}/{len(items)} · 失败 {len(failed)} · 未采 {missing} · 跨批恢复 {len(recovered)}",file=out)
            print("失败尝试 " + json.dumps(reasons),file=out)
            for row in isolated:
                name = re.sub(r"[^A-Za-z0-9_-]", "_", row["slug"])[:100]
                print(f"- {name} · 等级上限 {row['catalog_max']} · 剔除 {row['excluded']} · "
                      f"保留 {row['kept']} · 活跃卖/买 {row['sell']}/{row['buy']} · "
                      f"连续隔离至少 {row['consecutive_at_least']} 批", file=out)
            for row in sorted(affected,key=lambda x:-x["consecutive_at_least"])[:30]:
                name = re.sub(r"[^A-Za-z0-9_-]", "_", row["slug"])[:100]
                count = row["consecutive_at_least"]
                events = [e for e in _trace if e["stage"] == "orders" and e["slug"] == row["slug"]]
                last = events[-1] if events else {}
                reason = last.get("reason", "unavailable")
                detail = (f" · {last['condition']} · 等级 {last['observed_rank']} / 目录上限 {last['catalog_max']}"
                          if "condition" in last else "")
                message = (f"{name} · 连续至少 {count} 批 · {row['identity']} · orders "
                           f"失败 {len(events)} 次 · 末次 {reason}{detail}")
                print("- " + message, file=out)
                print("Price item failure " + message, flush=True)
                if count >= 2:
                    print(("::error::" if count >= 3 else "::warning::")+f"Price repeated failure {name} ({count}+ batches)")
    return report


async def fetch_item(session, sem, limiter, item, max_rank, throttle, deadline, previous_limit=None):
    """ERROR 可继续下一件，ERROR_STOP 表示请求失败且须停止，SKIPPED 表示尚未请求。
    每次请求发起前经 RateLimiter 限速(≤3 req/s);尝试前检查总截止时间(deadline)。"""
    slug = item['slug']
    item_id = str(item["id"])
    url = f"{DIRECT_URL}/v2/orders/itemId/{quote(item_id, safe='')}"
    async with sem:
        for attempt in range(MAX_RETRIES):
            if time.time() >= deadline:
                return slug, "ERROR_STOP" if attempt else "SKIPPED"
            start, status = time.monotonic(), None
            try:
                await limiter.wait()   # wfm-docs:公共 API ≤3 req/s
                remaining = deadline - time.time()
                if remaining <= 0:
                    return slug, "ERROR_STOP" if attempt else "SKIPPED"
                async with session.get(url, headers=HEADERS,
                                       timeout=aiohttp.ClientTimeout(total=min(20, remaining))) as r:
                    status = r.status
                    if status != 200:
                        hint = r.headers.get("Retry-After")
                        # Keep seconds or a valid HTTP date, never arbitrary header values.
                        if hint and not (str(hint).isascii() and str(hint).isdigit() and len(str(hint)) <= 10):
                            try:
                                from email.utils import parsedate_to_datetime
                                hint = parsedate_to_datetime(hint).isoformat()
                            except (TypeError, ValueError, OverflowError):
                                hint = None
                        _failure(item, attempt, start, status, hint)
                    if r.status in (429, 509):
                        throttle.record(False)
                        if not await retry_wait(_backoff(attempt, r), deadline):
                            return slug, "ERROR_STOP"
                        continue
                    if r.status != 200:
                        throttle.record(False)
                        # A server delay also applies to the next item after the
                        # final attempt, e.g. 503 with Retry-After.
                        if attempt < MAX_RETRIES - 1 or r.headers.get("Retry-After"):
                            if not await retry_wait(max(1 + random.random(), _backoff(0, r)), deadline):
                                return slug, "ERROR_STOP"
                            if attempt < MAX_RETRIES - 1:
                                continue
                        return slug, "ERROR"
                    orders, excluded, highest = order_rows(
                        await r.json(content_type=None), item_id, max_rank, previous_limit)
                    result = calc_avg(orders)
                    result["total"] = len(orders)  # Valid rows only, including offline and buy orders.
                    if excluded:
                        result["rank_excluded"] = excluded
                        print(f"::warning::WM rank isolation item_id={quote(item_id, safe='')} "
                              f"max_rank={max_rank} highest={highest} excluded={excluded} "
                              f"kept={len(orders)} active_sell={result['count']}", flush=True)
                    # 求购均价(价差统计用,与卖单同口径但取 buy 单)
                    buy = calc_avg(orders, order_type="buy")
                    if buy.get("avg") is not None:
                        result["buy_avg"] = buy
                    # 可分级物品:额外统计 0级(avg_zero)与满级(avg_max)口径,统计不丢等级信息
                    if max_rank and max_rank > 0:
                        result["avg_zero"] = calc_avg(orders, rank=0)
                        result["avg_max"] = calc_avg(orders, rank=max_rank)
                        result["max_rank"] = max_rank
                    throttle.record(True)
                    await retry_wait(throttle.jitter(), deadline)
                    return slug, result
            except RankOutlier as exc:
                # A coherent response conflicts with the catalog. Keep the item
                # failed, but only sample it again in the next delayed pass.
                _failure(item, attempt, start, status, None, exc)
                await retry_wait(throttle.jitter(), deadline)
                return slug, "ERROR"
            except Exception as exc:
                if status in (None, 200):
                    _failure(item, attempt, start, status, None, exc)
                throttle.record(False)
                if attempt < MAX_RETRIES - 1 and not await retry_wait(0.5 + random.random(), deadline):
                    return slug, "ERROR_STOP"
    return slug, "ERROR"


async def run_pass(session, sem, limiter, tasks, max_ranks, results, failed, round_no, throttle, t0,
                   previous_limits=None):
    """执行一轮抓取;round_no=0 全量,round_no>=1 只处理 failed。
    总时间预算到期时中断剩余任务,返回已完成的(部分批次)。"""
    pending = tasks if round_no == 0 else [item for item in tasks if item['slug'] in failed]
    if not pending:
        return False
    deadline = t0 + RUN_TIME_BUDGET
    done_count = 0
    # On retry, preserve each earlier failure until a successful observation replaces it.
    timed_out = False
    # Keep one request in flight. Scheduling all items in advance lets the
    # semaphore start a new request before we see SKIPPED or a batch pause.
    global _pass_number
    _pass_number = round_no
    for item in pending:
        if time.time() >= deadline:
            timed_out = True
            break
        slug, result = await fetch_item(
            session, sem, limiter, item, max_ranks.get(item["slug"], 0), throttle, deadline,
            (previous_limits or {}).get(item["id"])
        )
        if result in ("ERROR_STOP", "SKIPPED"):
            if result == "ERROR_STOP":
                failed.add(slug)
            timed_out = True
            break
        done_count += 1
        if result == "ERROR":
            failed.add(slug)
        else:
            failed.discard(slug)
            results[slug] = result
        if done_count % PROGRESS_EVERY == 0:
            elapsed = time.time() - t0
            print(f"  [进度 {done_count}/{len(pending)}] 耗时 {elapsed/60:.1f} 分钟,"
                  f"失败 {len(failed)},当前间隔 {throttle.cur_delay:.2f}s", flush=True)
        if done_count % BATCH_SIZE == 0 and done_count < len(pending):
            pause = BATCH_PAUSE_MIN + random.random() * (BATCH_PAUSE_MAX - BATCH_PAUSE_MIN)
            if not await retry_wait(pause, deadline):
                timed_out = True
                break
    if timed_out:
        print(f"  采集预算耗尽或不足以完成退避，停止余下请求和补跑，"
              f"剩余预算 {max(0, deadline - time.time()):.1f} 秒", flush=True)
    print(f"  第{round_no}轮:完成 {done_count},失败 {len(failed)}"
          + (f",补跑剩余 {len(failed)}" if failed else ""), flush=True)
    return timed_out


def snapshot_batches(path, date):
    before, data = read_json(path)
    if data is None:
        return before, {"batches": []}
    if data.get("date") != date or not isinstance(data.get("batches"), list):
        raise ValueError(f"Invalid historical snapshot envelope: {path}")
    for batch in data["batches"]:
        if not isinstance(batch, dict) or not isinstance(batch.get("items"), dict) or not isinstance(batch.get("time"), str):
            raise ValueError(f"Invalid historical batch: {path}")
    return before, data


def plan_snapshot(date, batch_items, generated, planned_items, error_items):
    if not any(not row.get("error") for row in batch_items.values()):
        raise ValueError("Price capture has no successful observations, preserving the previous release")
    path = Path(SNAPSHOTS_DIR) / f"{date}.json"
    timestamp = datetime.strptime(generated, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    if timestamp.astimezone(TZ_CN).date().isoformat() != date:
        raise ValueError("Capture date does not match its Beijing sampling date")
    before, data = snapshot_batches(path, date)
    batches = data["batches"]
    batch = {"time": generated, "planned_items": planned_items, "captured_items": len(batch_items),
             "error_items": error_items, "items": batch_items}
    sample_sha256 = sample_digest(batch)
    explicit = os.environ.get("GITHUB_RUN_ID") or os.environ.get("PRICE_CAPTURE_ID")
    batch_id = (("github:" if os.environ.get("GITHUB_RUN_ID") else "local:") + explicit
                if explicit else "sample:" + sample_sha256)
    matches = []
    for sibling in sorted(path.parent.glob("*.json")):
        history = batches if sibling == path else snapshot_batches(sibling, sibling.stem)[1]["batches"]
        matches.extend((sibling, row) for row in history if row.get("batch_id") == batch_id)
    if matches:
        if len(matches) != 1 or matches[0][0] != path or matches[0][1].get("sample_sha256") != sample_sha256:
            raise ValueError("Capture identity already exists with different data or multiple owners")
        return path, before, None
    daily = Path(DAILY_DIR) / path.name
    if read_bytes(daily) is not None:
        raise ValueError("Capture belongs to a day with an existing daily aggregate")
    if batches and generated <= batches[-1]["time"]:
        raise ValueError("Capture overlaps a historical batch or belongs to a closed sampling interval")
    batches.append({**batch, "batch_id": batch_id, "sample_sha256": sample_sha256})
    data["schema_version"] = SCHEMA_VERSION
    data["generator_version"] = GENERATOR_VERSION
    data["data_revision"] = DATA_REVISION
    data["model_version"] = MODEL_VERSION
    data["date"] = date
    data["tz"] = "Asia/Shanghai (UTC+8)"
    data["generated"] = generated
    return path, before, data


def append_snapshot(date, batch_items, generated, planned_items, error_items):
    path, before, data = plan_snapshot(date, batch_items, generated, planned_items, error_items)
    if data is None:
        print("  同批数据已保存，保持原快照字节", flush=True)
        return
    replace_documents({path: (before, json_bytes(data))})
    print(f"  已追加批次 → {path} (共 {len(data['batches'])} 个批次,{len(batch_items)} 物品)", flush=True)


def items_manifest(items_meta):
    return {
        "schema_version": SCHEMA_VERSION,
        "data_revision": DATA_REVISION,
        "model_version": MODEL_VERSION,
        "generated": _utc_now_iso(),
        "source": DIRECT_URL + "/v2/items",
        "items": items_meta,
    }


async def main():
    global _pass_number
    _pass_number = 0
    _trace.clear()
    # Re-running a failed reporting/publish step must not resample an existing batch.
    run_id = os.environ.get("GITHUB_RUN_ID")
    if run_id:
        for path in Path(SNAPSHOTS_DIR).glob("*.json"):
            batches = snapshot_batches(path, path.stem)[1]["batches"]
            if any(batch.get("batch_id") == "github:" + run_id for batch in batches):
                raise ValueError("Price run already recorded. Verify publication before considering publish_existing.")
    if MAX_ITEMS <= 0:
        startup = random.randint(0, STARTUP_JITTER_MAX)
        if startup > 0:
            print(f"启动随机延迟 {startup / 60:.1f} 分钟,避免固定时刻脉冲...", flush=True)
            await asyncio.sleep(startup)
    else:
        print(f"[冒烟测试] MAX_ITEMS={MAX_ITEMS}", flush=True)

    print("正在获取全量物品列表...", flush=True)
    t0 = time.time()
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(
            limit=CONCURRENCY, limit_per_host=CONCURRENCY, ttl_dns_cache=300)) as session:
        items_data = await fetch_items(session, deadline=t0 + RUN_TIME_BUDGET)

    items = response_array(items_data)
    validate_current_items(items, minimum=1 if MAX_ITEMS > 0 else 1500)
    previous_items = {}
    previous_ids = {}
    renames = {}
    if MAX_ITEMS <= 0:
        catalog_before, previous_manifest = read_json(ITEMS_OUT)
        identity_before, previous_identity = read_json(IDENTITIES_OUT)
        if previous_manifest is not None:
            previous_items = previous_manifest.get("items")
        if previous_identity is not None:
            previous_ids = previous_identity.get("items")
        if not isinstance(previous_items, dict) or not isinstance(previous_ids, dict):
            raise ValueError('Previous price identity documents lack their item maps')
        renames = build_slug_renames(previous_items, previous_ids, items)
        validate_new_slug_history(DATA_DIR, previous_items, previous_ids, items)
        changes = list(rank_changes(previous_items, previous_ids, items))
        if changes:
            sample = ", ".join(f"{quote(slug, safe='')} {before}->{after}"
                               for slug, before, after in changes[:10])
            print(f"::warning::Price rank limit changes by stable ID: {len(changes)} ({sample})", flush=True)
        print(f"身份连续性验证通过：{len(items)} 个物品，{len(renames)} 个 slug 变更", flush=True)
    else:
        catalog_before = read_bytes(ITEMS_OUT)
    if MAX_ITEMS > 0:
        items = items[:MAX_ITEMS]
    slugs = [it["slug"] for it in items]
    # maxRank>0 才是真正可分级物品(mod/arcane 等),用于 avg_zero/avg_max 拆分
    max_ranks = {it["slug"]: (it.get("maxRank") or 0) for it in items}
    previous_limits = {uid: previous_items[slug].get("maxRank") for slug, uid in previous_ids.items()
                       if slug in previous_items and not previous_items[slug].get("wm_deleted")}
    est = len(slugs) / MAX_RPS / 60
    print(f"共 {len(slugs)} 个物品,串行请求,限速 {MAX_RPS} req/s(wfm-docs 规则),"
          f"预估 {est:.1f} 分钟,预算 {RUN_TIME_BUDGET/60:.0f} 分钟", flush=True)

    results = {}
    failed = set()
    sem = asyncio.Semaphore(CONCURRENCY)
    throttle = Throttle(MAX_RPS)
    limiter = RateLimiter(MAX_RPS)

    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(
            limit=CONCURRENCY, limit_per_host=CONCURRENCY, ttl_dns_cache=300)) as session:
        timed_out = await run_pass(session, sem, limiter, items, max_ranks, results, failed, 0, throttle, t0, previous_limits)
        if not timed_out:
            for rnd in range(1, RETRY_ROUNDS + 1):
                if not failed:
                    break
                timed_out = await run_pass(session, sem, limiter, items, max_ranks, results, failed, rnd, throttle, t0, previous_limits)
                if timed_out:
                    break

    guard_rank_isolation(items, results, failed)
    # 补跑仍失败:保留为 avg:null(聚合侧跳过),保证结构完整
    for slug in failed:
        results[slug] = {"avg": None, "count": 0, "used": 0, "special": True, "error": True}

    if os.getenv("PRICE_DIAGNOSTICS"):
        try:
            diagnose(items, results, failed, previous_ids, renames, timed_out)
        except Exception as exc:
            print("::warning::Price diagnostics unavailable: " + type(exc).__name__)
    has_avg = sum(1 for v in results.values() if v.get("avg"))
    elapsed = time.time() - t0
    print(f"采集结束，成功 {len(results) - len(failed)}/{len(slugs)}，有卖价 {has_avg}，"
          f"失败 {len(failed)}，未采 {len(slugs) - len(results)}，耗时 {elapsed / 60:.1f} 分钟", flush=True)

    captured_at = datetime.now(timezone.utc)
    date = captured_at.astimezone(TZ_CN).date().isoformat()
    generated = captured_at.strftime("%Y-%m-%dT%H:%M:%SZ")
    batch_items = {}
    for it in items:
        slug = it["slug"]
        if slug in results:
            batch_items[slug] = results[slug]
    error_items = sum(1 for value in results.values() if value.get("error"))
    if len(batch_items) != len(items) or error_items:
        print(f"::warning::Price partial capture: planned={len(items)} "
              f"successful={len(batch_items) - error_items} errors={error_items} "
              f"missing={len(items) - len(batch_items)}. Not a complete Item baseline.", flush=True)
    path, before, snapshot = plan_snapshot(date, batch_items, generated, len(items), error_items)
    if snapshot is None:
        print("  同批数据已保存，保持历史、目录和身份字节", flush=True)
        return
    updates, counts = plan_history_rekeys(DATA_DIR, renames, {item['slug']: item for item in items})
    if path in updates:
        expected, migrated = updates[path]
        if expected != before:
            raise RuntimeError("Current snapshot changed during identity preflight")
        snapshot["batches"] = json.loads(migrated)["batches"] + [snapshot["batches"][-1]]
    updates[path] = before, json_bytes(snapshot)

    previous_by_current_slug = remap_previous_metadata(previous_items, renames)
    items_meta = {it["slug"]: _item_meta(it, previous_by_current_slug.get(it["slug"])) for it in items}
    for slug, previous in previous_items.items():
        if slug not in items_meta and slug not in renames:
            retained = dict(previous)
            retained["wm_deleted"] = True
            if previous_ids.get(slug):
                retained["wm_id"] = previous_ids[slug]
            items_meta[slug] = retained
    _remove_name_collisions(items_meta)
    updates[Path(ITEMS_OUT)] = catalog_before, json_bytes(items_manifest(items_meta))
    if MAX_ITEMS <= 0:
        updates[Path(IDENTITIES_OUT)] = identity_before, json_bytes(identity_document(items))
    replace_documents(updates)
    if renames:
        print('历史 slug 安全迁移完成：' + ', '.join(f'{kind}={count}' for kind, count in counts.items()), flush=True)
    print(f"  已写入快照与物品目录 ({len(items_meta)} 物品)", flush=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:
        # A failed catalog or interrupted run still gets an allowlisted receipt.
        target = os.getenv("PRICE_DIAGNOSTICS")
        if target and not Path(target).exists():
            try:
                Path(target).write_text(json.dumps({"run_id": os.getenv("GITHUB_RUN_ID"),
                    "severity": "aborted", "events": _trace}), encoding="utf8")
            except OSError:
                print("::warning::Price diagnostic file unavailable")
        raise
