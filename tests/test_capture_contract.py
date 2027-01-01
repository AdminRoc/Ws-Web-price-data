"""Offline regressions for capture, history and the declared public order shape."""

import asyncio
from email.utils import formatdate
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch


SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("capture_under_test", SCRIPTS / "fetch_snapshots.py")
capture = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"aiohttp": SimpleNamespace(ClientTimeout=lambda **_: None)}):
    spec.loader.exec_module(capture)

import aggregate_daily
from item_identity import build_slug_renames, validate_new_slug_history


class Reply:
    def __init__(self, payload=None, status=200, retry_after=None):
        self.payload = payload
        self.status = status
        self.headers = {"Retry-After": retry_after} if retry_after else {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def json(self, **kwargs):
        return self.payload


class CaptureResponseTests(unittest.IsolatedAsyncioTestCase):
    def test_rank_limits_follow_ids_not_slugs(self):
        old, ids = {"old":{"maxRank":7}}, {"old":"fixed"}
        current = [dict(id="fixed", slug="new", maxRank=5), dict(id="other", slug="old")]
        self.assertEqual(list(capture.rank_changes(old, ids, current)), [("new",7,5)])
        for bad in (True, -1, "5", 5.5):
            with self.assertRaisesRegex(ValueError,"rank limit"):
                capture.validate_current_items([dict(current[0],maxRank=bad)], minimum=1)
        self.assertEqual(old["old"]["maxRank"], 7)

    async def test_rerun_of_saved_batch_stops_before_catalog_or_wait(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(capture, "SNAPSHOTS_DIR", tmp), \
                patch.dict(capture.os.environ, {"GITHUB_RUN_ID": "777"}), \
                patch.object(capture, "fetch_items", new_callable=AsyncMock) as fetch, \
                patch.object(capture.asyncio, "sleep", new_callable=AsyncMock) as sleep:
            Path(tmp, "2026-12-15.json").write_text(json.dumps({
                "date": "2026-12-15", "batches": [
                    {"items": {}, "time": "2026-12-15T09:12:00Z", "batch_id": "github:777"}]}))
            with self.assertRaisesRegex(ValueError, "already recorded"):
                await capture.main()
            fetch.assert_not_called()
            sleep.assert_not_called()

    now = 1800000000

    async def orders(self, reply, budget=1000, previous_limit=5):
        session = SimpleNamespace(get=lambda *a, **kw: reply)
        limiter = SimpleNamespace(wait=AsyncMock())
        throttle = SimpleNamespace(record=lambda _: None, jitter=lambda: 0)
        with patch.object(capture.time, "time", return_value=self.now), patch.object(capture.asyncio, "sleep", AsyncMock()):
            _, result = await capture.fetch_item(
                session, asyncio.Semaphore(1), limiter, {"id": "fixture-id", "slug": "sample"}, 5, throttle, self.now + budget, previous_limit,
            )
        return result

    async def test_empty_order_array_is_distinct_from_malformed_envelopes(self):
        self.assertEqual((await self.orders(Reply({"data": []})))["total"], 0)
        for response in ({}, {"data": None}, {"data": {}}, {"data": [None]}):
            with self.subTest(response=response):
                self.assertEqual(await self.orders(Reply(response)), "ERROR")

    async def test_item_id_is_contextual_and_a_conflicting_id_is_rejected(self):
        order = {"type": "sell", "platinum": 20, "rank": 5, "user": {"status": "online", "platform": "xbox", "crossplay": True}}
        self.assertEqual((await self.orders(Reply({"data": [order]})))["avg_max"]["avg"], 20)
        self.assertEqual(await self.orders(Reply({"data": [{**order, "itemId": "other"}]})), "ERROR")

    async def test_isolation_excludes_invalid_orders_from_every_metric(self):
        valid = {"type": "sell", "platinum": 20, "rank": 5, "user": {"status": "online"}}
        invalid = dict(valid, rank=7, platinum=1, user={"status": "offline"})
        rows = [valid, dict(valid, rank=0), dict(valid, type="buy")]
        expected = await self.orders(Reply({"data": rows}))
        for row in (invalid, dict(invalid, type="buy"), dict(valid, rank=7, visible=False),
                    dict(valid, rank=7, platinum=1), dict(valid, type="buy", rank=7, platinum=999)):
            with patch("builtins.print") as warning:
                result = await self.orders(Reply({"data": rows + [row]}))
            warning.assert_called_once()
            self.assertEqual(result, dict(expected, rank_excluded=1))
        for row in (dict(invalid, itemId="other"),
                    dict(invalid, rank=-1), dict(invalid, rank=True), dict(invalid, platinum=0)):
            self.assertEqual(await self.orders(Reply({"data": rows + [row]})), "ERROR")
        self.assertEqual(await self.orders(Reply({"data": [invalid]})), "ERROR")
        self.assertEqual(capture._trace[-1]["reason"], "rank_exceeds_catalog")
        capture._trace.clear()

    async def test_catalog_conflict_defers_to_next_pass_without_changing_the_rank(self):
        valid = dict(type="sell", platinum=20, rank=5, user={"status":"online"})
        stale = dict(valid, rank=7, platinum=1)
        capture._trace.clear()
        self.addCleanup(capture._trace.clear)
        with patch.object(capture, "MAX_RETRIES", 4):
            for kind in ("sell", "buy"):
                before = len(capture._trace)
                self.assertEqual(await self.orders(Reply({"data":[valid,dict(stale,type=kind)]}), previous_limit=6), "ERROR")
                self.assertEqual(len(capture._trace), before + 1)
                self.assertEqual(capture._trace[-1]["observed_rank"], 7)
        recovered = await self.orders(Reply({"data":[valid,dict(stale,user={"status":"offline"})]}))
        self.assertEqual((recovered["total"], recovered["avg"], recovered["avg_max"]["avg"]), (1,20,20))
        self.assertEqual(stale["rank"], 7)

    async def test_confirmed_isolation_requires_clean_same_side_and_full_response(self):
        good = dict(type="sell", platinum=25, rank=5, user={"status":"ingame"})
        bad = dict(good, rank=7)
        for rows in ([bad], [bad,good,dict(good,mod_rank=7)], [bad,dict(good,visible=False)], [bad,dict(good,rank=None)],
                     [bad,dict(good,type="buy")], [bad,good,bad], [bad,good,dict(good,itemId="wrong")],
                     [bad,good,dict(good,platinum=False)], [bad,dict(good,user={"status":"offline"})]):
            with self.subTest(rows=rows):
                self.assertEqual(await self.orders(Reply({"data":rows})), "ERROR")
        self.assertEqual(await self.orders(Reply({"data":[bad,good]}), previous_limit=None), "ERROR")
        with self.assertRaises(capture.RankOutlier):
            capture.order_rows({"data":[bad,dict(good,rank=0)]}, "x", 0, 0)
        capture._trace.clear()

    async def test_queue_binds_limit_by_id_and_keeps_real_failures(self):
        good = dict(type="sell", platinum=9, rank=5, user={"status":"online"})
        item = dict(slug="renamed",id="stable")
        items = [item,dict(slug="stable",id="new"),dict(slug="ok",id="other")]
        replies = iter([Reply({"data":[good,dict(good,rank=7)]}) for _ in range(2)] + [Reply({"data":[]})])
        results, failed = {}, set()
        capture._trace.clear()
        self.addCleanup(capture._trace.clear)
        with patch.object(capture.asyncio, "sleep", AsyncMock()):
            stopped = await capture.run_pass(
                SimpleNamespace(get=lambda *a,**kw:next(replies)), asyncio.Semaphore(1),
                SimpleNamespace(wait=AsyncMock()), items, {it["slug"]:5 for it in items},
                results, failed, 0, capture.Throttle(3), capture.time.time(), {"stable":5})
        self.assertFalse(stopped)
        self.assertEqual(failed, {"stable"})
        self.assertEqual(results["renamed"]["rank_excluded"], 1)
        self.assertEqual(results["ok"]["total"], 0)
        self.assertEqual(capture._trace[-1]["condition"], "unconfirmed_limit")

    async def test_railjack_sample_and_sanitized_isolation_streak(self):
        base = dict(type="sell", platinum=5, rank=0, user={"status":"online","name":"private-seller"})
        valid = [base]*6 + [dict(base, rank=5, platinum=12)]*8 + [dict(base,user={"status":"offline"})]*156
        rows = [dict(base,rank=7,platinum=1)] + valid
        result = await self.orders(Reply({"data":rows}))
        self.assertEqual(result, dict(await self.orders(Reply({"data":valid})), rank_excluded=1))
        self.assertEqual((result["total"],result["count"],result["avg_zero"]["count"],
                          result["avg_max"]["count"],result["avg_max"]["avg"]), (170,14,6,8,12))
        capture._trace.clear()
        with tempfile.TemporaryDirectory() as td, patch.object(capture,"SNAPSHOTS_DIR",td):
            Path(td,"2027-01-01.json").write_text(json.dumps({"date":"2027-01-01","batches":[
                {"time":"t","items":{"prior":result}}]*2}))
            report = capture.diagnose([dict(id="stable",slug="sample")], {"sample":result}, set(),
                                      {"prior":"stable"}, {"prior":"sample"}, False)
            self.assertEqual(report["severity"],"isolated")
            self.assertEqual(report["isolated"][0]["consecutive_at_least"],3)
            self.assertNotIn("private-seller",json.dumps(report))
            self.assertEqual(report["errors"],0)

    def test_widespread_conflict_preserves_unaffected_rows(self):
        items = [dict(id=str(i),slug=str(i)) for i in range(5)]
        results = {str(i):dict(rank_excluded=1) for i in range(4)}
        results["4"] = dict(avg=17)
        failed = set()
        capture._trace.clear()
        self.addCleanup(capture._trace.clear)
        capture.guard_rank_isolation(items[:3],results,failed)
        self.assertFalse(failed)
        capture.guard_rank_isolation(items,results,failed)
        self.assertEqual(failed,{"0","1","2","3"})
        self.assertEqual(results["4"],dict(avg=17))

    async def test_rank_diagnostics_explain_rejection_without_order_data(self):
        row = {"type": "sell", "platinum": 1, "rank": 7,
               "user": {"status": "online", "name": "private-seller"}}
        capture._trace.clear()
        self.addCleanup(capture._trace.clear)
        self.assertEqual(await self.orders(Reply({"data": [row]})), "ERROR")
        event = capture._trace[-1]
        self.assertEqual((event["condition"], event["observed_rank"], event["catalog_max"]),
                         ("active", 7, 5))
        with tempfile.TemporaryDirectory() as d, patch.object(capture, "SNAPSHOTS_DIR", d), \
                patch.dict(capture.os.environ, {"PRICE_DIAGNOSTICS": d+"/out.json",
                                               "GITHUB_STEP_SUMMARY": d+"/summary"}):
            capture.diagnose([{"slug":"sample","id":"fixture-id"}], {"sample":{"error":True}},
                             {"sample"}, {}, {}, False)
            summary = Path(d, "summary").read_text("utf8")
            self.assertIn("rank_exceeds_catalog", summary)
            self.assertIn("等级 7 / 目录上限 5", summary)
            self.assertNotIn("private-seller", summary + Path(d,"out.json").read_text())

    async def test_allowlisted_faults_keep_order_semantics(self):
        for response, reason in [(Reply(status=n), "http_"+str(n)) for n in (404,429,503,509)] + [
                (Reply({}), "invalid_payload"), (Reply({"data":[None]}), "invalid_payload"),
                (Reply({"data":[{"itemId":"private-other"}]}), "identity_conflict")]:
            capture._trace.clear()
            self.assertEqual(await self.orders(response), "ERROR")
            self.assertEqual(capture._trace[-1]["reason"], reason)
            self.assertNotIn("private-other", json.dumps(capture._trace))
        capture._trace.clear()
        await self.orders(Reply({"data":[]}))
        self.assertEqual(capture._trace, [])

    def test_streak_uses_only_proven_identity_and_does_not_write_history(self):
        with tempfile.TemporaryDirectory() as td, patch.object(capture, "SNAPSHOTS_DIR", td):
            path = Path(td, "2026-12-25.json")
            path.write_text(json.dumps({"date":path.stem, "batches":[
                {"time":"t","items":{"old":{"error":True}}}]*2}))
            original = path.read_bytes()
            item = {"slug":"new","id":"known"}
            capture._trace.clear()
            capture._failure(item,0,capture.time.monotonic(),None,None,TimeoutError("secret"))
            with patch.dict(capture.os.environ, {"PRICE_DIAGNOSTICS":td+"/out.json",
                                                "GITHUB_STEP_SUMMARY":td+"/summary"}):
                def check(owner, failures):
                    return capture.diagnose([item], {"new":{}}, failures,
                                            {"old":owner}, {"old":"new"}, False)
                self.assertEqual(check("known", {"new"})["affected"][0]["consecutive_at_least"],3)
                self.assertEqual(check("other", {"new"})["affected"][0]["consecutive_at_least"],1)
                self.assertEqual(check("known", set())["recovered_items"],1)
                self.assertNotIn("secret", Path(td,"out.json").read_text())
                self.assertEqual(path.read_bytes(),original)
            capture._trace.clear()

    async def test_catalog_retry_respects_seconds_and_http_date(self):
        for header in ("300", formatdate(self.now + 300, usegmt=True)):
            replies = iter([Reply(status=429, retry_after=header), Reply({"data": [{"id": "test"}]})])
            session = SimpleNamespace(get=lambda *a, **kw: next(replies))
            with (
                patch.object(capture.time, "time", return_value=self.now),
                patch.object(capture.random, "random", return_value=0),
                patch.object(capture.asyncio, "sleep", AsyncMock()) as delay,
            ):
                await capture.fetch_items(session)
                delay.assert_awaited_once_with(300)

    async def test_item_does_not_sleep_past_budget(self):
        self.assertEqual(await self.orders(Reply(status=429, retry_after="300"), budget=10), "ERROR_STOP")

    async def run_queue(self, replies, budget=10, retries=4, batch_size=50, retry=False):
        log = []
        clock = [self.now]
        async def sleep(seconds):
            clock[0] += seconds
        def request(url, **kw):
            log.append((url.rsplit("/", 1)[1], clock[0] - self.now))
            return next(replies)
        items = [{"slug": slug, "id": slug} for slug in ("a", "b", "c")]
        results, failed = {}, ({"a", "b", "c"} if retry else set())
        with (
            patch.object(capture.time, "time", side_effect=lambda: clock[0]),
            patch.object(capture.asyncio, "sleep", side_effect=sleep),
            patch.object(capture.random, "random", return_value=0),
            patch.object(capture, "MAX_RETRIES", retries),
            patch.object(capture, "BATCH_SIZE", batch_size),
            patch.object(capture, "RUN_TIME_BUDGET", budget),
        ):
            stopped = await capture.run_pass(
                SimpleNamespace(get=request), asyncio.Semaphore(1), SimpleNamespace(wait=AsyncMock()),
                items, {}, results, failed, int(retry), capture.Throttle(3), self.now,
            )
        return stopped, log, results, failed

    async def test_long_retry_after_halts_queue_and_keeps_only_observed_items(self):
        for status in (429, 509, 503):
            for header in ("300", formatdate(self.now + 300, usegmt=True)):
                for attempts in (1, 4):
                    with self.subTest(status=status, header=header, attempts=attempts):
                        stopped, log, results, failed = await self.run_queue(iter([
                            Reply({"data": []}), Reply(status=status, retry_after=header), Reply({"data": []})
                        ]), retries=attempts)
                        self.assertEqual(log, [("a", 0), ("b", 0)])
                        self.assertTrue(stopped)
                        self.assertEqual(set(results), {"a"})
                        self.assertEqual(failed, {"b"})
                        self.assertIsNone(results["a"]["avg"])

    async def test_retry_cut_short_preserves_failures_and_removes_recovered_item(self):
        stopped, log, results, failed = await self.run_queue(iter([
            Reply({"data": []}), Reply(status=429, retry_after="300")
        ]), retry=True)
        self.assertTrue(stopped)
        self.assertEqual(log, [("a", 0), ("b", 0)])
        self.assertEqual(set(results), {"a"})
        self.assertEqual(failed, {"b", "c"})

    async def test_no_remaining_budget_does_not_invent_failures(self):
        self.assertEqual(await self.run_queue(iter([]), budget=0), (True, [], {}, set()))
        self.assertEqual(await self.run_queue(iter([]), budget=0, retry=True),
                         (True, [], {}, {"a", "b", "c"}))

    async def test_honor_short_cooldown_before_retry_or_next_item(self):
        for attempts in (1, 4):
            with self.subTest(attempts=attempts):
                stopped, log, _, _ = await self.run_queue(iter([
                    Reply(status=503, retry_after="7"), *[Reply({"data": []}) for _ in range(3)]
                ]), retries=attempts)
                self.assertFalse(stopped)
                self.assertEqual(log[1], ("b" if attempts == 1 else "a", 7))

    async def test_batch_pause_precedes_the_next_request(self):
        stopped, log, _, _ = await self.run_queue(iter([Reply({"data": []}) for _ in range(3)]), batch_size=2)
        self.assertFalse(stopped)
        self.assertEqual(log[-1], ("c", capture.BATCH_PAUSE_MIN))

    async def test_catalog_rejects_unaffordable_delay_without_another_request(self):
        get = unittest.mock.Mock(return_value=Reply(status=429, retry_after="300"))
        with patch.object(capture.time, "time", return_value=self.now), self.assertRaises(TimeoutError):
            await capture.fetch_items(SimpleNamespace(get=get), self.now + 10)
        self.assertEqual(get.call_count, 1)


class PriceHistoryTests(unittest.TestCase):
    date = "2026-12-11"
    timestamp = "2026-12-11T05:00:00Z"
    entry = {"sample": {"avg": 16, "count": 1, "used": 1}}

    def test_no_valid_observations_must_not_create_a_new_snapshot(self):
        with tempfile.TemporaryDirectory() as folder, patch.multiple(
            capture, SNAPSHOTS_DIR=folder, DAILY_DIR=folder
        ):
            for items in ({}, {"failed": {"avg": None, "error": True}}):
                with self.assertRaisesRegex(ValueError, "no successful"):
                    capture.append_snapshot(self.date, items, self.timestamp, 2, len(items))
            self.assertFalse(list(Path(folder).iterdir()))

    def test_unreadable_or_malformed_snapshot_preserves_exact_bytes(self):
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.multiple(capture, SNAPSHOTS_DIR=folder, DAILY_DIR=Path(folder) / "daily"),
        ):
            target = Path(folder) / f"{self.date}.json"
            for prior in (b"invalid json", b'{"date":"2026-12-11","batches":null}'):
                target.write_bytes(prior)
                with self.assertRaises((RuntimeError, ValueError)):
                    capture.append_snapshot(self.date, self.entry, self.timestamp, 1, 0)
                self.assertEqual(target.read_bytes(), prior)

    def test_reused_run_identity_is_idempotent_but_conflicting_capture_is_rejected(self):
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.multiple(capture, SNAPSHOTS_DIR=folder, DAILY_DIR=Path(folder) / "daily"),
            patch.dict(capture.os.environ, {"GITHUB_RUN_ID": "987000"}),
        ):
            target = Path(folder) / f"{self.date}.json"
            capture.append_snapshot(self.date, self.entry, self.timestamp, 1, 0)
            original = target.read_bytes()
            capture.append_snapshot(self.date, self.entry, self.timestamp, 1, 0)
            self.assertEqual(target.read_bytes(), original)
            with self.assertRaises((RuntimeError, ValueError)):
                capture.append_snapshot(self.date, {"sample": {"avg": 20}}, self.timestamp, 1, 0)
            self.assertEqual(target.read_bytes(), original)

    def test_late_capture_does_not_append_to_a_closed_beijing_day(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            snapshots, daily = root / "snapshots", root / "daily"
            daily.mkdir()
            source = daily / f"{self.date}.json"
            source.write_bytes(b'{"fixture":"original aggregate"}')
            with patch.multiple(capture, SNAPSHOTS_DIR=snapshots, DAILY_DIR=daily):
                with self.assertRaisesRegex(ValueError, "existing daily aggregate"):
                    capture.append_snapshot(self.date, self.entry, self.timestamp, 1, 0)
            self.assertFalse(snapshots.exists())
            self.assertEqual(source.read_bytes(), b'{"fixture":"original aggregate"}')

    def test_rank_statistics_follow_their_own_samples_without_rewriting_history(self):
        with tempfile.TemporaryDirectory() as folder:
            snapshots, daily, series = (Path(folder) / name for name in ("snapshots", "daily", "series"))
            for path in (snapshots, daily, series):
                path.mkdir()
            batches = [{"items": {"sample": {
                "avg": avg, "avg_zero": {"avg": zero}, "avg_max": {"avg": maximum},
            }}} for avg, zero, maximum in [(2, 2, None), (3, None, 12), (7, 4, None)]]
            (snapshots / f"{self.date}.json").write_text(json.dumps({
                "date": self.date, "batches": batches,
            }), encoding="utf-8")
            history = series / "sample.json"
            old = {"d": "2025-01-01", "valid": 5, "avg": 3, "avg_zero": 2}
            history.write_text(json.dumps({"slug": "sample", "days": [old]}), encoding="utf-8")
            with patch.multiple(aggregate_daily, DAILY_DIR=daily, SNAPSHOTS_DIR=snapshots, SERIES_DIR=series):
                day, _ = aggregate_daily.aggregate_daily(self.date, series_metadata={})
                stored = json.loads(history.read_bytes())["days"]
                self.assertEqual(stored[0], old)
                row = stored[1]
                self.assertEqual((row["avg"], row["valid"]), (4, 3))
                self.assertEqual((row["avg_zero"], row["valid_zero"], row["std_zero"]), (3, 2, 1.41))
                self.assertEqual((row["avg_max"], row["valid_max"], row["std_max"]), (12, 1, None))
                original = (history.read_bytes(), Path(day).read_bytes())
                aggregate_daily.aggregate_daily(self.date, series_metadata={})
                self.assertEqual(original, (history.read_bytes(), Path(day).read_bytes()))

    def test_closed_day_conflicts_cannot_be_skipped_or_forced(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            day = root / f"{self.date}.json"
            points = root / "b.json"
            value = {"avg": 10, "samples": 3, "valid": 3, "std": 2, "avg_zero": {"avg": 9, "valid": 2, "std": 1}}
            closed = {"date": self.date, "items": {"a": value, "b": value}}
            point = {"d": self.date, "avg": 10, "valid": 3, "std": 2, "avg_zero": 9}
            with patch.multiple(aggregate_daily, DAILY_DIR=root, SERIES_DIR=root):
                for date, edit in [("2026-12-10", {}), (self.date, {"avg": 8}),
                                   (self.date, {"avg_zero": 7}), (self.date, {"valid_zero": 3}),
                                   (self.date, {"std_zero": 9}), (self.date, {"avg_max": 99})]:
                    day.write_text(json.dumps(dict(closed, date=date)), encoding="utf-8")
                    points.write_text(json.dumps({"slug": "b", "days": [{**point, **edit}]}), encoding="utf-8")
                    original = {p: p.read_bytes() for p in root.iterdir()}
                    with self.subTest(date=date, edit=edit), self.assertRaises(ValueError):
                        aggregate_daily.aggregate_daily(self.date, series_metadata={})
                    self.assertEqual(original, {p: p.read_bytes() for p in root.iterdir()})
                with self.assertRaisesRegex(ValueError, "closed"):
                    aggregate_daily.aggregate_daily(self.date, force=True)
                points.write_text(json.dumps({"slug": "b", "days": [point]}), encoding="utf-8")
                legacy = points.read_bytes()
                aggregate_daily.aggregate_daily(self.date, series_metadata={})
                self.assertEqual(points.read_bytes(), legacy)
                self.assertTrue((root / "a.json").is_file())

    def test_existing_daily_metrics_must_be_numeric_and_have_sample_support(self):
        base = {"avg": 12, "valid": 2, "samples": 3, "std": 1}
        with tempfile.TemporaryDirectory() as folder, patch.multiple(
            aggregate_daily, DAILY_DIR=folder, SERIES_DIR=folder,
        ):
            day = Path(folder) / f"{self.date}.json"
            for change in ({"avg": True}, {"avg": "12"}, {"valid": 4}, {"std": -1},
                           {"avg_max": {"avg": 5, "valid": 0}}, {"avg_zero": {"avg": 1, "valid": 1, "std": 5}}):
                prior = json.dumps({"date": self.date, "items": {"sample": {**base, **change}}}).encode()
                day.write_bytes(prior)
                with self.subTest(change=change), self.assertRaises(ValueError):
                    aggregate_daily.aggregate_daily(self.date, series_metadata={})
                self.assertEqual(day.read_bytes(), prior)
                self.assertFalse((Path(folder) / "sample.json").exists())

    def test_caustic_names_follow_id_and_refresh_series_without_repricing(self):
        self.assertEqual(len(capture._CAUSTIC_NAMES), 7)
        for item_id, (old, new, zh, current, *extra) in capture._CAUSTIC_NAMES.items():
            for name in (old, new):
                entry = {"id": item_id, "slug": "sample", "i18n": {"en": {"name": name}, "zh-hans": {"name": zh}}}
                meta = capture._item_meta(entry)
                self.assertEqual((meta["name"], meta["name_zh"]), (new, current))
                self.assertEqual(meta["search_aliases"], [old, zh, *extra])
                self.assertNotIn("search_aliases", capture._item_meta(dict(entry, id="different")))
                self.assertNotIn("search_aliases", capture._item_meta(dict(entry, i18n={"en":{"name":"Future Title"}})))
            with tempfile.TemporaryDirectory() as folder, patch.object(aggregate_daily, "SERIES_DIR", folder):
                path = Path(folder) / "sample.json"
                point = {"avg": 15, "valid": 2, "std": 1}
                history = [{"d": self.date, **point}]
                path.write_text(json.dumps({"slug":"sample","name":old,"name_zh":zh,"days":history}))
                plan = lambda: aggregate_daily.plan_series(self.date, {"sample":point}, {"sample":meta})
                aggregate_daily.replace_documents(plan())
                saved = json.loads(path.read_bytes())
                self.assertEqual((saved["name"], saved["name_zh"], saved["days"]), (new, current, history))
                self.assertEqual(plan(), {})

    def test_reviewed_catalogue_names_and_swapped_sensate_titles(self):
        self.assertEqual(len(capture._CATALOGUE_TITLES), 18)
        for item_id, (old, new, zh, current) in capture._CATALOGUE_TITLES.items():
            for en in (old, new):
                entry = {"id":item_id, "slug":"changed_slug", "i18n":{"en":{"name":en}, "zh-hans":{"name":zh}}}
                meta = capture._item_meta(entry)
                self.assertEqual((meta["name"], meta["name_zh"]), (new, current))
                self.assertNotIn("search_aliases", capture._item_meta(dict(entry, id="unrelated")))
                if new in ("Sensate Shell", "Sensate Rounds"):
                    self.assertEqual(meta["search_aliases"], [])
                else:
                    self.assertIn(zh, meta["search_aliases"])
                if old != new:
                    self.assertIn(old, meta["search_aliases"])

    def test_prefer_another_current_title_over_a_market_alias(self):
        records = {"a": {"name":"A", "search_aliases":["Old", "旧名", "别名"]},
                   "b": {"name":"OLD", "name_zh":"旧名"}}
        capture._remove_name_collisions(records)
        self.assertEqual(records["a"]["search_aliases"], ["别名"])

    def test_bad_later_series_is_detected_before_any_series_write(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            good, bad = root / "a.json", root / "b.json"
            good.write_text('{"slug":"a","days":[{"d":"2026-12-10","avg":8}]}', encoding="utf-8")
            bad.write_bytes(b"missing valid JSON")
            day = root / f"{self.date}.json"
            day.write_text(json.dumps({"date": self.date, "items": {
                slug: {"avg": avg, "samples": 1, "valid": 1, "std": None} for slug, avg in (("a", 9), ("b", 10))
            }}), encoding="utf-8")
            original = {p: p.read_bytes() for p in (good, bad)}
            with patch.multiple(aggregate_daily, DAILY_DIR=folder, SERIES_DIR=folder):
                with self.assertRaises(json.JSONDecodeError):
                    aggregate_daily.append_series(self.date, {})
            self.assertEqual({p: p.read_bytes() for p in original}, original)

    def test_retired_slug_reuse_requires_the_proven_owner(self):
        name = "praghasa_throne_room_scene"
        known = "6214e890e3c4660048a8b981"
        metadata = {name: {"wm_deleted": True}}
        with self.assertRaisesRegex(ValueError, "retired"):
            build_slug_renames(metadata, {}, [{"slug": name, "id": "different"}], minimum=1)
        self.assertEqual(build_slug_renames(metadata, {}, [{"slug": name, "id": known}], minimum=1), {})
        with self.assertRaisesRegex(ValueError, "retired"):
            build_slug_renames({"unknown": {"wm_deleted": True}}, {}, [{"slug": "unknown", "id": known}], minimum=1)

    def test_history_without_catalog_proof_cannot_be_adopted_by_a_reused_slug(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            history = root / "daily/2026-12-10.json"
            history.parent.mkdir()
            prior = b'{"items":{"orphan_slug":{"avg":20}}}'
            history.write_bytes(prior)
            candidate = [{"id": "unrelated", "slug": "orphan_slug"}]
            with self.assertRaisesRegex(ValueError, "unknown owner"):
                validate_new_slug_history(root, {}, {}, candidate)
            self.assertEqual(history.read_bytes(), prior)
            validate_new_slug_history(root, {}, {"orphan_slug": "unrelated"}, candidate)
