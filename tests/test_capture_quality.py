"""Offline checks for the outcome of a Price capture, separate from publication."""
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from capture_quality import inspect_capture


class CaptureQualityTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "meta").mkdir()
        (self.root / "snapshots").mkdir()
        self.stamp = "2026-12-15T17:58:21Z"
        self.previous = "2026-12-15T09:26:48Z"
        self.rows = {slug: {"avg": None, "count": 0, "used": 0, "total": 0}
                     for slug in ("a", "b")}
        self.write("meta/items", {"items": {"a": {}, "b": {}, "c": {"wm_deleted": True}}})
        self.write("meta/wm-identities", {"items": {"a": "one", "b": "two"},
                   "source": "warframe.market/v2/items", "schema_version": 1})

    def write(self, path, doc):
        raw = json.dumps({"data_revision": "42", **doc}).encode()
        (self.root / (path + ".json")).write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def stage(self, *, baseline=None, errors=0, **overrides):
        batch = dict(items=self.rows, planned_items=2, captured_items=len(self.rows),
                     time=self.stamp, error_items=errors)
        digest = hashlib.sha256(json.dumps(batch, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        batch.update({"batch_id": "github:42", "sample_sha256": digest, **overrides})
        digest = self.write("snapshots/2026-12-16", {
            "date": "2026-12-16", "generated": self.stamp, "batches": [batch]})
        self.write("meta/latest", {"today": "2026-12-16", "last_snapshot": self.stamp,
                   "snapshot_batches_today": 1, "snapshot_generation": digest})
        self.write("meta/item-averages", {"source": {"captured_at": baseline or self.stamp}})

    def test_empty_orders_are_successes_and_retired_items_are_excluded(self):
        self.stage()
        report = inspect_capture(self.root, "42")
        self.assertTrue(report.complete)
        self.assertEqual(report.successful, 2)

    def test_missing_or_error_is_not_full_even_when_all_rows_are_present(self):
        self.rows.pop("b")
        self.stage(baseline=self.previous)
        missing = inspect_capture(self.root, "42")
        self.assertFalse(missing.complete)
        self.assertEqual((missing.successful, missing.missing, missing.errors), (1, 1, 0))
        self.rows["b"] = dict(avg=None, count=0, used=0, error=True, special=True)
        self.stage(baseline=self.previous, errors=1)
        partial = inspect_capture(self.root, "42")
        self.assertFalse(partial.complete)
        self.assertEqual((partial.successful, partial.missing, partial.errors), (1, 0, 1))

    def test_isolated_coverage_is_complete_only_with_valid_evidence(self):
        self.write("meta/items", {"items": {"a": {"maxRank":5}, "b": {}}})
        metric = dict(avg=7,count=1,used=1)
        self.rows["a"] = dict(metric, total=1, max_rank=5, avg_max=metric,
                              avg_zero=dict(avg=None,count=0,used=0), rank_excluded=2)
        self.stage()
        report = inspect_capture(self.root,"42")
        self.assertTrue(report.complete)
        self.assertEqual((report.isolated_items,report.excluded_orders),(1,2))
        for bad in (True,0,-1,None,"2",1.5):
            self.rows["a"]["rank_excluded"] = bad
            self.stage()
            with self.assertRaises(ValueError):
                inspect_capture(self.root,"42")

    def test_inconsistent_evidence_stops_before_publication(self):
        for override in (dict(batch_id="github:41"), dict(sample_sha256="0"*64),
                         dict(planned_items=1), dict(captured_items=1), dict(errors=1),
                         dict(baseline=self.previous)):
            with self.subTest(override=override), self.assertRaises(ValueError):
                self.stage(**override)
                inspect_capture(self.root, "42")
        self.stage()
        with self.assertRaises(ValueError):
            inspect_capture(self.root, "43")
        with (self.root / "snapshots/2026-12-16.json").open("ab") as snapshot:
            snapshot.write(b" ")
        with self.assertRaises(ValueError):
            inspect_capture(self.root, "42")

    def test_wrong_slug_invalid_row_zero_success_or_partial_as_baseline_is_fatal(self):
        for rows in ({"c": self.rows["a"]}, {"a": {}}, {}, {"a": self.rows["a"]}):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.rows = rows
                self.stage()
                inspect_capture(self.root, "42")
