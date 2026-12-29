import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import aggregate_daily as table


def quote(value, zero=None, maximum=None):
    row = {"avg": value, "samples": 1, "valid": 1}
    for key, price in (("avg_zero", zero), ("avg_max", maximum)):
        if price is not None:
            row[key] = {"avg": price, "valid": 1}
    return row


class TableCalendar(unittest.TestCase):
    def bundle(self, day, history, current, *, snapshot_day=None):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "daily").mkdir()
            for key, value in history.items():
                doc = {"date": key, "items": value} if isinstance(value, dict) else value
                (root / "daily" / f"{key}.json").write_text(json.dumps(doc), encoding="utf-8")
            snap = {"date": snapshot_day or day, "batches": [{"items": current}]}
            (root / f"{day}.json").write_text(json.dumps(snap), encoding="utf-8")
            out = root / "bundle.json"
            with patch.multiple(table, DAILY_DIR=str(root / "daily"), SNAPSHOTS_DIR=folder,
                                TABLE_OUT=str(out)):
                result = table.build_table_bundle({"mod": {"maxRank": 5}, "part": {}}, day)
            self.assertEqual(result, json.loads(out.read_bytes()))
            return result["items"]

    def test_gap_in_only_one_rank_and_a_missing_item(self):
        got = self.bundle("2026-12-29", {
            "2026-12-26": {"mod": quote(9, 4, 50), "part": quote(32.5)},
            "2026-12-28": {"mod": quote(10, 6)},
        }, {"mod": quote(12, 5, 15), "part": quote(3)})
        mod = got["mod"]
        self.assertEqual(mod["today_chg"], .2)
        self.assertEqual(mod["rank_mas"]["0"]["today_chg"], -.1667)
        self.assertEqual(mod["rank_mas"]["0"]["last_avg_day"], "2026-12-28")
        for detail, previous in ((mod["rank_mas"]["max"], 50), (got["part"], 32.5)):
            self.assertEqual(detail["last_avg"], previous)
            self.assertEqual(detail["last_avg_day"], "2026-12-26")
            self.assertIsNone(detail["today_chg"])

    def test_no_yesterday_file_or_no_history(self):
        for h in ({}, {"2026-12-30": {"part": quote(9)}}):
            got = self.bundle("2027-01-01", h, {"part": quote(12)})["part"]
            self.assertIsNone(got["today_chg"])
            self.assertEqual(got["last_avg_day"], "2026-12-30" if h else None)
            self.assertEqual(got["last_avg"], 9 if h else None)

    def test_calendar_boundaries_zero_change_and_missing_today(self):
        for day, previous in [("2027-01-01", "2026-12-31"), ("2024-03-01", "2024-02-29")]:
            items = self.bundle(day, {previous: {"mod": quote(2, 1, 3), "part": quote(7)}},
                                {"mod": quote(2, 1)})
            self.assertEqual(items["mod"]["today_chg"], 0)
            self.assertEqual(items["mod"]["rank_mas"]["0"]["today_chg"], 0)
            self.assertIsNone(items["mod"]["rank_mas"]["max"]["today_chg"])
            self.assertIsNone(items["part"]["today_chg"])

    def test_mixed_day_and_damaged_denominator_fail_before_publication(self):
        day = "2026-12-29"
        for h in ({"2026-12-30": {}}, {day: {}}, {"2026-12-28": None},
                  {"2026-12-28": {"part": quote(0)}},
                  {"2026-12-28": {"mod": {**quote(9), "avg_zero": {"avg": 5, "valid": 0}}}}):
            with self.assertRaises(ValueError):
                self.bundle(day, h, {"part": quote(2)})
        with self.assertRaises(ValueError):
            self.bundle(day, {}, {"part": quote(2)}, snapshot_day="2026-12-28")
