import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from snapshot_schedule_guard import (
    latest_fully_published_run,
    select_latest_fully_published_run,
    should_run_capture,
)


NOW = datetime(2026, 9, 30, 10, 0, tzinfo=timezone.utc)
WINDOW = timedelta(minutes=90)


def successful_run(completed_at):
    return {"conclusion": "success", "updated_at": completed_at}


class SnapshotScheduleGuardTests(unittest.TestCase):
    def test_manual_dispatch_always_bypasses_freshness_gate(self):
        run, _ = should_run_capture("workflow_dispatch", None, NOW, WINDOW)
        self.assertTrue(run)

    def test_flagged_cloudflare_dispatch_uses_freshness_gate(self):
        previous = successful_run("2026-09-30T09:30:00Z")
        run, _ = should_run_capture("workflow_dispatch", previous, NOW, WINDOW, "true")
        self.assertFalse(run)

    def test_no_completed_success_allows_capture(self):
        run, _ = should_run_capture("schedule", None, NOW, WINDOW)
        self.assertTrue(run)

    def test_recent_success_skips_scheduled_capture(self):
        previous = successful_run("2026-09-30T09:30:00Z")
        run, _ = should_run_capture("schedule", previous, NOW, WINDOW)
        self.assertFalse(run)

    def test_age_at_threshold_allows_capture(self):
        previous = successful_run("2026-09-30T08:30:00Z")
        run, _ = should_run_capture("schedule", previous, NOW, WINDOW)
        self.assertTrue(run)

    def test_failed_previous_run_allows_retry(self):
        previous = {"conclusion": "failure", "updated_at": "2026-09-30T09:59:00Z"}
        run, _ = should_run_capture("schedule", previous, NOW, WINDOW)
        self.assertTrue(run)

    def test_invalid_or_future_timestamp_leaves_capture_unapproved(self):
        invalid = successful_run("not-a-timestamp")
        future = successful_run("2026-09-30T10:10:00Z")
        for unexpected in (invalid, future, successful_run(None)):
            with self.subTest(unexpected=unexpected), self.assertRaises(ValueError):
                should_run_capture("schedule", unexpected, NOW, WINDOW)

    def test_intentional_freshness_skip_does_not_reset_publication_age(self):
        skipped = {"id": 2, "conclusion": "success", "updated_at": "2026-09-30T09:55:00Z"}
        published = {"id": 1, "conclusion": "success", "updated_at": "2026-09-30T08:20:00Z"}
        jobs = {
            2: [
                {"name": "schedule_guard", "conclusion": "success"},
                {"name": "fetch", "conclusion": "skipped", "steps": []},
            ],
            1: [
                {
                    "name": "fetch",
                    "conclusion": "success",
                    "steps": [
                        {"name": name, "conclusion": "success"}
                        for name in (
                            "抓取全量快照",
                            "提交并推送",
                            "Verify and publish price raw release pointer",
                        )
                    ],
                }
            ],
        }
        result = select_latest_fully_published_run(
            [skipped, published], lambda run: jobs[run["id"]]
        )
        self.assertEqual(result, published)

    def test_latest_failed_run_does_not_fall_back_to_an_older_success(self):
        failed = {"id": 2, "conclusion": "failure"}
        published = {"id": 1, "conclusion": "success"}
        jobs = {
            2: [{"name": "fetch", "conclusion": "failure", "steps": []}],
            1: [{"name": "fetch", "conclusion": "success", "steps": []}],
        }
        with self.assertRaises(ValueError):
            select_latest_fully_published_run([failed, published], lambda run: jobs[run["id"]])

    def test_only_verified_partial_publications_keep_the_cooldown(self):
        failed = {"conclusion": "failure", "updated_at": "2026-09-30T09:55:00Z"}
        steps = [{"name": name, "conclusion": "success"} for name in (
            "抓取全量快照", "Verify Price capture coverage", "提交并推送",
            "Verify and publish price raw release pointer")]
        steps.append({"name": "Report incomplete Price capture", "conclusion": "failure"})
        jobs = [{"name": "fetch", "conclusion": "failure", "steps": steps}]
        result = select_latest_fully_published_run([failed], lambda run: jobs)
        self.assertEqual(result["conclusion"], "failure")
        self.assertFalse(should_run_capture("workflow_dispatch", result, NOW, WINDOW, True)[0])
        self.assertTrue(should_run_capture("schedule", result, NOW + WINDOW, WINDOW)[0])
        for step in steps:
            with self.subTest(step=step["name"]), patch.dict(step, {"conclusion": "skipped"}):
                with self.assertRaises(ValueError):
                    select_latest_fully_published_run([failed], lambda run: jobs)

    def test_failed_attempt_requires_proof_before_retry(self):
        steps = [{"name": n, "conclusion": "skipped"} for n in (
            "抓取全量快照", "Verify Price capture coverage", "提交并推送",
            "仅发布已提交数据", "Verify and publish price raw release pointer")]
        steps[0]["conclusion"] = "failure"
        def select(rows):
            return select_latest_fully_published_run([{"conclusion":"failure"}],
                lambda _: [{"name":"fetch", "conclusion":"failure", "steps":rows}])
        self.assertIsNone(select(steps))
        for rows in (None, [], steps[:-1], steps+steps):
            with self.assertRaises(ValueError):
                select(rows)
        for state in ("success", "failure", "cancelled"):
            steps[2]["conclusion"] = state
            with self.assertRaises(ValueError):
                select(steps)

    def test_guard_failure_does_not_hide_a_previous_uncertain_commit(self):
        runs = [{"id": 2, "conclusion":"failure"}, {"id": 1, "conclusion":"failure"}]
        jobs = {2: [{"name":"schedule_guard","conclusion":"failure"},
                    {"name":"fetch","conclusion":"skipped"}],
                1: [{"name":"fetch","conclusion":"failure","steps":[]}]}
        with self.assertRaises(ValueError):
            select_latest_fully_published_run(runs, lambda r: jobs[r["id"]])
        with self.assertRaises(ValueError):
            select_latest_fully_published_run(runs[:1]*10, lambda r: jobs[r["id"]])

    def test_successful_publish_existing_run_counts_as_a_publication(self):
        run = {"id": 3, "conclusion": "success", "updated_at": "2026-09-30T09:40:00Z"}
        jobs = {
            3: [
                {
                    "name": "fetch",
                    "conclusion": "success",
                    "steps": [
                        {"name": "仅发布已提交数据", "conclusion": "success"},
                        {"name": "Verify and publish price raw release pointer", "conclusion": "success"},
                    ],
                }
            ]
        }
        result = select_latest_fully_published_run([run], lambda item: jobs[item["id"]])
        self.assertEqual(result, run)

    @patch("snapshot_schedule_guard.api_json")
    def test_jobs_are_read_from_the_run_jobs_endpoint(self, api_json):
        run = {"id": 321, "run_attempt": 2, "conclusion": "success", "updated_at": "2026-09-30T08:20:00Z"}
        steps = [
            {"name": name, "conclusion": "success"}
            for name in ("抓取全量快照", "提交并推送", "Verify and publish price raw release pointer")
        ]
        api_json.side_effect = [
            {"workflow_runs": [run]},
            {"total_count": 1, "jobs": [{"name": "fetch", "conclusion": "success", "steps": steps}]},
        ]
        result = latest_fully_published_run("AdminRoc/Ws-Web-price-data", "https://api.github.com", "dummy")
        self.assertEqual(result, run)
        self.assertEqual(
            api_json.call_args_list[1].args[0],
            "https://api.github.com/repos/AdminRoc/Ws-Web-price-data/actions/runs/321/attempts/2/jobs?per_page=100",
        )


    @patch("snapshot_schedule_guard.api_json")
    def test_malformed_history_differs_from_a_verified_empty_history(self, api_json):
        for response in ({}, {"workflow_runs": None}, {"workflow_runs": [None]}):
            with self.subTest(response=response), self.assertRaisesRegex(ValueError, "workflow-run list"):
                api_json.return_value = response
                latest_fully_published_run("AdminRoc/Ws-Web-price-data", "https://api.github.com", "dummy")
        api_json.return_value = {"workflow_runs": []}
        self.assertIsNone(latest_fully_published_run("AdminRoc/Ws-Web-price-data", "https://api.github.com", "dummy"))

    @patch("snapshot_schedule_guard.api_json")
    def test_completed_success_without_a_valid_job_list_is_unknown(self, api_json):
        history = {"workflow_runs": [{"id": 321, "run_attempt": 2, "conclusion": "success"}]}
        for response in ({}, {"jobs": []}, {"jobs": [None]}):
            with self.subTest(response=response), self.assertRaises(ValueError):
                api_json.side_effect = [history, response]
                latest_fully_published_run("AdminRoc/Ws-Web-price-data", "https://api.github.com", "dummy")


if __name__ == "__main__":
    unittest.main()
