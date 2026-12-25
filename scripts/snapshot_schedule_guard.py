"""Gate scheduled price captures on the last fully published run."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from urllib.request import Request

from github_read import bounded_read, json_once, monotonic_deadline


WORKFLOW_FILE = "fetch-snapshots.yml"
REQUIRED_STEPS = {
    "抓取全量快照",
    "提交并推送",
    "Verify and publish price raw release pointer",
}
PUBLISH_EXISTING_STEPS = {
    "仅发布已提交数据",
    "Verify and publish price raw release pointer",
}


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return parsed.astimezone(timezone.utc)


def should_run_capture(
    event_name: str,
    latest_run: dict | None,
    now: datetime,
    min_age: timedelta,
    cf_schedule_fallback: bool | str = False,
) -> tuple[bool, str]:
    fallback_enabled = cf_schedule_fallback is True or str(cf_schedule_fallback).strip().lower() == "true"
    if event_name != "schedule" and not fallback_enabled:
        return True, f"{event_name} run: freshness gate does not suppress manual dispatches"
    if latest_run is None:
        return True, "no completed workflow run found; allow scheduled capture"
    if latest_run.get("conclusion") != "success" and not latest_run.get("partial_publication"):
        return True, "latest completed workflow run was not successful; allow retry"

    completed_at = latest_run.get("updated_at") or latest_run.get("completed_at")
    if not isinstance(completed_at, str):
        raise ValueError("latest successful run has no completion timestamp")
    age = now.astimezone(timezone.utc) - parse_utc(completed_at)
    if age < -timedelta(minutes=5):
        raise ValueError("latest completion timestamp is unexpectedly in the future")
    label = "published partial capture" if latest_run.get("partial_publication") else "fully published run"
    if age < min_age:
        return False, f"last {label} is only {int(age.total_seconds() // 60)} minutes old"
    return True, f"last {label} is at least {int(min_age.total_seconds() // 60)} minutes old"


def api_json(url: str, token: str, deadline: float, stage: str) -> dict:
    request = Request(
        url,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "Ws-Web-price-data-schedule-guard",
        },
    )
    return bounded_read(lambda seconds: json_once(request, seconds), stage, deadline)


def select_latest_fully_published_run(runs: list[dict], jobs_for_run) -> dict | None:
    for run in runs:
        jobs = jobs_for_run(run)
        producers = [job for job in jobs if job.get("name") == "fetch"]
        if not jobs and run.get("conclusion") == "cancelled":
            continue
        if len(producers) != 1:
            raise ValueError("Price workflow producer job is missing or ambiguous")
        producer = producers[0]
        if producer.get("conclusion") == "skipped":
            guard = next((job for job in jobs if job.get("name") == "schedule_guard"), None)
            if guard and guard.get("conclusion") in ("success", "failure"):
                # A guard that blocked or failed never produced data. Inspect the prior attempt.
                continue
        # A verified release can contain partial history. Keep its cooldown without
        # turning the failed coverage verdict into a successful capture.
        if run.get("conclusion") == "failure" and producer.get("conclusion") == "failure":
            steps = producer.get("steps", [])
            if not isinstance(steps, list) or any(not isinstance(s, dict) for s in steps):
                raise ValueError("Invalid steps for failed Price workflow")
            if not steps or len({s.get("name") for s in steps}) != len(steps):
                raise ValueError("Missing or ambiguous Price workflow steps")
            passed = {s.get("name") for s in steps if s.get("conclusion") == "success"}
            failed = [s.get("name") for s in steps if s.get("conclusion") == "failure"]
            if (failed == ["Report incomplete Price capture"]
                    and (REQUIRED_STEPS | {"Verify Price capture coverage"}) <= passed):
                return {**run, "partial_publication": True}
            # A skipped push is positive evidence only in a full failed attempt.
            by_name = {s["name"]: s.get("conclusion") for s in steps if s.get("name")}
            if (failed and len(by_name) == len(steps)
                    and (REQUIRED_STEPS | PUBLISH_EXISTING_STEPS | {"Verify Price capture coverage"}) <= by_name.keys()
                    and by_name["提交并推送"] == by_name["仅发布已提交数据"]
                    == by_name["Verify and publish price raw release pointer"] == "skipped"
                    and by_name["抓取全量快照"] in {"failure", "success", "skipped"}):
                return None
            raise ValueError("Price publication uncertain: reconcile committed batch and active pointer; "
                             "use publish_existing for a verified unpublished commit, never replay capture")
        if run.get("conclusion") != "success":
            raise ValueError("Price producer interrupted; verify committed batch and active pointer")
        steps = producer.get("steps")
        if producer.get("conclusion") != "success" or not isinstance(steps, list) or any(
            not isinstance(step, dict) for step in steps
        ):
            raise ValueError("Price workflow publication evidence is incomplete")
        successful_steps = {
            step.get("name")
            for step in steps
            if step.get("conclusion") == "success"
        }
        if (REQUIRED_STEPS.issubset(successful_steps)
                or PUBLISH_EXISTING_STEPS.issubset(successful_steps)):
            return run
        raise ValueError("Price workflow success is missing producer or publisher steps")
    if len(runs) >= 10:
        raise ValueError("No decisive publication evidence in the last ten attempts")
    return None


def latest_fully_published_run(repository: str, api_url: str, token: str) -> dict | None:
    deadline = monotonic_deadline(100)
    base = f"{api_url.rstrip('/')}/repos/{repository}/actions"
    document = api_json(
        f"{base}/workflows/{WORKFLOW_FILE}/runs?status=completed&per_page=10",
        token, deadline, "Price history",
    )
    runs = document.get("workflow_runs") if isinstance(document, dict) else None
    if not isinstance(runs, list) or any(not isinstance(run, dict) for run in runs):
        raise ValueError("GitHub Actions returned an invalid Price workflow-run list")

    def jobs_for_run(run):
        run_id, attempt = run.get("id"), run.get("run_attempt")
        if type(run_id) is not int or type(attempt) is not int or min(run_id, attempt) < 1:
            raise ValueError("Price history has an invalid run ID or attempt")
        response = api_json(
            f"{base}/runs/{run_id}/attempts/{attempt}/jobs?per_page=100",
            token, deadline, "Price attempt jobs",
        )
        jobs = response.get("jobs") if isinstance(response, dict) else None
        if not isinstance(jobs, list) or any(not isinstance(job, dict) for job in jobs):
            raise ValueError("GitHub Actions returned an invalid Price job list")
        if response.get("total_count") != len(jobs):
            raise ValueError("Incomplete job history")
        return jobs

    return select_latest_fully_published_run(runs, jobs_for_run)


def main() -> int:
    # GitHub recorded this run as queued without creating any jobs. Fence it
    # before the manual dispatch bypass in case GitHub starts it later.
    if os.environ.get("GITHUB_RUN_ID") == "47899833251":
        print("run_capture=false (quarantined GitHub Actions run 47899833251)")
        return write_output(False)

    event_name = os.environ.get("EVENT_NAME", "")
    fallback_input = os.environ.get("CF_SCHEDULE_FALLBACK", "false")
    fallback_enabled = fallback_input.strip().lower() == "true"
    if event_name != "schedule" and not fallback_enabled:
        print(f"run_capture=true ({event_name or 'unknown'} run bypasses schedule gate)")
        return write_output(True)

    token = os.environ.get("GH_TOKEN", "")
    repository = os.environ.get("GITHUB_REPOSITORY", "")
    api_url = os.environ.get("GITHUB_API_URL", "https://api.github.com")
    if not token or not repository:
        print("::error::Schedule freshness gate is missing GitHub API configuration")
        return 1

    try:
        min_age = timedelta(minutes=int(os.environ.get("MIN_AGE_MINUTES", "90")))
        if min_age <= timedelta(0):
            raise ValueError("MIN_AGE_MINUTES must be positive")
        latest = latest_fully_published_run(repository, api_url, token)
        run_capture, reason = should_run_capture(
            event_name, latest, datetime.now(timezone.utc), min_age, fallback_input
        )
    except RuntimeError as error:
        print(f"::error::Could not verify the last published snapshot ({error})")
        return 1
    except (OSError, ValueError, KeyError, OverflowError) as error:
        print(f"::error::Could not verify the last published snapshot ({type(error).__name__}). "
              "Check run steps, committed batch and active pointer. If committed but not live, "
              "verify the commit and use publish_existing. Do not replay the capture.")
        return 1
    print(f"run_capture={str(run_capture).lower()} ({reason})")
    if not run_capture:
        summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary_path:
            with open(summary_path, "a", encoding="utf-8") as summary:
                summary.write(f"### Scheduled Price-data run skipped\n\n{reason}.\n")
    return write_output(run_capture)


def write_output(run_capture: bool) -> int:
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        print("::error::GITHUB_OUTPUT is not set")
        return 1
    with open(output_path, "a", encoding="utf-8") as output:
        output.write(f"run_capture={str(run_capture).lower()}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
