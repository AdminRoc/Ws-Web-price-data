#!/usr/bin/env python3
"""Build a consumer-facing average map from a complete WM order snapshot.

The map is an immutable Price-data release artifact. Partial/failed captures do
not replace the previous map and do not block publication of accumulated data.
"""
import argparse
import json
import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
OUTPUT = DATA / "meta" / "item-averages.json"
STALE_FALLBACK_HOURS = 8
TZ_CN = timezone(timedelta(hours=8))


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def parse_time(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def valid_metric(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def validate_row(slug, row, max_rank):
    if not isinstance(row, dict) or row.get("error"):
        return False
    if "avg" not in row or (row["avg"] is not None and not valid_metric(row["avg"])):
        return False
    if not valid_metric(row.get("count")) or not valid_metric(row.get("used")):
        return False
    if row["used"] > row["count"]:
        return False
    if not valid_metric(row.get("total")):
        return False
    if "rank_excluded" in row:
        excluded = row["rank_excluded"]
        if (not valid_metric(excluded) or not excluded or max_rank <= 0
                or not row["total"] or row["count"] > row["total"]):
            return False
    for key in ("avg_zero", "avg_max"):
        metric = row.get(key)
        if metric is not None:
            if not isinstance(metric, dict):
                return False
            if metric.get("avg") is not None and not valid_metric(metric["avg"]):
                return False
            if not valid_metric(metric.get("count")) or not valid_metric(metric.get("used")):
                return False
            if metric["used"] > metric["count"]:
                return False
    if max_rank > 0:
        if not isinstance(row.get("avg_zero"), dict) or not isinstance(row.get("avg_max"), dict):
            return False
        if row.get("max_rank") != max_rank:
            return False
    return True


def expected_live_items(items_doc):
    items = items_doc.get("items") if isinstance(items_doc, dict) else None
    if not isinstance(items, dict) or not items:
        raise ValueError("price item catalog is missing or empty")
    live = {}
    for slug, item in items.items():
        if not isinstance(slug, str) or not slug or not isinstance(item, dict):
            raise ValueError("price item catalog has an invalid slug entry")
        if item.get("wm_deleted") is True:
            continue
        max_rank = item.get("maxRank", 0)
        if not valid_metric(max_rank):
            raise ValueError("price item catalog has invalid maxRank for " + slug)
        live[slug] = max_rank
    if not live:
        raise ValueError("price item catalog contains no live items")
    return live


def complete_rows(batch, live):
    rows = batch.get("items")
    if not isinstance(rows, dict) or rows.keys() != live.keys():
        return None
    counts = {"planned_items": len(live), "captured_items": len(live), "error_items": 0}
    if any(type(batch.get(key)) is not int or batch[key] != value for key, value in counts.items()):
        return None
    if not all(validate_row(slug, rows[slug], rank) for slug, rank in live.items()):
        return None
    return rows


def read_pinned_json(revision, path):
    # Resolve relative to this checkout, never the caller's working directory.
    raw = subprocess.check_output(
        ["git", "--no-replace-objects", "-C", str(ROOT), "show", f"{revision}:data/{path}"],
        stderr=subprocess.DEVNULL,
        env={**os.environ, "GIT_NO_LAZY_FETCH": "1"},
    )
    return json.loads(raw)


def live_identities(document, live):
    if (not isinstance(document, dict) or document.get("schema_version") != 1 or
            document.get("source") != "warframe.market/v2/items"):
        raise ValueError("invalid WM identity sidecar")
    ids = document.get("items")
    if (not isinstance(ids, dict) or ids.keys() != live.keys() or
            any(not isinstance(value, str) or not value.strip() for value in ids.values()) or
            len(set(ids.values())) != len(ids)):
        raise ValueError("WM identity sidecar does not match the live catalog")
    return ids


def previous_additive_history(revision, items_doc, live, captured_at):
    """Use only the prior pinned raw capture across a proven additive catalog change."""
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        return None

    try:
        previous_items = read_pinned_json(revision, "meta/items.json")
        previous_live = expected_live_items(previous_items)
        if not previous_live.keys() < live.keys() or any(
            previous_items["items"][slug].get("maxRank") != rank or
            items_doc["items"][slug].get("maxRank") != rank
            for slug, rank in previous_live.items()
        ):
            return None

        latest = read_pinned_json(revision, "meta/latest.json")
        if not isinstance(latest, dict):
            return None
        day = latest.get("today")
        data_revision = latest.get("data_revision")
        previous_time = parse_time(latest.get("last_snapshot"))
        if (previous_time is None or day != previous_time.astimezone(TZ_CN).date().isoformat() or
                not isinstance(data_revision, str) or not data_revision or
                data_revision != previous_items.get("data_revision")):
            return None
        if not timedelta(0) < captured_at - previous_time <= timedelta(hours=STALE_FALLBACK_HOURS):
            return None

        old_ids = live_identities(read_pinned_json(revision, "meta/wm-identities.json"), previous_live)
        new_ids = live_identities(read_json(DATA / "meta" / "wm-identities.json"), live)
        if any(new_ids[slug] != stable_id for slug, stable_id in old_ids.items()):
            return None

        snapshot = read_pinned_json(revision, f"snapshots/{day}.json")
        if (not isinstance(snapshot, dict) or snapshot.get("date") != day or
                snapshot.get("data_revision") != data_revision or
                not isinstance(snapshot.get("batches"), list)):
            return None
        matches = [batch for batch in snapshot["batches"]
                   if isinstance(batch, dict) and parse_time(batch.get("time")) == previous_time]
        rows = complete_rows(matches[0], previous_live) if len(matches) == 1 else None
        if rows is None or any(
            "stale" in metric or "stale_capture_at" in metric
            for row in rows.values() for metric in (row, row.get("avg_zero"), row.get("avg_max"))
            if isinstance(metric, dict)
        ):
            return None
        return previous_time, rows
    except (OSError, subprocess.CalledProcessError, ValueError, OverflowError):
        print("Previous Price dataset could not be verified; keeping existing fallback behavior.")
        return None


def complete_candidates(live, latest):
    snapshots = DATA / "snapshots"
    latest_time = parse_time(latest.get("last_snapshot"))
    candidates = []
    for path in snapshots.glob("*.json"):
        snapshot = read_json(path)
        batches = snapshot.get("batches") if isinstance(snapshot, dict) else None
        if not isinstance(batches, list):
            continue
        for batch in batches:
            if not isinstance(batch, dict):
                continue
            captured_at = parse_time(batch.get("time"))
            if captured_at is None or (latest_time is not None and captured_at > latest_time):
                continue
            rows = complete_rows(batch, live)
            if rows is not None:
                candidates.append((captured_at, path, batch, rows, snapshot))
    return sorted(candidates, key=lambda item: item[0])


def carry_recent_values(rows, history, latest_time, live):
    """Retain the latest non-empty per-item metric for at most eight hours."""
    result = {slug: dict(row) for slug, row in rows.items()}
    stale_values = 0
    stale_items = set()
    unresolved = set()
    for slug, row in result.items():
        if row.get("avg") is None:
            unresolved.add((slug, "avg"))
        if live[slug] > 0:
            for key in ("avg_zero", "avg_max"):
                metric = row.get(key)
                if isinstance(metric, dict) and metric.get("avg") is None:
                    unresolved.add((slug, key))

    for captured_at, previous_rows in reversed(sorted(history, key=lambda entry: entry[0])):
        age = latest_time - captured_at
        if age.total_seconds() <= 0:
            continue
        if age.total_seconds() > STALE_FALLBACK_HOURS * 3600:
            break
        for slug, key in list(unresolved):
            previous = previous_rows.get(slug)
            value = previous.get(key) if previous else None
            if key != "avg":
                if not previous or previous.get("max_rank") != live[slug]:
                    continue
                value = value.get("avg") if isinstance(value, dict) else None
            if not valid_metric(value):
                continue
            current = result[slug]
            if key == "avg":
                current["avg"] = value
                current["stale"] = True
                current["stale_capture_at"] = captured_at.isoformat().replace("+00:00", "Z")
            else:
                metric = dict(current[key])
                metric["avg"] = value
                metric["stale"] = True
                metric["stale_capture_at"] = captured_at.isoformat().replace("+00:00", "Z")
                current[key] = metric
            unresolved.remove((slug, key))
            stale_values += 1
            stale_items.add(slug)

    return result, stale_values, len(stale_items)


def build(write=True, *, previous_revision=None):
    latest = read_json(DATA / "meta" / "latest.json")
    revision = str(latest.get("data_revision", ""))
    if not revision:
        raise ValueError("meta/latest.json is missing data_revision")
    items_doc = read_json(DATA / "meta" / "items.json")
    live = expected_live_items(items_doc)
    candidates = complete_candidates(live, latest)
    if not candidates:
        print("No complete snapshot matches the current live item catalog; keeping the previous artifact.")
        return None

    captured_at, path, batch, rows, snapshot = candidates[-1]
    history = [(entry[0], entry[3]) for entry in candidates[:-1]]
    if (previous_revision and captured_at == parse_time(latest.get("last_snapshot")) and
            revision == items_doc.get("data_revision") == snapshot.get("data_revision")):
        previous = previous_additive_history(previous_revision, items_doc, live, captured_at)
        if previous is not None:
            history.insert(0, previous)
            print(f"Verified additive Price fallback batch at {previous[0].isoformat()}.")
    rows, stale_values, stale_items = carry_recent_values(rows, history, captured_at, live)
    # Coverage metadata stays in the signed-off snapshot, never the consumer map.
    for row in rows.values():
        row.pop("rank_excluded", None)
    payload = {
        "schema_version": 1,
        "data_revision": revision,
        "generated": latest.get("generated"),
        "source": {
            "path": path.relative_to(DATA).as_posix(),
            "captured_at": batch["time"],
            "planned_items": batch["planned_items"],
            "captured_items": batch["captured_items"],
            "error_items": batch["error_items"],
            "snapshot_revision": snapshot.get("data_revision"),
            "stale_fallback_hours": STALE_FALLBACK_HOURS,
            "stale_metric_count": stale_values,
            "stale_item_count": stale_items,
        },
        "item_count": len(live),
        "items": {slug: rows[slug] for slug in sorted(live)},
    }
    encoded = (json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    if write:
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT.write_bytes(encoded)
    print(f"Item average map OK: captured_at={batch['time']} items={len(live)} bytes={len(encoded)}")
    return payload


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-revision", help="Full Git SHA of the pre-capture Price dataset")
    build(previous_revision=parser.parse_args().previous_revision)
