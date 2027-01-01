"""Verify the just-built batch before committing. Publication is a separate outcome."""
import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path

from build_item_averages import (
    TZ_CN, expected_live_items, live_identities, parse_time, read_json, validate_row,
)


MAX_ISOLATED_ITEMS = 3


def sample_digest(batch):
    fields = {k: v for k, v in batch.items() if k not in ("sample_sha256", "batch_id")}
    raw = json.dumps(fields, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Coverage:
    planned: int
    successful: int
    errors: int
    missing: int
    sampled: str
    baseline: str
    isolated_items: int = 0
    excluded_orders: int = 0

    @property
    def complete(self):
        return self.successful == self.planned


def inspect_capture(root, revision):
    meta = root / "meta"
    latest = read_json(meta / "latest.json")
    catalog = read_json(meta / "items.json")
    live = expected_live_items(catalog)
    live_identities(read_json(meta / "wm-identities.json"), live)
    captured = parse_time(latest.get("last_snapshot"))
    day = latest.get("today")
    if not captured or day != captured.astimezone(TZ_CN).date().isoformat():
        raise ValueError("Price sampling day mismatch")
    raw = (root / "snapshots" / (day + ".json")).read_bytes()
    snapshot = json.loads(raw)
    batches = snapshot["batches"]
    if (not revision or any(d.get("data_revision") != revision for d in (latest, catalog, snapshot))
            or snapshot.get("date") != day or snapshot.get("generated") != latest["last_snapshot"]
            or hashlib.sha256(raw).hexdigest() != latest.get("snapshot_generation")
            or not batches or len(batches) != latest.get("snapshot_batches_today")):
        raise ValueError("Price snapshot does not match the current run")
    batch = batches[-1]
    key = "github:" + revision
    if (batch.get("batch_id") != key or sum(b.get("batch_id") == key for b in batches) != 1
            or batch.get("time") != latest["last_snapshot"]
            or batch.get("sample_sha256") != sample_digest(batch)):
        raise ValueError("Price batch identity or digest mismatch")

    rows = batch["items"]
    if not isinstance(rows, dict) or not rows.keys() <= live.keys():
        raise ValueError("Unexpected Price item identity")
    errors = 0
    for slug, row in rows.items():
        if isinstance(row, dict) and row.get("error") is True:
            if row != {"avg": None, "count": 0, "used": 0, "special": True, "error": True}:
                raise ValueError("Unexpected Price error placeholder")
            errors += 1
        elif not validate_row(slug, row, live[slug]):
            raise ValueError("Invalid Price observation")
    counts = {"planned_items": len(live), "captured_items": len(rows), "error_items": errors}
    if len(rows) == errors or any(type(batch.get(k)) is not int or batch[k] != v for k, v in counts.items()):
        raise ValueError("No successful Price observations or inconsistent coverage counts")
    excluded = [row["rank_excluded"] for row in rows.values() if "rank_excluded" in row]
    if len(excluded) > MAX_ISOLATED_ITEMS:
        raise ValueError("Widespread rank conflict cannot be accepted as isolated")
    baseline = parse_time(read_json(meta / "item-averages.json")["source"]["captured_at"])
    report = Coverage(len(live), len(rows) - errors, errors, len(live) - len(rows),
                      captured.isoformat(), baseline.isoformat() if baseline else "", len(excluded), sum(excluded))
    if not baseline or baseline > captured or (baseline == captured) != report.complete:
        raise ValueError("Item baseline does not agree with Price capture coverage")
    return report


if __name__ == "__main__":
    report = inspect_capture(Path(os.environ.get("DATA_DIR", "data")), os.environ["GITHUB_RUN_ID"])
    counts = (f"successful={report.successful}/{report.planned} "
              f"errors={report.errors} missing={report.missing}")
    print(f"Price capture {counts} sampled={report.sampled} Item baseline={report.baseline}")
    complete = str(report.complete).lower()
    if "EXPECTED_COMPLETE" in os.environ and os.environ["EXPECTED_COMPLETE"] != complete:
        raise ValueError("Price capture outcome changed on rebase")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
        print(f"complete={complete}\ncounts={counts}", file=out)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
        if report.isolated_items:
            print(f"等级越界隔离 {report.isolated_items} 件商品，剔除 {report.excluded_orders} 条订单。", file=out)
        print("### Price 采集" + ("完整" if report.complete else "不完整"), file=out)
        print(f"\n成功 {report.successful}/{report.planned}，失败 {report.errors}，未采 {report.missing}。"
              f"采样时间 {report.sampled}，Item 完整基准 {report.baseline}。\n", file=out)
