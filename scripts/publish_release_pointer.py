#!/usr/bin/env python3
"""Verify a pushed price release and publish only its small EdgeOne KV pointer."""
import base64
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import socket
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REPOSITORY = "AdminRoc/Ws-Web-price-data"
MANIFEST_PATH = "release-manifest.json"
ENDPOINT = "https://price.wfspeed.run"
REJECTED_WRITES = (400, 401, 403, 409, 413, 429, 509)


class ActiveSnapshotDamage(SystemExit):
    """The active generation is stable enough to observe a missing shard or different bytes."""


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def edge_stage(error):
    value = (getattr(error, "headers", None) or {}).get("X-WFS-Stage")
    allowed = {"kv-read", "base-read", "chunk-body", "chunk-write", "chunk-read",
               "chunk-decode", "chunk-ready", "pointer-write", "validate"}
    return value if value in allowed else "unmarked"


def retry_delay(hint, minimum):
    if not hint:
        return minimum
    try:
        hint = hint.strip()
        if hint.isascii() and hint.isdecimal():
            return max(minimum, int(hint))
        until = parsedate_to_datetime(hint)
        if until.tzinfo is None:
            raise ValueError
        return max(minimum, until.timestamp() - time.time())
    except (TypeError, ValueError, OverflowError, OSError):
        raise SystemExit("Invalid Retry-After") from None


def active_base(previous):
    # These production sites have already cut over. A missing pointer cannot
    # prove that slot A is safe to overwrite.
    snapshot = (previous or {}).get("snapshot") or {}
    generation = str((previous or {}).get("release_id", ""))
    if (snapshot.get("slot") not in ("a", "b") or not generation.isascii() or not generation.isdecimal()
            or type(snapshot.get("switched_at")) is not int or snapshot["switched_at"] < 0):
        raise SystemExit("Cannot verify active release before writing")
    return snapshot["slot"] + ":" + generation + ":" + str(snapshot["switched_at"])


def get(url, timeout=45, attempts=4, delay=2):
    started = time.monotonic()
    deadline = started + 105
    local = url.startswith(ENDPOINT + "/api/")
    step = "snapshot" if local and "artifact?" in url else "pointer" if local else "pinned"
    for attempt in range(attempts):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SystemExit(f"{step} GET budget exhausted")
        # Refresh only the nonce. Revision, slot and byte range stay fixed.
        target = url
        if attempt and local and "&v=" in url:
            target = url.rsplit("&v=", 1)[0] + "&v=" + str(time.time_ns())
        request = urllib.request.Request(target, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})
        pause = delay * 2**attempt
        try:
            with urllib.request.urlopen(request, timeout=min(timeout, remaining)) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            status = error.code
            if local and status >= 500:
                print(f"{step} GET status={status} stage={edge_stage(error)} attempt={attempt+1}/{attempts}",
                      file=sys.stderr, flush=True)
            hint = (error.headers or {}).get("Retry-After")
            if status < 500 or status == 509:
                raise
            if hint:
                pause = retry_delay(hint, pause)
                if attempt + 1 == attempts:
                    raise SystemExit(f"{step} GET {status} Retry-After exceeds remaining attempts") from None
            if attempt + 1 == attempts:
                raise
        except (urllib.error.URLError, TimeoutError, socket.timeout, ConnectionError, IncompleteRead) as error:
            status = type(error).__name__
            if attempt + 1 == attempts:
                raise
        now = time.monotonic()
        if pause >= deadline - now:
            raise SystemExit(f"{step} GET {status} retry exceeds budget")
        print(f"{step} GET {status} attempt={attempt+1}/{attempts} elapsed={now-started:.1f}s wait={pause:.1f}s",
              file=sys.stderr, flush=True)
        time.sleep(pause)
    raise RuntimeError("unreachable GET retry state")


def current_pointer():
    url = ENDPOINT + "/api/kv?key=price_release_meta&v=" + str(time.time_ns())
    try:
        return json.loads(get(url, 15).decode("utf-8"))
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise


def verify_pointer_after_write(expected, attempts=5, delay=2):
    for attempt in range(attempts):
        try:
            actual = current_pointer()
        except urllib.error.HTTPError as error:
            if error.code < 500 or error.code == 509 or attempt + 1 == attempts:
                raise
        except (urllib.error.URLError, TimeoutError, socket.timeout):
            if attempt + 1 == attempts:
                raise
        else:
            if actual == expected:
                return actual
            if actual and actual.get("snapshot"):
                snapshot = dict(actual["snapshot"])
                snapshot.pop("switched_at", None)
                if dict(actual, snapshot=snapshot) == expected:
                    return actual
        if attempt + 1 < attempts:
            time.sleep(delay * (attempt + 1))
    raise SystemExit("Price release pointer readback mismatch after bounded verification")


CHUNK_BYTES = 512 * 1024
SLOT_CHUNKS = 64


def snapshot_url(commit, slot, start, count):
    return ENDPOINT + "/api/release-artifact?" + urllib.parse.urlencode(
        {"revision": commit, "slot": slot, "start": start, "count": count}
    )


def snapshot_file(commit, slot, file, attempts=1):
    url = snapshot_url(commit, slot, file["start"], file["count"])
    return get(url + "&v=" + str(time.time_ns()), attempts=attempts)


def verify_current_snapshot(previous, payloads):
    commit = previous.get("commit_sha")
    snapshot = previous.get("snapshot") or {}
    slot, files = snapshot.get("slot"), snapshot.get("files")
    if (not isinstance(commit, str) or len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit)
            or slot not in ("a", "b") or not isinstance(files, dict) or set(files) != set(payloads)):
        raise SystemExit("Active release snapshot metadata is incomplete")
    used_chunks = set()
    for name, raw in payloads.items():
        file = files[name]
        if not isinstance(file, dict):
            raise SystemExit("Active release snapshot entry is invalid: " + name)
        start, count = file.get("start"), file.get("count")
        if (type(start) is not int or type(count) is not int or not 0 <= start < SLOT_CHUNKS
                or not 1 <= count <= 16 or start + count > SLOT_CHUNKS or file.get("sha256") != sha(raw)):
            raise SystemExit("Active release snapshot entry is invalid: " + name)
        indexes = set(range(start, start + count))
        if indexes & used_chunks:
            raise SystemExit("Active release snapshot entries overlap: " + name)
        used_chunks.update(indexes)
    for name, raw in payloads.items():
        try:
            actual = snapshot_file(commit, slot, files[name], attempts=4)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                raise ActiveSnapshotDamage("Active release snapshot has a missing or wrong-revision shard: " + name) from None
            raise
        if actual != raw:
            raise ActiveSnapshotDamage("Active release snapshot bytes differ: " + name)
    if current_pointer() != previous:
        raise SystemExit("Active pointer changed during snapshot verification")


def current_snapshot_healthy(previous, payloads):
    try:
        verify_current_snapshot(previous, payloads)
        return True
    except ActiveSnapshotDamage:
        if current_pointer() != previous:
            raise SystemExit("Active pointer changed during snapshot verification") from None

    time.sleep(2)
    try:
        verify_current_snapshot(previous, payloads)
        return True
    except ActiveSnapshotDamage as error:
        if current_pointer() != previous:
            raise SystemExit("Active pointer changed during snapshot verification") from None
        print(f"{error}; rebuilding the complete release in the inactive slot.", flush=True)
        return False


def verify_published_snapshot(expected, payloads):
    active = verify_pointer_after_write(expected)
    try:
        verify_current_snapshot(active, payloads)
        return
    except ActiveSnapshotDamage:
        if current_pointer() != active:
            raise SystemExit("Active pointer changed during post-switch verification") from None

    time.sleep(11)
    try:
        verify_current_snapshot(active, payloads)
    except ActiveSnapshotDamage as error:
        raise SystemExit(f"Price active snapshot readback failed after pointer publication: {error}") from None


def plan_snapshot(previous, payloads, pointer):
    """Budget all fixed keys and the stored pointer before sending any shard."""
    active = (previous or {}).get("snapshot") or {}
    if previous is not None and (not isinstance(active, dict) or active.get("slot") not in ("a", "b")):
        raise SystemExit("Cannot identify the active slot")
    slot = "b" if active.get("slot") == "a" else "a"
    files = {}
    chunks = []
    for path, raw in payloads.items():
        parts = [raw[offset:offset + CHUNK_BYTES] for offset in range(0, len(raw), CHUNK_BYTES)]
        if not 1 <= len(parts) <= 16:
            raise SystemExit("price snapshot file exceeds its supported size: " + path)
        files[path] = {"start": len(chunks), "count": len(parts), "sha256": sha(raw)}
        chunks.extend(parts)
    if len(chunks) > SLOT_CHUNKS:
        raise SystemExit("price snapshot exceeds the fixed two-slot KV budget")
    layout = {"slot": slot, "files": files}
    # The Edge function adds a millisecond timestamp to the stored pointer.
    stored = dict(pointer, snapshot=dict(layout, switched_at=9999999999999))
    if len(json.dumps(stored, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) > 65536:
        raise SystemExit("Stored release pointer exceeds the 64 KiB bound")
    return layout, chunks


def publication_note(message):
    # Never include response bodies, URLs or request headers in summaries.
    print(message, flush=True)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        try:
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf8") as out:
                print("- " + message, file=out)
        except OSError:
            print("::warning::Publication summary unavailable")


def stage_snapshot(commit, previous, payloads, token, pointer):
    layout, chunks = plan_snapshot(previous, payloads, pointer)
    slot, files = layout["slot"], layout["files"]
    # Each fixed key holds a 40-byte Git revision, colon and base64 payload.
    encoded = sum(41 + 4 * ((len(chunk) + 2) // 3) for chunk in chunks)
    print(f"KV candidate slot={slot} shards={len(chunks)}/{SLOT_CHUNKS} shard_value_bytes={encoded}", flush=True)

    base = active_base(previous)
    last_write = {}
    writes = {}
    uncertain = []
    first_pass = time.perf_counter()
    recovery_wait = 0

    def wait_for_readback(seconds):
        nonlocal recovery_wait
        if seconds > 105 or recovery_wait + seconds > 300:
            raise SystemExit("KV write recovery budget exhausted; keep the active release")
        recovery_wait += seconds
        time.sleep(seconds)

    def stage_chunk(index, chunk):
        url = snapshot_url(commit, slot, index, 1)

        def present():
            try:
                return get(url + "&v=" + str(time.time_ns()), attempts=4) == chunk
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
                return False

        if present():
            return
        if index in last_write:
            # A repair pass may also see a stale replica after an acknowledged PUT.
            remaining = 65 - (time.monotonic() - last_write[index])
            if remaining > 0:
                wait_for_readback(remaining)
                if present():
                    return
            if current_pointer() != previous:
                raise SystemExit("Active pointer changed before shard repair")
        request = urllib.request.Request(url, data=base64.b64encode(chunk), method="POST",
            headers={"Authorization": "Bearer " + token, "Content-Type": "text/plain", "X-WFS-Base": base})
        for attempt in range(2):
            if writes.get(index, 0) >= 3:
                raise SystemExit("Per-shard write budget exhausted")
            writes[index] = writes.get(index, 0) + 1
            started = time.monotonic()
            try:
                with urllib.request.urlopen(request, timeout=30) as response:
                    response.read()
                last_write[index] = time.monotonic()
                print(f"Shard acknowledged index={index} bytes={len(chunk)} write={writes[index]} "
                      f"elapsed={last_write[index]-started:.2f}s", flush=True)
                return
            except (urllib.error.URLError, TimeoutError, ConnectionError, IncompleteRead) as error:
                last_write[index] = time.monotonic()
                code = getattr(error, "code", None)
                uncertain.append(code)
                publication_note(f"Shard POST uncertain index={index} bytes={len(chunk)} "
                                 f"write={writes[index]} status={code} elapsed={last_write[index]-started:.2f}s")
                print(f"Chunk {index} POST status={code} stage={edge_stage(error)} "
                      f"elapsed={time.monotonic()-started:.1f}s attempt={attempt+1}/2", file=sys.stderr, flush=True)
                if code in REJECTED_WRITES or (code is not None and 400 <= code < 500):
                    raise
                pause = retry_delay((getattr(error, "headers", None) or {}).get("Retry-After"), 5)
                wait_for_readback(pause)
                if present():
                    return
                # Other EdgeOne nodes can still return the old value for 60s.
                if pause < 65:
                    wait_for_readback(65 - pause)
                    if present():
                        return
                if attempt or current_pointer() != previous:
                    raise SystemExit("KV chunk readback mismatch") from error

    for index, chunk in enumerate(chunks):
        stage_chunk(index, chunk)
    validation = time.perf_counter()
    for path, raw in payloads.items():
        file = files[path]
        for attempt in range(7):
            try:
                actual = snapshot_file(commit, slot, file, attempts=4)
                if len(actual) == len(raw) and sha(actual) == file["sha256"]:
                    break
            except urllib.error.HTTPError as error:
                # Exhausted transport retries do not prove missing bytes.
                if error.code != 404:
                    raise
            if attempt == 6:
                raise SystemExit("KV snapshot readback mismatch: " + path)
            time.sleep(11)
            if attempt in (2, 4):
                if current_pointer() != previous:
                    raise SystemExit("Active price pointer changed during repair")
                for index in range(file["start"], file["start"] + file["count"]):
                    stage_chunk(index, chunks[index])
    # EdgeOne KV is eventually consistent. A successful immediate read can
    # precede a missing shard on a later read. Keep the old pointer throughout
    # the propagation window, then require another complete pass.
    for check in range(2):
        print(f"Verifying settled candidate slot={slot} pass={check + 1}", flush=True)
        time.sleep(65)
        if current_pointer() != previous:
            raise SystemExit("Active pointer changed during snapshot propagation")
        missing = []
        for path, raw in payloads.items():
            try:
                actual = snapshot_file(commit, slot, files[path], attempts=4)
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
                if check:
                    raise SystemExit("Missing settled KV candidate file: " + path) from None
                missing.append(path)
                continue
            if actual != raw:
                raise SystemExit("Bytes differ in settled KV candidate: " + path)
        if not missing:
            break
        for path in missing:
            if current_pointer() != previous:
                raise SystemExit("Active pointer changed before candidate repair")
            file = files[path]
            print(f"Rechecking individual chunks for missing candidate file: {path}", flush=True)
            for index in range(file["start"], file["start"] + file["count"]):
                stage_chunk(index, chunks[index])
    publication_note(f"Shard staging: parts={len(chunks)} writes={sum(writes.values())} "
                     f"extra_writes={sum(writes.values())-len(writes)} uncertain={len(uncertain)} "
                     f"http503={uncertain.count(503)} initial={validation-first_pass:.2f}s "
                     f"verification_and_repairs={time.perf_counter()-validation:.2f}s")
    if uncertain.count(503) >= 2:
        print("::warning::Repeated 503 during shard staging; verify transport health")
    return layout


def main():
    token = os.environ.get("KV_WRITE_TOKEN", "")
    if not token:
        raise SystemExit("Missing KV_WRITE_TOKEN")
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if len(commit) != 40:
        raise SystemExit("Invalid release commit SHA")
    remote = subprocess.check_output(["git", "ls-remote", "origin", "refs/heads/main"], cwd=ROOT, text=True).split()
    if not remote or remote[0].lower() != commit.lower():
        raise SystemExit("Candidate release is not the current remote main; refusing pointer publication")

    manifest_file = ROOT / "data" / MANIFEST_PATH
    manifest_raw = manifest_file.read_bytes()
    manifest = json.loads(manifest_raw.decode("utf-8"))
    if manifest.get("schema_version") != 1 or manifest.get("repository") != REPOSITORY:
        raise SystemExit("Price release manifest schema or repository mismatch")
    raw_base = f"https://raw.githubusercontent.com/{REPOSITORY}/{commit}/data/"
    remote_manifest = get(raw_base + MANIFEST_PATH)
    if sha(remote_manifest) != sha(manifest_raw):
        raise SystemExit("Pinned raw manifest differs from the pushed release")

    payloads = {MANIFEST_PATH: manifest_raw}
    critical = set(manifest.get("files", {}))
    critical.update(ref["path"] for ref in manifest.get("indexes", {}).values())
    for relative in sorted(critical):
        entry = manifest.get("files", {}).get(relative)
        if entry is None:
            entry = next((ref for ref in manifest["indexes"].values() if ref["path"] == relative), None)
        if not entry or not isinstance(entry.get("bytes"), int) or not isinstance(entry.get("sha256"), str):
            raise SystemExit("Incomplete manifest entry: " + relative)
        raw = get(raw_base + urllib.parse.quote(relative, safe="/._-"))
        if len(raw) != entry["bytes"] or sha(raw) != entry["sha256"]:
            raise SystemExit("Pinned raw readback hash mismatch: " + relative)
        payloads[relative] = raw

    latest = json.loads((ROOT / "data/meta/latest.json").read_text(encoding="utf-8"))
    if str(latest.get("data_revision")) != str(manifest.get("data_revision")):
        raise SystemExit("Price metadata and release manifest revisions differ")
    pointer = {
        "schema_version": 1,
        "repository": REPOSITORY,
        "commit_sha": commit,
        "manifest_path": MANIFEST_PATH,
        "manifest_sha256": sha(manifest_raw),
        "manifest_bytes": len(manifest_raw),
        "data_revision": str(manifest["data_revision"]),
        "release_id": os.environ.get("GITHUB_RUN_ID", str(manifest["data_revision"])),
        "published_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    previous = current_pointer()
    if previous:
        if previous.get("repository") != REPOSITORY:
            raise SystemExit("Existing pointer belongs to a different repository")
        old_commit = previous.get("commit_sha", "")
        old_revision = str(previous.get("data_revision", ""))
        new_revision = str(pointer["data_revision"])
        if old_revision.isdigit() and new_revision.isdigit() and int(old_revision) > int(new_revision):
            raise SystemExit("Refusing to move the price release pointer to an older data revision")
        pointer["previous_commit_sha"] = old_commit or None
    else:
        pointer["previous_commit_sha"] = None

    # The runner can see a complete replica while a different region consistently
    # gets a 404. A publish-only repair is valid for exactly the observed pointer.
    repair = os.environ.get("REPAIR_POINTER_SHA256", "")
    same = previous and previous.get("snapshot") and previous.get("manifest_sha256") == pointer["manifest_sha256"]
    if repair:
        observed = sha(json.dumps(previous, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        if not same or repair != observed or previous.get("data_revision") != pointer["data_revision"]:
            raise SystemExit("Price repair requires the exact observed pointer and unchanged dataset")
        print(f"Revalidating a reported regional shard failure for pointer SHA-256 {observed}")
    if same and current_snapshot_healthy(previous, payloads) and not repair:
        print(f"Active snapshot verified: commit={previous['commit_sha']} slot={previous['snapshot']['slot']} files={len(payloads)}")
        return
    if previous and previous.get("snapshot"):
        elapsed = time.time() - previous["snapshot"]["switched_at"] / 1000
        if elapsed < 180:
            time.sleep(min(185, 182 - elapsed))
    if current_pointer() != previous:
        raise SystemExit("Active pointer changed before staging")
    stage_start = time.perf_counter()
    pointer["snapshot"] = stage_snapshot(commit, previous, payloads, token, pointer)
    activation_start = time.perf_counter()
    publication_note(f"Candidate verified: {len(payloads)} files, staging and verification "
                     f"{activation_start-stage_start:.1f}s. Activation pending.")
    if current_pointer() != previous:
        raise SystemExit("Active pointer changed during staging")
    remote = subprocess.check_output(["git", "ls-remote", "origin", "refs/heads/main"], cwd=ROOT, text=True).split()
    if not remote or remote[0].lower() != commit.lower():
        raise SystemExit("Candidate is no longer the remote main")
    value = json.dumps(pointer, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if len(value.encode("utf-8")) > 65536:
        raise SystemExit("Release pointer exceeds the 64 KiB bound")
    body = json.dumps({"key": "price_release_meta", "value": value}, separators=(",", ":")).encode("utf-8")
    request = urllib.request.Request(
        ENDPOINT + "/api/update-kv",
        data=body,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                 "X-WFS-Base": active_base(previous)},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            response.read()
    except Exception as error:
        if isinstance(error, urllib.error.HTTPError) and error.code in REJECTED_WRITES:
            raise
        print(f"Pointer POST unconfirmed status={getattr(error, 'code', None)} stage={edge_stage(error)}; "
              "checking readback without replay", file=sys.stderr)
        hint = (getattr(error, "headers", None) or {}).get("Retry-After")
        if hint:
            pause = retry_delay(hint, 2)
            if pause > 105:
                raise SystemExit("Pointer POST retry delay exceeds budget; verify active slot before recovery")
            time.sleep(pause)
    verify_published_snapshot(pointer, payloads)
    publication_note(f"Active release verified: {commit}, activation and readback "
                     f"{time.perf_counter()-activation_start:.1f}s")
    print(f"PRICE RELEASE POINTER OK commit={commit} data_revision={pointer['data_revision']} files_checked={len(payloads)}")


if __name__ == "__main__":
    main()
