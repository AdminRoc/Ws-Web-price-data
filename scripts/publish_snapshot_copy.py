#!/usr/bin/env python3
"""Publish a disposable gzip copy of one already active file. Never publish a release."""
import base64
import gzip
import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.request
from http.client import HTTPException

import publish_release_pointer as origin

SITE = "price"
TARGET = "table/latest.json"
ROUTE = "/api/release-artifact"
PART_LIMIT = 900_000
HEAD_PREFIX = 40
TAIL_PREFIX = 36
MAX_COPY = 2 * PART_LIMIT - HEAD_PREFIX - TAIL_PREFIX
CHUNK = origin.CHUNK_BYTES


def parts(data):
    require(len(data) <= MAX_COPY, "copy exceeds size limit")
    if len(data) <= PART_LIMIT:
        return data, None
    digest = hashlib.sha256(data).digest()
    boundary = PART_LIMIT - HEAD_PREFIX
    return (b"WSG2" + len(data).to_bytes(4, "big") + digest + data[:boundary],
            b"WST2" + digest + data[boundary:])


def capacity(size):
    # Charge the complete binary envelope, including the hash and row metadata.
    level = ("oversize" if size > MAX_COPY else "critical" if size * 100 >= MAX_COPY * 95
             else "watch" if size * 100 >= MAX_COPY * 90 else "ok")
    message = (f"snapshot-copy capacity={level} bytes={size} limit={MAX_COPY} "
               f"remaining={MAX_COPY - size} parts={1 if size <= PART_LIMIT else 2}")
    if level in ("critical", "oversize") and os.environ.get("GITHUB_ACTIONS") == "true":
        message = "::warning title=Price optional gzip capacity::" + message
    return message


def sha(data):
    return hashlib.sha256(data).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def identity(p):
    snapshot = p["snapshot"]
    slot, switched = snapshot["slot"], snapshot["switched_at"]
    revision = p["commit_sha"]
    generation = str(p["release_id"])
    require(slot in ("a", "b") and type(switched) is int and 0 <= switched < 2**53
            and re.fullmatch(r"[0-9a-f]{40}", revision) and re.fullmatch(r"[0-9]+", generation),
            "invalid active identity")
    f = snapshot["files"][TARGET]
    require(type(f["count"]) is int and 6 < f["count"] <= 16 and type(f["start"]) is int
            and 0 <= f["start"] <= origin.SLOT_CHUNKS - f["count"]
            and re.fullmatch(r"[0-9a-f]{64}", f["sha256"]), "invalid active file")
    return revision, slot, f, f"{slot}:{generation}:{switched}"


def verified_bytes(p):
    revision, slot, f, _ = identity(p)
    base = f"https://raw.githubusercontent.com/{origin.REPOSITORY}/{revision}/data/"
    manifest = origin.get(base + "release-manifest.json", attempts=2)
    require(sha(manifest) == p["snapshot"]["files"]["release-manifest.json"]["sha256"], "manifest mismatch")
    doc = json.loads(manifest)
    entry = doc["files"][TARGET]
    require(p["repository"] == doc["repository"] == origin.REPOSITORY and p["manifest_path"] == origin.MANIFEST_PATH
            and str(doc["data_revision"]) == p["data_revision"] and len(manifest) == p["manifest_bytes"]
            and sha(manifest) == p["manifest_sha256"], "price release identity mismatch")
    require(entry["sha256"] == f["sha256"] and (f["count"] - 1) * CHUNK < entry["bytes"] <= f["count"] * CHUNK,
            "active file differs from release")
    raw = origin.get(base + TARGET, attempts=2)
    require(len(raw) == entry["bytes"] and sha(raw) == f["sha256"], "pinned raw mismatch")
    require(raw == origin.snapshot_file(revision, slot, f, attempts=2), "active bytes differ from pinned raw")
    return raw


def pack(p, raw):
    revision, slot, f, _ = identity(p)
    require(sha(raw) == f["sha256"] and (len(raw) + CHUNK - 1) // CHUNK == f["count"], "source mismatch")
    zipped = gzip.compress(raw, compresslevel=9, mtime=0)
    require(gzip.decompress(zipped) == raw, "gzip verification failed")
    rows = [sha(revision.encode("ascii") + b":" + base64.b64encode(raw[i:i + CHUNK]))
            for i in range(0, len(raw), CHUNK)]
    header = json.dumps({
        "v": 1, "site": SITE, "path": TARGET, "rev": revision, "slot": slot,
        "start": f["start"], "count": f["count"], "bytes": len(raw), "raw": f["sha256"],
        "packed": len(zipped), "zip": sha(zipped), "rows": rows,
    }, sort_keys=True, separators=(",", ":")).encode("ascii")
    payload = len(header).to_bytes(4, "big") + header + zipped
    print(capacity(len(payload) + 32))
    require(len(header) <= 2048 and len(payload) + 32 <= MAX_COPY, "copy exceeds size limit")
    return hashlib.sha256(payload).digest() + payload


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def exchange(p, token, data=None, *, tail=False):
    revision, slot, _, base = identity(p)
    op = "inspect" if data is None else ("tail" if tail else "store")
    url = origin.ENDPOINT + ROUTE + f"?copy={op}&slot={slot}&revision={revision}"
    req = urllib.request.Request(url, data=data or b"", method="POST", headers={
        "Content-Type": "application/octet-stream", "X-WFS-Base": base,
        "Authorization": "Bearer " + token, "Accept-Encoding": "identity",
    })
    with urllib.request.build_opener(NoRedirect).open(req, timeout=20) as response:
        require(response.headers.get("X-WFS-Stage") == "copy-v1", "unexpected gateway")
        if response.status == 204 and data is None:
            return None
        digest = response.headers.get("X-WS-Copy-SHA", "")
        require(response.status == 200 and re.fullmatch(r"[0-9a-f]{64}", digest), "invalid acknowledgement")
        return digest


def publish(token):
    require(token, "missing token")
    p = origin.current_pointer()
    rev, slot, _, _ = identity(p)
    if exchange(p, token):
        require(origin.current_pointer() == p, "batch changed during inspection")
        print(f"snapshot-copy existing site={SITE} revision={rev} slot={slot}")
        return
    raw = verified_bytes(p)
    data = pack(p, raw)
    digest = data[:32].hex()
    require(origin.current_pointer() == p, "batch changed before store")
    print(f"snapshot-copy ready site={SITE} revision={rev} slot={slot} raw={len(raw)} stored={len(data)}", flush=True)
    head, tail = parts(data)
    if tail is not None:
        # This acknowledgement only authorizes sending the head, never activation.
        require(exchange(p, token, tail, tail=True) == sha(data), "tail acknowledgement mismatch")
        require(origin.current_pointer() == p, "batch changed before head")
    # No replay on ambiguous completion. Only inspect the same slot and revision.
    try:
        require(exchange(p, token, head) == digest, "unexpected stored digest")
    except urllib.error.HTTPError as error:
        if error.code < 500:
            raise
    except (OSError, HTTPException):
        pass
    for seconds in (0, 5, 18, 45):
        time.sleep(seconds)
        try:
            seen = exchange(p, token)
        except urllib.error.HTTPError as error:
            if error.code < 500:
                raise
            continue
        except (OSError, HTTPException):
            continue
        if seen is not None:
            require(seen == digest, "copy readback mismatch")
            require(origin.current_pointer() == p, "batch changed during readback")
            print(f"snapshot-copy verified site={SITE} digest={digest}")
            return
    raise ValueError("copy readback not confirmed")


if __name__ == "__main__":
    try:
        publish(os.environ.get("KV_WRITE_TOKEN"))
    except (Exception, SystemExit) as err:
        # No remote response bodies or request headers in workflow output.
        detail = f"HTTP {err.code}" if isinstance(err, urllib.error.HTTPError) else type(err).__name__
        if type(err) is ValueError and str(err).isascii() and re.fullmatch(r"[a-z ]{1,60}", str(err)):
            detail = str(err)
        raise SystemExit(f"snapshot-copy failed ({detail}); raw publication unchanged") from None
