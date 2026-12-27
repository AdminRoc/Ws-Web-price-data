"""All publication tests use disposable bytes and a mock gateway."""
import base64
import gzip
import json
from pathlib import Path
import random
import sys
import unittest
import urllib.error
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import publish_snapshot_copy as copy


class SnapshotCopyTests(unittest.TestCase):
    def setUp(self):
        self.raw = b'{"x":"' + b"a" * (copy.CHUNK * 6) + b'"}'
        self.entry = {"sha256": copy.sha(self.raw), "bytes": len(self.raw)}
        self.file = {"start": 3, "count": 7, "sha256": self.entry["sha256"]}
        self.files = {copy.TARGET: self.file}
        self.p = {"snapshot": {"slot": "a", "files": self.files, "switched_at": 15000}}
        manifest = "release-manifest.json"
        self.doc = json.dumps({"files": {copy.TARGET: self.entry}, "data_revision": "8",
                               "repository": copy.origin.REPOSITORY}).encode()
        self.p.update(commit_sha="a" * 40, repository=copy.origin.REPOSITORY, release_id="72", data_revision="8",
                      manifest_path=manifest, manifest_sha256=copy.sha(self.doc), manifest_bytes=len(self.doc))
        self.files[manifest] = {"start": 0, "count": 1, "sha256": copy.sha(self.doc)}
        self.data = copy.pack(self.p, self.raw)
        self.ack = self.data[:32].hex()

    def test_binary_contract_and_reproducible_bytes(self):
        self.assertEqual(self.data, copy.pack(self.p, self.raw))
        self.assertEqual(copy.sha(self.data[32:]), self.ack)
        i = 36 + int.from_bytes(self.data[32:36], "big")
        h = json.loads(self.data[36:i])
        self.assertEqual(gzip.decompress(self.data[i:]), self.raw)
        self.assertEqual(h["zip"], copy.sha(self.data[i:]))
        self.assertEqual(h["raw"], self.file["sha256"])
        self.assertEqual(h["rows"], [
            copy.sha(b"a" * 40 + b":" + base64.b64encode(self.raw[j:j + copy.CHUNK]))
            for j in range(0, len(self.raw), copy.CHUNK)
        ])

    def test_overflow_never_truncated(self):
        noise = random.Random(17).randbytes(len(self.raw))
        self.file["sha256"] = copy.sha(noise)
        with self.assertRaisesRegex(ValueError, "size limit"):
            copy.pack(self.p, noise)

    def test_capacity_warns_on_total_envelope_without_changing_publication(self):
        with patch.dict(copy.os.environ, {"GITHUB_ACTIONS": "true"}):
            limit = copy.MAX_COPY
            for n, level in [(900000, "ok"), (900001, "ok"), (int(limit*.91), "watch"),
                             (int(limit*.96), "critical"), (limit, "critical"), (limit+1, "oversize")]:
                line = copy.capacity(n)
                self.assertEqual(line.startswith("::warning "), level in ("critical", "oversize"))
                self.assertIn(f"capacity={level} bytes={n} limit={limit} remaining={limit-n}", line)
        with patch.object(copy, "MAX_COPY", len(self.data)), patch("builtins.print") as log:
            self.assertEqual(copy.pack(self.p, self.raw), self.data)
            log.assert_called_once_with(copy.capacity(len(self.data)))
        with patch.object(copy, "MAX_COPY", len(self.data)-1):
            self.assertEqual(self.simulate([None], error=ValueError), [2])

    def test_two_parts_are_bound_and_not_replayed(self):
        for size in (900000, 900001, copy.MAX_COPY):
            data = bytes(size)
            head, tail = copy.parts(data)
            if tail is None:
                self.assertEqual(head, data)
                self.assertEqual(size, 900000)
                continue
            self.assertEqual(len(head), 900000)
            self.assertLessEqual(len(tail), 900000)
            self.assertEqual(head[8:40], tail[4:36])
            self.assertEqual(head[40:] + tail[36:], data)
        with self.assertRaises(ValueError):
            copy.parts(bytes(copy.MAX_COPY + 1))
        with patch.object(copy, "pack", return_value=data):
            ack = data[:32].hex()
            self.assertEqual(self.simulate([None, copy.sha(data), ack, ack], [self.p]*4), [2,3,3,2])
            self.assertEqual(self.simulate([None, copy.sha(data)], [self.p]*2+[{}], ValueError), [2,3])
            for error in (TimeoutError(), "wrong"):
                self.assertEqual(self.simulate([None, error], error=(TimeoutError,ValueError)), [2,3])

    def test_pointer_or_content_damage(self):
        for change in ({"count": 6}, {"start": 58}, {"sha256": "0" * 64}):
            with patch.dict(self.file, change), self.assertRaises(ValueError):
                copy.pack(self.p, self.raw)
        with patch.dict(self.p["snapshot"], {"slot": "c"}), self.assertRaises(ValueError):
            copy.identity(self.p)

    def test_pinned_and_live_bytes_must_agree(self):
        for doc, raw, live in ((b"bad", self.raw, self.raw), (self.doc, b"bad", self.raw),
                               (self.doc, self.raw, b"bad"), (self.doc, self.raw, self.raw)):
            with patch.object(copy.origin, "get", side_effect=[doc, raw]), \
                    patch.object(copy.origin, "snapshot_file", return_value=live):
                if (doc, raw, live) == (self.doc, self.raw, self.raw):
                    self.assertEqual(copy.verified_bytes(self.p), self.raw)
                else:
                    with self.assertRaises(ValueError):
                        copy.verified_bytes(self.p)

    def simulate(self, replies, pointers=None, error=None):
        with patch.object(copy.origin, "current_pointer", side_effect=pointers or [self.p] * 3), \
                patch.object(copy, "verified_bytes", return_value=self.raw), \
                patch.object(copy, "exchange", side_effect=replies) as send, patch.object(copy.time, "sleep"):
            if error:
                with self.assertRaises(error):
                    copy.publish("fixture")
            else:
                copy.publish("fixture")
            return [len(c.args) for c in send.call_args_list]

    def test_existing_never_overwritten(self):
        self.assertEqual(self.simulate([self.ack]), [2])

    def test_changed_batch_stops_before_write_and_after_write(self):
        self.assertEqual(self.simulate([None], [self.p, {}], ValueError), [2])
        self.assertEqual(self.simulate([None, self.ack, self.ack], [self.p, self.p, {}], ValueError), [2, 3, 2])

    def test_readback_mandatory(self):
        self.assertEqual(self.simulate([None, self.ack, "0" * 64], error=ValueError), [2, 3, 2])
        self.assertEqual(self.simulate([None, self.ack] + [None] * 4, error=ValueError), [2, 3, 2, 2, 2, 2])

    def test_ambiguous_store_only_rechecks(self):
        self.assertEqual(self.simulate([None, TimeoutError(), None, OSError(), self.ack]), [2, 3, 2, 2, 2])
        self.assertEqual(self.simulate([None, urllib.error.HTTPError("", 503, "", {}, None), self.ack]), [2, 3, 2])

    def test_rejection_stops(self):
        for status in (302, 401, 403, 409, 413, 429):
            self.assertEqual(self.simulate([None, urllib.error.HTTPError("", status, "", {}, None)],
                                           error=urllib.error.HTTPError), [2, 3])

    def test_inspection_and_store_target_copy_only(self):
        with patch.object(copy.urllib.request, "build_opener") as build:
            response = build.return_value.open.return_value.__enter__.return_value
            response.headers = {"X-WFS-Stage": "copy-v1"}
            response.status = 204
            self.assertIsNone(copy.exchange(self.p, "fixture"))
            response.status = 200
            response.headers["X-WS-Copy-SHA"] = self.ack
            self.assertEqual(copy.exchange(self.p, "fixture", self.data), self.ack)
            for call, op in zip(build.return_value.open.call_args_list, ["inspect", "store"]):
                req = call.args[0]
                self.assertEqual(req.full_url, copy.origin.ENDPOINT + copy.ROUTE + "?copy=" + op
                                 + "&slot=a&revision=" + "a" * 40)
                self.assertEqual(req.data, self.data if op == "store" else b"")
                self.assertEqual(req.get_header("X-wfs-base"), "a:72:15000")
            response.headers.clear()
            with self.assertRaises(ValueError):
                copy.exchange(self.p, "fixture")
        self.assertIsNone(copy.NoRedirect().redirect_request(None))
