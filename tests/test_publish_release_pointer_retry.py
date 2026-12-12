import base64
import importlib.util
import json
import pathlib
import socket
import tempfile
import unittest
import urllib.error
from unittest import mock
from urllib.parse import parse_qs, urlsplit


ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("price_release_pointer", ROOT / "scripts/publish_release_pointer.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class Response:
    def __init__(self, body=b"ok"):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return self.body


class PricePointerRetryTests(unittest.TestCase):
    @mock.patch.object(MODULE.time, "sleep")
    @mock.patch.object(MODULE.urllib.request, "urlopen")
    def test_get_retries_transient_timeout(self, urlopen, sleep):
        urlopen.side_effect = [socket.timeout("temporary"), Response()]
        self.assertEqual(MODULE.get("https://example.test", attempts=2, delay=0), b"ok")
        self.assertEqual(urlopen.call_count, 2)
        sleep.assert_called_once_with(0)

    @mock.patch.object(MODULE.time, "sleep")
    @mock.patch.object(MODULE.urllib.request, "urlopen")
    def test_get_does_not_retry_not_found(self, urlopen, _sleep):
        urlopen.side_effect = urllib.error.HTTPError("https://example.test", 404, "missing", {}, None)
        with self.assertRaises(urllib.error.HTTPError):
            MODULE.get("https://example.test", attempts=4, delay=0)
        urlopen.assert_called_once()

    @mock.patch.object(MODULE.time, "sleep")
    def test_pointer_readback_waits_for_expected_value(self, _sleep):
        expected = {"release_id": "new"}
        with mock.patch.object(MODULE, "current_pointer", side_effect=[None, expected]):
            MODULE.verify_pointer_after_write(expected, attempts=2, delay=0)


class ActiveSnapshotTests(unittest.TestCase):
    def test_equal_manifest_needs_full_active_bytes_and_stable_pointer(self):
        raw = b'{"fixed":"manifest"}'
        pointer = {
            "commit_sha": "b" * 40,
            "snapshot": {"slot": "b", "files": {
                "release-manifest.json": {"start": 0, "count": 1, "sha256": MODULE.sha(raw)}
            }},
        }
        payloads = {"release-manifest.json": raw}
        with mock.patch.object(MODULE, "snapshot_file", return_value=raw) as getter, \
             mock.patch.object(MODULE, "current_pointer", return_value=pointer):
            MODULE.verify_current_snapshot(pointer, payloads)
            getter.assert_called_once()
        with mock.patch.object(MODULE, "snapshot_file", return_value=b"damaged"):
            with self.assertRaisesRegex(SystemExit, "bytes differ"):
                MODULE.verify_current_snapshot(pointer, payloads)
        with mock.patch.object(MODULE, "snapshot_file", return_value=raw), \
             mock.patch.object(MODULE, "current_pointer", return_value={}):
            with self.assertRaisesRegex(SystemExit, "pointer changed"):
                MODULE.verify_current_snapshot(pointer, payloads)

    def test_publication_recovers_only_confirmed_damage_and_reads_the_new_active_slot(self):
        for scenario in ("healthy", "missing active shard", "active read throttled", "missing after switch", "write throttled"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                meta_name = "meta/latest.json"
                (root / "data/meta").mkdir(parents=True)
                metadata = b'{"data_revision":"101"}'
                (root / "data" / meta_name).write_bytes(metadata)
                manifest = {
                    "schema_version": 1, "repository": MODULE.REPOSITORY, "data_revision": "101",
                    "release_id": "relic-fixture", "indexes": {},
                    "files": {meta_name: {"bytes": len(metadata), "sha256": MODULE.sha(metadata)}},
                }
                manifest_raw = json.dumps(manifest).encode()
                (root / "data" / MODULE.MANIFEST_PATH).write_bytes(manifest_raw)
                old_revision, new_revision = "a" * 40, "b" * 40
                payloads = (manifest_raw, metadata)
                files = {
                    name: {"start": index, "count": 1, "sha256": MODULE.sha(payloads[index])}
                    for index, name in enumerate((MODULE.MANIFEST_PATH, meta_name))
                }
                previous = {
                    "repository": MODULE.REPOSITORY, "data_revision": "101", "generation": "1",
                    "commit_sha": old_revision, "manifest_sha256": MODULE.sha(manifest_raw),
                    "snapshot": {"slot": "a", "files": files, "switched_at": 0},
                }
                active = previous
                written = []
                new_chunks = {}

                def reply(request, **_options):
                    nonlocal active
                    url = urlsplit(request.full_url)
                    if url.netloc == "raw.githubusercontent.com":
                        return Response(manifest_raw if url.path.endswith(MODULE.MANIFEST_PATH) else metadata)
                    if url.path == "/api/kv":
                        return Response(json.dumps(active).encode())
                    if url.path == "/api/update-kv":
                        written.append("pointer")
                        active = json.loads(json.loads(request.data)["value"])
                        return Response()

                    query = parse_qs(url.query)
                    slot = query["slot"][0]
                    index = int(query["start"][0])
                    if request.get_method() == "POST":
                        self.assertEqual(slot, "b")
                        written.append(f"chunk {index}")
                        if scenario == "write throttled":
                            raise urllib.error.HTTPError(request.full_url, 429, "limited", {"Retry-After": "300"}, None)
                        new_chunks[index] = base64.b64decode(request.data, validate=True)
                        return Response()
                    if slot == "a":
                        if index == 0 or scenario == "healthy":
                            return Response(payloads[index])
                        if scenario == "active read throttled":
                            raise urllib.error.HTTPError(request.full_url, 429, "limited", {}, None)
                    elif index in new_chunks and not (
                        index == 1 and scenario == "missing after switch" and active["commit_sha"] == new_revision
                    ):
                        return Response(new_chunks[index])
                    raise urllib.error.HTTPError(request.full_url, 404, "missing", {}, None)

                with (mock.patch.object(MODULE, "ROOT", root),
                      mock.patch.object(MODULE.subprocess, "check_output", side_effect=[new_revision, new_revision, new_revision]),
                      mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=reply),
                      mock.patch.object(MODULE.time, "sleep"),
                      mock.patch.dict(MODULE.os.environ, {"GITHUB_RUN_ID": "2", "KV_WRITE_TOKEN": "fixture"})):
                    if scenario in ("active read throttled", "write throttled"):
                        with self.assertRaises(urllib.error.HTTPError) as failure:
                            MODULE.main()
                        self.assertEqual(failure.exception.code, 429)
                    elif scenario == "missing after switch":
                        with self.assertRaisesRegex(SystemExit, "active snapshot readback"):
                            MODULE.main()
                    else:
                        MODULE.main()
                expected = {
                    "healthy": [], "missing active shard": ["chunk 0", "chunk 1", "pointer"],
                    "active read throttled": [], "missing after switch": ["chunk 0", "chunk 1", "pointer"],
                    "write throttled": ["chunk 0"],
                }
                self.assertEqual(written, expected[scenario])
                self.assertEqual(active["commit_sha"], new_revision if "pointer" in written else old_revision)


if __name__ == "__main__":
    unittest.main()
