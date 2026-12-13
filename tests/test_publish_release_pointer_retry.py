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


class ArtifactReadTests(unittest.TestCase):
    @mock.patch.object(MODULE.time, "sleep")
    def test_transient_service_errors_recheck_pinned_bytes_without_repair(self, wait):
        raw = b"complete"
        pointer = {"commit_sha": "a" * 40, "snapshot": {"slot": "b", "files": {
            "file": {"start": 0, "count": 1, "sha256": MODULE.sha(raw)}
        }}}
        errors = [urllib.error.HTTPError("https://example.test", 503, "busy", header, None)
                  for header in ({"Retry-After": "7"}, {})]
        with (mock.patch.object(MODULE, "current_pointer", return_value=pointer),
              mock.patch.object(MODULE.time, "time_ns", side_effect=[101,102,103]),
              mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=errors+[Response(raw)]) as request):
            MODULE.verify_current_snapshot(pointer, {"file": raw})
        self.assertEqual([c.args[0] for c in wait.call_args_list], [7, 4])
        reads = [call.args[0] for call in request.call_args_list]
        self.assertTrue(all(r.get_method()=="GET" for r in reads))
        self.assertEqual(len({r.full_url for r in reads}), 3)
        self.assertEqual(len({r.full_url.split("&v=")[0] for r in reads}), 1)

    def test_retry_deadline_and_hard_rejections(self):
        for code, hint, count in ((503,"300",1),(503,None,4),(403,None,1),(429,"300",1),(509,None,1),(404,None,1)):
            headers = {"Retry-After":hint} if hint else {}
            failure = urllib.error.HTTPError("https://example.test", code, "busy", headers, None)
            with (self.subTest(code=code, hint=hint), mock.patch.object(MODULE.time, "sleep"),
                  mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=failure) as request,
                  self.assertRaises((SystemExit, urllib.error.HTTPError))):
                MODULE.get("https://example.test")
            self.assertEqual(request.call_count,count)

    def test_http_date_and_elapsed_budget(self):
        failure = urllib.error.HTTPError("https://example.test", 503, "busy",
                                         {"Retry-After":"Thu, 01 Jan 1970 00:00:09 GMT"},None)
        with (mock.patch.object(MODULE.time,"time",return_value=1),
              mock.patch.object(MODULE.time,"sleep") as wait,
              mock.patch.object(MODULE.urllib.request,"urlopen",side_effect=[failure,Response()])):
            self.assertEqual(MODULE.get("https://example.test"), b"ok")
            wait.assert_called_once_with(8)
        with (mock.patch.object(MODULE.time,"monotonic",side_effect=[0,0,104]),
              mock.patch.object(MODULE.time,"sleep") as wait,
              mock.patch.object(MODULE.urllib.request,"urlopen",side_effect=TimeoutError()) as request,
              self.assertRaises(SystemExit)):
            MODULE.get("https://example.test")
        wait.assert_not_called()
        request.assert_called_once()


class UncertainWriteTests(unittest.TestCase):
    def test_missing_base_never_bootstraps_an_existing_site(self):
        for previous in [None, {"snapshot":{"slot":"a"}}, {"release_id":"1","snapshot":{"slot":"a","switched_at":"bad"}}]:
            with (self.subTest(previous=previous), mock.patch.object(MODULE.urllib.request, "urlopen") as send,
                  mock.patch.object(MODULE.time, "sleep"), self.assertRaisesRegex(SystemExit, "active release")):
                MODULE.stage_snapshot("c"*40, previous, {"x":b"x"}, "fixture", {})
            send.assert_not_called()

    def test_ambiguous_post_waits_for_propagation_and_checks_original_base(self):
        for scenario in ("visible", "delayed", "absent", "changed", "retry-after", "quota", "read-failed", "reset"):
            active = {"release_id":"17","snapshot":{"slot":"a","switched_at":0}}
            missing = urllib.error.HTTPError("https://fixture.invalid",404,"absent",{},None)
            busy = urllib.error.HTTPError("https://fixture.invalid",503,"busy",{"X-WFS-Stage":"chunk-write"},None)
            reads = [missing, b"x"]
            writes = [busy, Response()]
            if scenario in ("delayed", "absent", "changed"):
                reads = [missing, missing, b"x" if scenario == "delayed" else missing]
            if scenario == "read-failed":
                reads = [missing, TimeoutError()]
            if scenario == "quota":
                writes = [urllib.error.HTTPError("https://fixture.invalid",509,"quota",{},None)]
            if scenario == "retry-after":
                writes = [urllib.error.HTTPError("https://fixture.invalid",503,"busy",{"Retry-After":"400"},None)]
            if scenario == "reset":
                writes = [ConnectionResetError()]
            with (self.subTest(scenario=scenario), mock.patch.object(MODULE, "get", side_effect=reads),
                  mock.patch.object(MODULE, "snapshot_file", return_value=b"x"),
                  mock.patch.object(MODULE, "current_pointer", return_value=None if scenario=="changed" else active),
                  mock.patch.object(MODULE.time,"sleep") as wait,
                  mock.patch.object(MODULE.urllib.request,"urlopen", side_effect=writes) as send):
                if scenario in ("changed", "retry-after", "read-failed", "quota"):
                    with self.assertRaises((SystemExit, TimeoutError, urllib.error.HTTPError)):
                        MODULE.stage_snapshot("c"*40,active,{"x":b"x"},"fixture",{})
                else:
                    MODULE.stage_snapshot("c"*40,active,{"x":b"x"},"fixture",{})
                self.assertEqual(send.call_count,2 if scenario=="absent" else 1)
                self.assertEqual(send.call_args.args[0].get_header("X-wfs-base"), "a:17:0")
                if scenario in ("delayed","absent","changed"):
                    self.assertGreaterEqual(sum(call.args[0] for call in wait.call_args_list[:2]), 65)

    def test_diagnostics_are_allowlisted_and_retry_clock_is_bounded(self):
        self.assertEqual(MODULE.edge_stage(urllib.error.HTTPError("u",503,"busy",{"X-WFS-Stage":"private"},None)), "unmarked")
        self.assertEqual(MODULE.edge_stage(urllib.error.HTTPError("u",503,"busy",{"X-WFS-Stage":"chunk-write"},None)), "chunk-write")
        with mock.patch.object(MODULE.time, "time", return_value=1):
            self.assertEqual(MODULE.retry_delay("Thu, 01 Jan 1970 00:00:09 GMT",5),8)
        with self.assertRaises(SystemExit):
            MODULE.retry_delay("bad", 5)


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
        for scenario in ("healthy", "missing active shard", "active read throttled", "missing after switch",
                         "write throttled", "regional damage", "stale repair", "changed manifest"):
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
                    "repository": MODULE.REPOSITORY, "data_revision": "101", "release_id": "1",
                    "commit_sha": old_revision, "manifest_sha256": MODULE.sha(manifest_raw),
                    "snapshot": {"slot": "a", "files": files, "switched_at": 0},
                }
                active = previous
                repair = ""
                if scenario in {"regional damage", "stale repair", "changed manifest"}:
                    if scenario == "changed manifest":
                        previous["manifest_sha256"] = "f" * 64
                    repair = MODULE.sha(json.dumps(previous, sort_keys=True, separators=(",", ":")).encode())
                    if scenario == "stale repair":
                        previous["snapshot"]["switched_at"] = 1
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
                        if index == 0 or scenario in {"healthy", "regional damage", "stale repair", "changed manifest"}:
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
                      mock.patch.dict(MODULE.os.environ, {"GITHUB_RUN_ID": "2", "KV_WRITE_TOKEN": "fixture",
                                                         "REPAIR_POINTER_SHA256": repair})):
                    if scenario in ("stale repair", "changed manifest"):
                        with self.assertRaisesRegex(SystemExit, "repair"):
                            MODULE.main()
                    elif scenario in ("active read throttled", "write throttled"):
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
                    "regional damage": ["chunk 0", "chunk 1", "pointer"],
                    "stale repair": [], "changed manifest": [],
                }
                self.assertEqual(written, expected[scenario])
                self.assertEqual(active["commit_sha"], new_revision if "pointer" in written else old_revision)


class SnapshotCapacityTests(unittest.TestCase):
    def test_settled_404_rechecks_only_pending_chunks_then_proves_the_whole_slot(self):
        previous = {"release_id":"1", "snapshot": {"slot": "a", "switched_at": 0}}
        missing = urllib.error.HTTPError("https://example.test", 404, "missing", {}, None)
        with (mock.patch.object(MODULE, "get", side_effect=[b"x", b"y", missing]),
              mock.patch.object(MODULE, "snapshot_file", side_effect=[b"x", b"y", b"x", missing, b"x", b"y"]),
              mock.patch.object(MODULE, "current_pointer", return_value=previous),
              mock.patch.object(MODULE.time, "sleep") as wait,
              mock.patch.object(MODULE.urllib.request, "urlopen", return_value=Response()) as send):
            layout = MODULE.stage_snapshot("b" * 40, previous, {"a": b"x", "b": b"y"}, "fixture", {})
            self.assertEqual(layout["slot"], "b")
            self.assertEqual(wait.call_args_list, [mock.call(65), mock.call(65)])
            self.assertEqual(send.call_count, 1)
            self.assertIn("slot=b&start=1&count=1", send.call_args.args[0].full_url)

    def test_candidate_must_still_match_after_propagation_before_switch(self):
        previous = {"release_id":"1", "snapshot": {"slot": "a", "switched_at": 0}}
        with (mock.patch.object(MODULE, "get", return_value=b"x"),
              mock.patch.object(MODULE, "snapshot_file", side_effect=[b"x", b"bad"]) as read_file,
              mock.patch.object(MODULE, "current_pointer", return_value=previous),
              mock.patch.object(MODULE.time, "sleep") as wait,
              mock.patch.object(MODULE.urllib.request, "urlopen") as send):
            with self.assertRaisesRegex(SystemExit, "settled"):
                MODULE.stage_snapshot("b" * 40, previous, {"sample": b"x"}, "fixture", {})
            self.assertEqual(read_file.call_count, 2)
            wait.assert_called_once_with(65)
            send.assert_not_called()

    def test_changed_pointer_during_propagation_aborts_before_switch(self):
        previous = {"release_id":"1", "snapshot": {"slot": "a", "switched_at": 0}}
        with (mock.patch.object(MODULE, "get", return_value=b"x"),
              mock.patch.object(MODULE, "snapshot_file", return_value=b"x"),
              mock.patch.object(MODULE, "current_pointer", return_value={"snapshot": {"slot": "b"}}),
              mock.patch.object(MODULE.time, "sleep"),
              mock.patch.object(MODULE.urllib.request, "urlopen") as send):
            with self.assertRaisesRegex(SystemExit, "changed"):
                MODULE.stage_snapshot("b" * 40, previous, {"sample": b"x"}, "fixture", {})
            send.assert_not_called()

    def test_repeated_release_plans_reuse_two_slots_and_ignore_unused_tails(self):
        active, keys = None, set()
        for generation in range(80):
            size = (64, 3, 1, 64)[generation % 4]
            payloads = {str(i): b"x" for i in range(size)}
            layout, chunks = MODULE.plan_snapshot(active, payloads, {"release_id": str(generation)})
            self.assertEqual(layout["slot"], "ab"[generation % 2])
            self.assertEqual(len(chunks), size)
            self.assertEqual(set(layout["files"]), set(payloads))
            for name, file in layout["files"].items():
                self.assertEqual((file["start"], file["count"]), (int(name), 1))
                keys.add((layout["slot"], file["start"]))
            active = {"snapshot": layout}
        self.assertEqual(len(keys), 128)

    def test_overflow_stops_before_staging(self):
        cases = [
            ({"item": b"x"}, {"extra": "界" * 21844}, "64 KiB"),
            ({str(i): b"x" for i in range(65)}, {}, "two-slot"),
            ({"huge": b"x" * (16 * MODULE.CHUNK_BYTES + 1)}, {}, "supported size"),
            ({"empty": b""}, {}, "supported size"),
        ]
        with mock.patch.object(MODULE.urllib.request, "urlopen") as send:
            for data, pointer, error in cases:
                with self.subTest(error=error), self.assertRaisesRegex(SystemExit, error):
                    MODULE.stage_snapshot("a" * 40, None, data, "fixture", pointer)
            send.assert_not_called()

    def test_invalid_previous_slot_cannot_select_a_destination(self):
        with self.assertRaisesRegex(SystemExit, "active slot"):
            MODULE.plan_snapshot({"snapshot": {"slot": "invalid"}}, {"x": b"x"}, {})


if __name__ == "__main__":
    unittest.main()
