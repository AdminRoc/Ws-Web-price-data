"""Offline capacity experiment. Never imports a live pointer or publishes bytes."""
import gzip
import json
import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import publish_snapshot_copy as copy

LIMIT = copy.PART_LIMIT
MAGIC = b"WSG2"
HEADER = len(MAGIC) + 4 + 32


def stage(data):
    head, tail = copy.parts(data)
    return [("head", head)] if tail is None else [("tail", tail), ("head", head)]


def recover(store, expected):
    head = store.get("head", b"")
    if len(head) > LIMIT:
        return None
    if len(head) == LIMIT and head.startswith(MAGIC):
        length = int.from_bytes(head[4:8], "big")
        if not LIMIT < length <= copy.MAX_COPY:
            return None
        tail = store.get("tail", b"")
        if not tail.startswith(b"WST2" + head[8:HEADER]):
            return None
        tail = tail[36:]
        if len(tail) != length - LIMIT + HEADER:
            return None
        data = head[HEADER:] + tail
        if copy.sha(data) != head[8:HEADER].hex():
            return None
    else:
        data = head
    if len(data) < 36 or copy.sha(data[32:]) != data[:32].hex():
        return None
    offset = 36 + int.from_bytes(data[32:36], "big")
    meta = json.loads(data[36:offset])
    if meta["rev"] != expected["commit_sha"] or meta["slot"] != expected["snapshot"]["slot"]:
        return None
    raw = gzip.decompress(data[offset:])
    return raw if copy.sha(raw) == expected["snapshot"]["files"][copy.TARGET]["sha256"] else None


def sample(raw):
    file = dict(start=0, count=(len(raw)+copy.CHUNK-1)//copy.CHUNK, sha256=copy.sha(raw))
    pointer = dict(commit_sha="a"*40, release_id="1",
                   snapshot=dict(slot="b", switched_at=123, files={copy.TARGET:file}))
    return pointer, copy.pack(pointer, raw)


class SplitCapacityTests(unittest.TestCase):
    def test_limit_and_rejection(self):
        for n in [LIMIT-1, LIMIT, LIMIT+1, copy.MAX_COPY]:
            writes = stage(bytes(n))
            self.assertEqual(len(writes), 1 if n <= LIMIT else 2)
            self.assertTrue(all(len(part) <= LIMIT for _, part in writes))
        with self.assertRaises(ValueError):
            stage(bytes(copy.MAX_COPY+1))

    def test_producer_bytes_and_interrupted_switch(self):
        raw = b"a" * (copy.CHUNK*7)
        previous, old = sample(raw)
        store = dict(stage(old))
        self.assertEqual(recover(store, previous), raw)
        for seed in [1, 2]:
            new = random.Random(seed).randbytes(1_150_000) + raw
            pointer, data = sample(new)
            writes = stage(data)
            self.assertEqual([k for k, _ in writes], ["tail", "head"])
            store.update(writes[:1])
            self.assertIsNone(recover(store, pointer))
            if seed == 1:
                self.assertEqual(recover(store, previous), raw)
            else:
                self.assertIsNone(recover(store, previous))
            store.update(writes)
            self.assertEqual(recover(store, pointer), new)
            self.assertIsNone(recover(store, dict(pointer, commit_sha="e"*40)))
            for tail in [b"", store["tail"][:-1], bytes(len(store["tail"]))]:
                self.assertIsNone(recover(dict(store, tail=tail), pointer))
            self.assertIsNone(recover(dict(store, head=bytes(LIMIT)), pointer))
            previous = pointer
        store.update(stage(old))
        self.assertEqual(recover(store, sample(raw)[0]), raw)
