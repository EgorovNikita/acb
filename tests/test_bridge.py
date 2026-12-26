"""Black-box delivery tests with independently constructed local artifacts."""

from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from acb.bridge import receive
from acb.subscription import Identity, Notice, Scope, Subscription

ROOT = Path(__file__).resolve().parents[1]
FORMAT = "depbridge/1.0.0"


def encode(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode()


def put(file, value):
    data = encode(value)
    file.write_bytes(data)
    return sha256(data).hexdigest()


def example(root: Path):
    incoming = root / "input"
    incoming.mkdir()
    facts = dict(protocol=FORMAT, facts=[
        dict(kind="requires", parent="ink", child="paper", source="policy", minimum=8,
             id="minimum", project="*", since=0, seen=0),
        dict(kind="version", component="paper", version=5, source="catalogue",
             id="installed", project="iris", since=1, seen=1),
    ])
    queries = [dict(project="iris", qid="test-81", root="ink", as_of=12, known_at=13,
                    local=dict(hidden=[], reviewed=True))]
    pair = {k: put(incoming / (k + ".json"), v) for k, v in (("facts", facts), ("queries", queries))}
    pointer = sha256(encode(pair)).hexdigest()
    start = dict(task="print", topic="stock", after_rev=7, state="waiting", read_allowed=True)

    def publication(at, token, **changes):
        item = dict(at=at, id=token, task="print", topic="stock", rev=8, kind="published",
                    qid="test-81", artifact=pointer)
        item.update(changes)
        return item

    events = [
        publication(2, "wrong", topic="color"), publication(3, "other", task="bind"),
        publication(7, "old", rev=5), publication(11, "ready"), publication(14, "ready"),
        publication(18, "same"), publication(19, "done", kind="closed"),
        publication(20, "later", rev=9), publication(21, "ready"),
    ]
    stream = dict(at_start=start, events=events)
    put(incoming / "events.json", stream)
    put(root / "config.json", dict(protocol=FORMAT))
    return stream, pointer


class ExternalInterface(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.stream, self.pointer = example(self.root)
        self.input = self.root / "input"
        self.output = self.root / "result"

    def invoke(self, good=True):
        result = subprocess.run(
            [sys.executable, "-I", "-B", str(ROOT / "bridge_run.py"),
             "--input", str(self.input), "--output", str(self.output),
             "--config", str(self.root / "config.json")],
            cwd=self.root, capture_output=True, timeout=15, check=False)
        if good:
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn(b"Traceback", result.stderr)
        self.assertFalse(self.output.exists())

    def test_exact_bytes_and_single_fetch(self):
        audit = self.invoke()
        self.assertEqual([p.name for p in self.output.iterdir()], ["events.jsonl"])
        expected = b"".join(encode(dict(at=t, action=action,
                                        qid="test-81" if t == 11 else None,
                                        fetch=self.pointer if t == 11 else None))
                            for t, action in zip([2, 3, 7, 11, 14, 18, 19, 20, 21],
                                                 "ignore ignore ignore resume ignore ignore close ignore ignore".split(),
                                                 strict=True))
        self.assertEqual((self.output / "events.jsonl").read_bytes(), expected)
        self.assertEqual(len(audit["fetches"]), 1)
        self.assertEqual(audit["input_check"], "during-fetch")
        self.assertEqual(audit["fetches"][0]["at"], 11)
        self.assertEqual(audit["fetches"][0]["artifact"], self.pointer)
        selected = json.loads((self.input / "queries.json").read_bytes())[0]
        self.assertEqual(audit["fetches"][0]["query_sha256"], sha256(encode(selected)).hexdigest())

    def test_mutated_bytes_with_same_pointer(self):
        file = self.input / "facts.json"
        file.write_bytes(file.read_bytes().replace(b'"version":5', b'"version":6'))
        self.invoke(False)

    def test_invalid_resealed_artifacts(self):
        paths = {k: self.input / (k + ".json") for k in ("facts", "queries")}
        original = {k: json.loads(p.read_bytes()) for k, p in paths.items()}
        for name, change in (
            ("boolean version", lambda f, q: f["facts"][1].update(version=False)),
            ("version", lambda f, q: f.update(protocol="unknown")),
            ("duplicate qid", lambda f, q: q.append(q[0])),
            ("bad permission", lambda f, q: q[0]["local"].update(reviewed=1)),
            ("unbound hidden", lambda f, q: q[0]["local"].update(hidden=["absent"])),
            ("component", lambda f, q: f["facts"][1].update(component="other")),
            ("unknown reference", lambda f, q: q[0].update(qid="different")),
            ("extra", lambda f, q: q[0].update(label=True)),
        ):
            with self.subTest(name=name):
                current = deepcopy(original)
                change(current["facts"], current["queries"])
                hashes = {k: put(p, current[k]) for k, p in paths.items()}
                for row in self.stream["events"]:
                    row["artifact"] = sha256(encode(hashes)).hexdigest()
                put(self.input / "events.json", self.stream)
                self.invoke(False)

    def test_invalid_streams(self):
        for field, value in (("rev", True), ("at", 7), ("at", 2.5), ("kind", "post"),
                             ("qid", "missing"), ("unexpected", "x"), ("artifact", "f" * 64)):
            with self.subTest(field=field):
                stream = deepcopy(self.stream)
                stream["events"][4][field] = value
                put(self.input / "events.json", stream)
                self.invoke(False)
        file = self.input / "events.json"
        file.write_bytes(encode(self.stream).replace(b'"rev":5', b'"rev":5,"rev":5'))
        self.invoke(False)

    def test_denial_has_no_recipient_fetch(self):
        self.stream["at_start"]["read_allowed"] = False
        put(self.input / "events.json", self.stream)
        audit = self.invoke()
        self.assertEqual(audit["input_check"], "after-routing")
        self.assertEqual(audit["fetches"], [])
        self.assertTrue(all(x["action"] == "ignore" for x in audit["deliveries"]))
        for row in (self.output / "events.jsonl").read_bytes().splitlines():
            self.assertIsNone(json.loads(row)["qid"])
            self.assertIsNone(json.loads(row)["fetch"])

    def test_nonmatching_stream_stays_idle(self):
        self.stream["events"] = self.stream["events"][:3]
        put(self.input / "events.json", self.stream)
        audit = self.invoke()
        self.assertEqual(audit["fetches"], [])
        self.assertEqual([x["action"] for x in audit["deliveries"]], ["ignore"] * 3)

    def test_invalid_input_fails_without_any_recipient_fetch(self):
        fact_file = self.input / "facts.json"
        original = fact_file.read_bytes()
        for allowed in (True, False):
            for fault in ("qid", "pointer", "malformed", "bad-shape"):
                with self.subTest(allowed=allowed, fault=fault):
                    fact_file.write_bytes(original)
                    stream = deepcopy(self.stream)
                    stream["at_start"]["read_allowed"] = allowed
                    if allowed:
                        stream["events"] = stream["events"][:3]
                    if fault == "qid":
                        stream["events"][0]["qid"] = "missing"
                    elif fault == "pointer":
                        stream["events"][1]["artifact"] = "a" * 64
                    else:
                        fact_file.write_bytes(b"{\n" if fault == "malformed" else b"{}\n")
                        hashes = {k: sha256((self.input / (k + ".json")).read_bytes()).hexdigest()
                                  for k in ("facts", "queries")}
                        for row in stream["events"]:
                            row["artifact"] = sha256(encode(hashes)).hexdigest()
                    put(self.input / "events.json", stream)
                    self.invoke(False)


class Reservation(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("o", "p", "t", "topic")
        self.gate = Subscription(self.scope, 2, expires=8)
        self.item = Notice(5, "a", "published", self.scope, 3, "f" * 64, "q")

    def test_lease_and_effect_have_distinct_lifetimes(self):
        self.assertEqual(self.gate.offer(self.item, True), "reserve")
        self.gate.release()
        retry = replace(self.item, at=6)
        self.assertEqual(self.gate.offer(retry, True), "reserve")
        self.gate.commit(retry)
        self.assertEqual(self.gate.offer(retry, True), "redelivery")
        self.assertEqual(self.gate.offer(replace(retry, id="b"), True), "old-revision")
        with self.assertRaises(ValueError):
            self.gate.commit(retry)

    def test_recheck_at_fetch(self):
        rights = iter([True, False])

        def denied(_, allowed):
            self.assertFalse(allowed)
            raise ValueError("revoked")

        with self.assertRaisesRegex(ValueError, "revoked"):
            receive(self.gate, self.item, lambda: next(rights), denied)
        self.assertIsNone(self.gate.pending)
        self.assertEqual(self.gate.cursor, 2)

    def test_owner_expiry_identity(self):
        other = replace(self.item, scope=replace(self.scope, owner="other"))
        self.assertEqual(self.gate.offer(other, True), "off-scope")
        self.assertEqual(self.gate.offer(replace(self.item, at=9), True), "expired")
        self.gate.revoked = True
        self.assertEqual(self.gate.offer(self.item, True), "revoked")
        ident = Identity()
        ident.record(self.item)
        with self.assertRaisesRegex(ValueError, "changed content"):
            ident.record(other)
