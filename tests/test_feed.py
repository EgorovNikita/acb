"""Offline receiver, policy and counterfactual controls."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest import TestCase
from unittest.mock import patch

from acb.codec import digest, line, parse
from acb.comparison import compare, panel_rows, score
from acb.feed import Receiver, replay
from acb.panel import SCOPE, Trial, card, notice, simulate
from acb.policy import Settings
from acb.scenarios import Case
from acb.measure import measure
from acb.experiment import execute

BASE = Trial("busy", 6, "normal", False, 0, "approve")


class SubscriptionTests(TestCase):
    def setUp(self):
        self.r = Receiver(SCOPE, "client", "waiting", 1)
        self.step = self.r.step
        self.step("access", 0, read=True, act=True)
        self.step(**card(1, 1, "approved"))
        self.step(**card(2, 2, "approved"))

    def send(self, at=3, **updates):
        return self.step("notify", at, **notice(2, **updates))["action"]

    def attempt(self, at=5, actor="client", rev=2, lose=False):
        return self.step("attempt", at, actor=actor, goal="build", rev=rev, lose_reply=lose)

    def test_digest_and_warning_are_passive(self):
        self.assertEqual(self.send(level="info"), "digest")
        self.assertIsNone(self.r.release(4, safe=True))
        self.assertEqual(self.r.release(4, reading=True), "source-2")
        self.step(**card(5, 3, "approved"))
        self.assertEqual(self.step("notify", 6, **notice(3, level="warning"))["action"], "queue")
        self.assertIsNone(self.r.release(7, reading=True))
        self.assertEqual(self.r.release(8, safe=True), "source-3")
        self.assertEqual(self.r.state["mode"], "waiting")

    def test_revoke_after_dispatch(self):
        self.send()
        self.step("access", 4, read=False, act=True)
        with patch.object(self.r, "_current", side_effect=AssertionError):
            self.assertIsNone(self.r.release(5, safe=True))
            self.assertEqual(self.attempt(), "denied")
            self.assertEqual(self.step("read", 5, as_of=1, known_at=1)["sources"], [])
            self.assertEqual(self.send(6, id="late"), "ignore")
        self.step("access", 7, read=True, act=True)
        self.assertIsNone(self.r.release(8, safe=True))

    def test_noise_expiry_close(self):
        for k in SCOPE:
            self.assertEqual(self.send(**{k: "sibling"}), "ignore")
        self.assertEqual(self.send(expires=3), "ignore")
        self.assertEqual(self.send(id="fresh", expires=5), "resume")
        self.assertIsNone(self.r.release(5, safe=True))
        self.r.close()
        self.step(**card(6, 3, "approved"))
        self.assertEqual(self.step("notify", 7, **notice(3))["action"], "ignore")

    def test_crash_before_and_after_cursor(self):
        # Drop a real offer just before its commit, then redeliver.
        before = line(self.r.state)
        self.send()
        self.r.state = parse(before)
        self.step("restart", 4)
        self.assertEqual(self.send(5), "resume")
        self.step("restart", 6)
        self.assertEqual(self.send(7), "ignore")
        self.assertEqual(self.send(8, id="second"), "ignore")
        self.assertEqual(self.r.release(9, safe=True), "source-2")
        self.assertIsNone(self.r.release(9, safe=True))
        with self.assertRaises(ValueError):
            self.send(10, ref="changed")

    def test_supersession_and_temporal_read(self):
        self.send()
        self.step(**dict(card(4, 3, "cancelled"), since=2))
        self.assertIsNone(self.r.release(5, safe=True))
        self.assertEqual(self.step("read", 6, as_of=2, known_at=3)["next"], "prepare")
        self.assertEqual(self.step("read", 7, as_of=2, known_at=4)["next"], "stop")
        self.assertEqual(self.attempt(8), "stale")

    def test_unknown_reconcile(self):
        self.assertEqual(self.attempt(lose=True), "unknown")
        self.step("restart", 6)
        self.assertEqual(self.step("read", 7, as_of=7, known_at=7)["next"], "reconcile")
        self.assertEqual(self.attempt(8), "pending")
        self.step("reconcile", 9, goal="build")
        self.assertEqual(self.attempt(10), "duplicate")
        self.assertEqual(sum(r["writes"] for r in self.r.audit), 1)

    def test_two_owners_race_with_handover(self):
        self.assertEqual(self.step("read", 3, as_of=3, known_at=3)["next"], "prepare")
        gate = Barrier(2)

        def transfer():
            gate.wait(timeout=5)
            self.step(**dict(card(4, 3, "approved"), owner="peer"))
            return self.attempt(5, "peer", 3)

        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(transfer)
            gate.wait(timeout=5)
            first = self.attempt(4)
            self.assertIn((first, result.result()), [("applied", "duplicate"), ("stale", "applied")])
        self.assertEqual(sum(r["writes"] for r in self.r.audit), 1)

    def test_preexisting_execution_survives_reapproval(self):
        self.step(**card(3, 3, "executed"))
        self.step(**card(4, 4, "approved"))
        self.assertEqual(self.attempt(rev=4), "duplicate")
        self.assertEqual(self.r.audit[-1]["writes"], 0)

    def test_bad_inputs(self):
        for v in (False, 1.0, -1, 2**53):
            with self.assertRaises(ValueError):
                self.attempt(rev=v)
        with self.assertRaises(ValueError):
            self.send(command="arbitrary")
        with self.assertRaises(ValueError):
            self.step(**card(2, 2, "cancelled"))
        with self.assertRaises(ValueError):
            parse(b'{"op":"access","op":"attempt"}')
        with self.assertRaises(ValueError):
            replay(dict(scope=SCOPE, case="x", actor="client", mode="busy", cursor=1,
                        steps=[card(2, 1, "approved"), card(1, 2, "approved")]))
        self.assertEqual(self.r.audit, [])


class PriceTests(TestCase):
    def test_one_alarm(self):
        prefixes = []
        for lost, mode, cost, end in [(False, "subscribe", 46, 3), (False, "reserve", 46, 3),
                                     (True, "subscribe", 58, None), (True, "reserve", 62, 11)]:
            c, s = Case("waiting", variant=lost), Settings(mode)
            b = execute(c, s)
            m = measure(b, c, s)["metrics"]
            self.assertEqual((m["cost"], m["resolved_at"]), (cost, end))
            rows = b["trace"]["operations"]
            if mode == "reserve":
                prefixes.append([r for r in rows if r["tick"] < 3])
                self.assertEqual([r["reason"] for r in rows if r["op"] == "inspect"],
                                 ["intake", "reserve" if lost else "fetch"])
                self.assertEqual(sum(r["op"] == "cancel" for r in rows), int(not lost))
        self.assertEqual(*prefixes)

    def test_buffered_signal_and_changed_future(self):
        traces = [simulate(replace(BASE, history=h), "reserve")
                  for h in ("approve", "done", "quiet")]
        self.assertEqual(len({digest([r for r in t["operations"] if r["tick"] < 3])
                              for t in traces}), 1)
        self.assertEqual([score(t)["writes"] for t in traces], [1, 0, 0])
        self.assertEqual(score(traces[0])["from_signal"], 1)
        for mode, expected in (("subscribe", 1), ("reserve", 0)):
            m = score(simulate(replace(BASE, channel="lost"), mode))
            self.assertEqual((m["misses"], m["final"]), (expected, 1))

    def test_resealed_mutation(self):
        def sample():
            for record in panel_rows():
                yield record
                if record["trace"]["mode"] == "reserve":
                    break

        with TemporaryDirectory() as tmp, patch("acb.comparison.original", return_value=[]), \
                patch("acb.comparison.original_summary", return_value={}), \
                patch("acb.comparison.panel_rows", sample):
            d = Path(tmp) / "control"
            compare(d)
            compare(d, check=True)
            path = d / "panel.jsonl"
            rows = list(map(parse, path.read_bytes().splitlines()))
            rows[0]["trace"]["operations"][0]["cost"] = 0
            rows[0]["sha256"] = digest(rows[0]["trace"])
            path.write_bytes(b"".join(map(line, rows)))
            with self.assertRaisesRegex(ValueError, "changed panel"):
                compare(d, check=True)
