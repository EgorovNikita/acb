"""Synthetic controls for effective-time routing, revocation and receipts."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest import TestCase

from acb.codec import line
from acb.panel import SCOPE, card, notice
from acb.taskflow import Receiver
from taskflow_demo import demo

IGNORE = dict(action="ignore", ref=None)
DEFER = dict(action="defer", ref=None)


class TaskflowTests(TestCase):
    def setUp(self):
        self.r = Receiver(SCOPE, "client", "waiting", 1)
        self.step = self.r.step
        self.step("access", 0, read=True, act=True)
        self.step(**card(1, 2, "approved"))

    def send(self, at=1, rev=2, epoch=0, **updates):
        return self.step("notify", at, epoch=epoch, **notice(rev, **updates))

    def attempt(self, at, rev, lose=False, **fields):
        return self.step("attempt", at, goal="build", rev=rev, lose_reply=lose, **fields)

    def test_demo_two_changes(self):
        rows = list(demo())
        self.assertEqual([(r["at"], r["plan"]["next"]) for r in rows if "plan" in r],
                         [(2, "prepare"), (4, "stop")])
        self.assertEqual(rows[-1]["writes"], 0)

    def test_future_allows_lower_revision_and_restarts(self):
        self.step(**dict(card(1, 3, "cancelled"), since=5))
        self.assertEqual(self.send(rev=3), DEFER)
        self.assertEqual(self.send(rev=3, id="retry"), IGNORE)
        self.assertIsNone(self.r.fetch(1))
        self.assertEqual(self.r.state["cursor"], 1)
        self.assertEqual(self.send()["action"], "resume")
        self.step("restart", 2)
        self.assertEqual(self.send(2, 3), IGNORE)
        self.assertEqual(self.r.fetch(2)["next"], "prepare")
        self.assertEqual(self.r.due(4), [])
        self.assertEqual(self.r.due(5), [dict(action="interrupt", ref="source-3")])
        self.step("restart", 5)
        self.assertEqual(self.r.due(5), [])
        self.assertEqual(self.r.fetch(5)["next"], "stop")
        self.assertIsNone(self.r.fetch(5))

    def test_simultaneous_numeric_order_and_supersession(self):
        for rev in (9, 10):
            self.step(**dict(card(1, rev, "approved"), since=2))
            self.assertEqual(self.send(rev=rev), DEFER)
        self.assertEqual(self.r.due(2), [dict(action="resume", ref="source-10"), IGNORE])
        self.assertEqual(self.r.state["cursor"], 10)
        self.step(**dict(card(2, 11, "approved"), since=4))
        self.assertEqual(self.send(2, 11), DEFER)
        self.step(**card(4, 12, "cancelled"))
        self.assertEqual(self.r.due(4), [IGNORE])
        self.assertEqual(self.send(4, 11, id="again"), IGNORE)
        self.assertIsNone(self.r.fetch(4))

    def test_expired_timer_and_replacement(self):
        self.step(**dict(card(1, 3, "approved"), since=4))
        self.assertEqual(self.send(rev=3, expires=4), DEFER)
        self.assertEqual(self.r.due(4), [IGNORE])
        self.assertEqual(self.r.state["cursor"], 1)
        self.assertEqual(self.send(4, 3, id="fresh")["action"], "resume")
        self.assertIsNone(self.r.release(12, safe=True))

    def test_replace_expired_notice_before_due(self):
        self.step(**dict(card(1, 3, "approved"), since=5))
        self.assertEqual(self.send(rev=3, expires=2), DEFER)
        self.assertEqual(self.send(2, 3, id="replacement"), DEFER)
        self.step("restart", 3)
        self.assertEqual(self.r.due(5), [IGNORE, dict(action="resume", ref="source-3")])
        self.assertEqual(self.r.due(5), [])

    def test_new_binding_can_reuse_id_and_close_is_terminal(self):
        self.send()
        self.step("access", 2, read=False, act=False)
        self.assertEqual(self.send(2, level="warning"), IGNORE)
        self.step("access", 2, read=True, act=True)
        self.r.bind(1)
        self.assertEqual(self.send(2, epoch=1)["action"], "interrupt")
        self.r.close()
        self.step("access", 2, read=True, act=True)
        self.assertEqual(self.step("read", 2, as_of=2, known_at=2)["stage"], "denied")
        self.assertEqual(self.attempt(2, 2), "denied")

    def test_revocation_clears_buffer_and_alarm(self):
        self.step(**dict(card(1, 3, "cancelled"), since=4))
        self.send(rev=3)
        self.send()
        for at in (2, 3):
            self.step("access", at, read=False, act=True)
        self.assertEqual(self.r.state["epoch"], 1)
        self.r.bind(1)
        self.step("restart", 3)
        self.step("access", 3, read=True, act=True)
        self.r.bind(0)
        self.assertIsNone(self.r.fetch(3))
        self.assertEqual(self.r.due(4), [])
        self.assertEqual(self.send(4, 3, epoch=1, id="new"), IGNORE)
        self.step("bind", 4, epoch=1)
        self.assertEqual(self.r.state["cursor"], 0)
        self.assertEqual(self.send(4, 3, id="old"), IGNORE)
        self.assertEqual(self.send(4, 3, epoch=1, id="new")["action"], "interrupt")
        self.r.bind(1)
        self.assertEqual(self.r.state["cursor"], 3)
        self.r.close()
        self.assertIsNone(self.r.release(4, safe=True))
        self.assertEqual(self.send(4, 3, epoch=1, id="last"), IGNORE)

    def test_passive_levels_and_filtering(self):
        for k in SCOPE:
            self.assertEqual(self.send(**{k: "sibling"}), IGNORE)
        self.assertEqual(self.send(expires=1), IGNORE)
        self.assertEqual(self.send(level="info")["action"], "digest")
        self.assertIsNone(self.r.fetch(1))
        self.assertIsNone(self.r.release(1, safe=True))
        self.assertEqual(self.r.release(1, reading=True), "source-2")
        self.step(**card(2, 3, "approved"))
        self.assertEqual(self.send(2, 3, level="warning")["action"], "queue")
        self.assertIsNone(self.r.release(2, reading=True))
        self.step(**card(3, 4, "cancelled"))
        self.assertIsNone(self.r.release(3, safe=True))
        self.assertEqual(self.r.state["mode"], "waiting")

    def test_new_source_even_when_verdict_unchanged(self):
        changes = []
        for tick, stage in enumerate(("approved", "approved", "cancelled"), 1):
            self.step(**card(tick, tick + 1, stage))
            self.send(tick, tick + 1)
            view = self.r.fetch(tick)
            changes.append((view["next"], view["sources"]))
        self.assertEqual(changes, [("prepare", ["source-2"]), ("prepare", ["source-3"]),
                                   ("stop", ["source-4"])])

    def test_race_after_read_and_before_write(self):
        self.assertEqual(self.step("read", 1, as_of=1, known_at=1)["next"], "prepare")
        self.step(**dict(card(2, 3, "approved"), owner="peer"))
        self.assertEqual(self.attempt(2, 2), "stale")
        self.assertEqual(self.attempt(2, 3), "other_owner")
        self.step("access", 2, read=True, act=False)
        self.assertEqual(self.attempt(2, 3), "denied")
        self.assertEqual([row["writes"] for row in self.r.audit], [0, 0, 0])

    def test_concurrent_retries_and_handover(self):
        gate = Barrier(2)

        def write():
            gate.wait(timeout=5)
            return self.attempt(1, 2, lose=True)

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual([f.result() for f in [pool.submit(write) for _ in range(2)]],
                                  ["unknown", "pending"])
        self.send()
        self.r.handover("peer")
        self.step("restart", 2)
        self.assertIsNone(self.r.fetch(2))
        self.step("access", 2, read=True, act=True)
        self.step(**dict(card(2, 3, "approved"), owner="peer"))
        self.assertEqual(self.attempt(2, 3), "pending")
        self.step("reconcile", 2, goal="build")
        self.assertEqual(self.attempt(2, 3, actor="peer"), "duplicate")
        self.assertEqual(sum(row["writes"] for row in self.r.audit), 1)

    def test_invalid_input_never_mutates_state(self):
        for value in (False, 1.0, -1, 2**53):
            for call in (self.r.due, self.r.fetch, self.r.release, self.r.bind):
                with self.assertRaises(ValueError):
                    call(value)
        before = line(self.r.state)
        for call in (lambda: self.send(rev=0), lambda: self.send(ref="mismatch"),
                     lambda: self.send(rev=9), lambda: self.send(id="a b"),
                     lambda: self.send(id="α"), lambda: self.send(epoch=True),
                     lambda: self.step("notify", 1, **notice(2)),
                     lambda: self.send(extra="field"), lambda: self.attempt(1, 2, actor="peer"),
                     lambda: self.step(**dict(card(1, 3, "approved"), owner=None)),
                     lambda: self.step(**card(1, 2, "cancelled")),
                     lambda: self.step("access", 1, read=0, act=True)):
            with self.assertRaises(ValueError):
                call()
            self.assertEqual(line(self.r.state), before)
        self.assertEqual(self.r.audit, [])
        self.send()
        self.step("restart", 2)
        self.assertEqual(self.send(2), IGNORE)
        before = line(self.r.state)
        with self.assertRaises(ValueError):
            self.send(2, level="warning")
        self.assertEqual(line(self.r.state), before)
