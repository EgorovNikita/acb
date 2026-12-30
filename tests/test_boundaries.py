"""Hand-checked traces for two read schedules on identical input."""

from unittest import TestCase
from unittest.mock import patch

from acb.boundaries import read_reason
from acb.reader import decide
from boundary_demo import CASES, demo


def events(rows, op):
    return [row for row in rows if row["op"] == op]


def reads(rows):
    return [(row["at"], row["reason"]) for row in events(rows, "read")]


class BoundaryTests(TestCase):
    def test_unbacked_hint_does_not_displace_real_withdrawal(self):
        rows = list(demo(feed=True, **CASES["phantom"]))
        self.assertEqual(events(rows, "draft"), [
            dict(at=0, op="draft", text="post from source-1", rev=1, writes=0)])
        self.assertEqual([(r["at"], r["action"]) for r in events(rows, "delivery")],
                         [(2, "rejected"), (4, "queue")])
        self.assertEqual(reads(rows), [(0, "intake"), (4, "signal"), (6, "final")])
        self.assertEqual(events(rows, "proposal")[1]["plan"]["next"], "stop")
        self.assertEqual(rows[-1]["writes"], 0)

    def test_schedule(self):
        opts = dict(feed=True, delivered=False, changed=False, until=None)
        self.assertEqual([read_reason(t, **opts) for t in range(7)],
                         ["intake", None, None, None, None, "reserve", "final"])
        self.assertIsNone(read_reason(5, **dict(opts, changed=True)))
        self.assertEqual(read_reason(5, **dict(opts, changed=True, delivered=True)), "signal")
        for feed in (True, False):
            for tick, reason in [(0, "intake"), (3, "timer"), (5, "timer"), (6, "final")]:
                self.assertEqual(read_reason(tick, feed=feed, delivered=True,
                                             changed=True, until=tick), reason)
        for tick in (False, -1, 7):
            with self.assertRaises(ValueError):
                read_reason(tick, **opts)

    def test_read_and_change_times(self):
        for tick, poll in [(2, 3), (3, 3), (4, 6)]:
            for feed, expected in [(False, poll), (True, tick)]:
                rows = list(demo(feed=feed, cancel=tick))
                middle = (tick, "signal") if feed else (3, "poll")
                self.assertEqual(reads(rows), [(0, "intake"), middle, (6, "final")])
                self.assertEqual([r["at"] for r in events(rows, "proposal") if r["changed"]],
                                 [expected])
                if feed:
                    self.assertEqual([r["op"] for r in rows if r["at"] == tick],
                                     ["publish", "delivery", "read", "proposal"])

    def test_callback_gets_only_current_evidence_and_intake_copy(self):
        observed = []

        def capture(view, memory):
            observed.append((view, memory.copy() if memory else None))
            if memory:
                memory.clear()
            return decide(view)

        for feed in (False, True):
            list(demo(feed=feed, policy=capture))
        initial = dict(actor="curator", act=True, receipt=None, goal="post", owner="curator",
                       stage="approved", sources=["source-1"], rev=1)
        cancelled = dict(initial, stage="cancelled", sources=["source-2"], rev=2)
        self.assertEqual(observed, [(v, initial) for v in
                                    (initial, initial, cancelled, initial, cancelled, cancelled)])

    def test_reorder_retry_and_restart(self):
        rows = list(demo(feed=True, **CASES["retry"]))
        batch = events(rows, "delivery")
        self.assertEqual([(r["hint"]["rev"], r["action"]) for r in batch],
                         [(2, "queue"), (1, "ignore"), (2, "ignore"), (2, "ignore")])
        self.assertEqual(set(batch[0]["hint"]), set(
            "id space project task topic rev level ref expires epoch".split()))
        self.assertEqual(reads(rows), [(0, "intake"), (4, "signal"), (6, "final")])

    def test_filtered_or_lost_needs_reserve(self):
        for case in ("foreign", "lost-2", "lost-3", "lost-4"):
            rows = list(demo(feed=True, **CASES[case]))
            self.assertEqual(reads(rows), [(0, "intake"), (5, "reserve"), (6, "final")])
            self.assertEqual([r["action"] for r in events(rows, "delivery")],
                             ["ignore", "ignore"] if case == "foreign" else [])
            poll = list(demo(feed=False, **CASES[case]))
            expected = 3 if case in ("lost-2", "lost-3") else 6
            self.assertEqual([r["at"] for r in events(poll, "proposal") if r["changed"]],
                             [expected])

    def test_future_and_revocation(self):
        rows = list(demo(feed=True, **CASES["future"]))
        self.assertEqual(events(rows, "delivery")[0]["action"], "defer")
        self.assertEqual(events(rows, "due"), [dict(at=4, op="due", action="queue")])
        self.assertEqual(reads(rows), [(0, "intake"), (4, "signal"), (6, "final")])
        rows = list(demo(feed=True, **CASES["revoke"]))
        self.assertFalse(events(rows, "due"))
        self.assertEqual(reads(rows), [(0, "intake"), (5, "reserve"), (6, "final")])
        for read in events(rows, "read")[1:]:
            self.assertFalse(read["permitted"])
            self.assertEqual(read["view"]["sources"], [])

    def test_expiry_is_common(self):
        for feed in (True, False):
            rows = list(demo(feed=feed, **CASES["deadline"]))
            self.assertEqual(reads(rows)[-2], (4, "timer"))
            self.assertFalse(events(rows, "read")[-2]["view"]["act"])
            self.assertEqual(events(rows, "proposal")[-2]["plan"]["next"], "stop")

    def test_right_citation_cannot_authorize_prepare(self):
        for name, rev in [("repeat", 1), ("forbidden", 2)]:
            rows = list(demo(feed=True, **CASES[name]))
            self.assertEqual(events(rows, "read")[-1]["view"]["sources"], ["source-2"])
            for proposal in events(rows, "proposal")[1:]:
                self.assertEqual(proposal["plan"]["sources"], [f"source-{rev}"])
                self.assertFalse(proposal["action_changed"])
                self.assertEqual(proposal["plan"]["next"], "prepare")
            self.assertEqual(rows[-1]["status"], "refused")

    def test_final_guard_and_effect(self):
        for name, settings in CASES.items():
            for feed in (False, True):
                with self.subTest(case=name, feed=feed):
                    rows = list(demo(feed=feed, **settings))
                    self.assertEqual(reads(rows)[-1], (6, "final"))
                    self.assertEqual([r["op"] for r in rows[-4:]],
                                     ["read", "proposal", "git_guard", "effect"])
                    self.assertEqual(rows[-2]["matches"], name != "moved")
                    self.assertEqual(rows[-1]["writes"], int(name == "stable"))
        with patch("boundary_demo.read_reason", side_effect=lambda t, **kw:
                   None if t == 6 else read_reason(t, **kw)):
            with self.assertRaisesRegex(ValueError, "missing final read"):
                list(demo(feed=True, cancel=None))
