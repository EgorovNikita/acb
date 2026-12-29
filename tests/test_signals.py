import unittest

from acb.reader import decide, project
from acb.signals import Session
from signal_demo import demo


SCOPE = dict(space="parks", project="lake", task="map", topic="key")
CARD = dict(rev=1, stage="approved", source="key", owner="editor", goal="post",
            seen=1, since=1)
CUT = dict(actor="editor", now=5, as_of=5, known_at=5, until=6, read=True,
           act=True, hidden=[], journal={})


class ReaderTests(unittest.TestCase):
    def test_independent_cutoffs_and_order(self):
        later = dict(CARD, rev=2, since=4, seen=3, stage="cancelled", source="cover")
        for a, k, rev in [(4, 2, 1), (3, 3, 1), (4, 3, 2)]:
            plan = project([later, CARD], dict(CUT, as_of=a, known_at=k))
            self.assertEqual(plan["rev"], rev)
        self.assertEqual(project([], CUT), dict(rev=None, goal=None, owner=None, sources=[],
                                                stage="unknown", next="wait"))
        denied = project([], dict(CUT, read=False))
        self.assertEqual(denied, dict(rev=None, goal=None, owner=None, sources=[],
                                      stage="denied", next="stop"))
        self.assertEqual(project([CARD, later], dict(CUT, hidden=["cover"])), denied)

    def test_decisions(self):
        self.assertEqual(project([CARD], CUT)["next"], "prepare")
        for change in (dict(until=5), dict(act=False), dict(actor="other"),
                       dict(journal={"post": "done"})):
            self.assertEqual(project([CARD], dict(CUT, **change))["next"], "stop")
        for stage in ("proposed", "approved", "executed", "cancelled"):
            self.assertEqual(project([dict(CARD, stage=stage)],
                                     dict(CUT, journal={"post": "pending"}))["next"], "reconcile")
        for rev in (0, True, 1.5):
            with self.assertRaises(ValueError):
                project([dict(CARD, rev=rev)], CUT)


class SignalTests(unittest.TestCase):
    def setUp(self):
        self.session = Session(SCOPE, "editor", until=6, reserve=4)
        self.step = self.session.receiver.step
        self.step("access", 0, read=True, act=True)
        self.step("put", 1, **CARD)

    def hint(self, **changes):
        event = dict(SCOPE, epoch=0, id="first", rev=1, level="critical", ref="key", expires=6)
        return self.step("notify", 1, **dict(event, **changes))["action"]

    def test_reorder_loss_stale(self):
        rows = list(demo("reordered"))
        self.assertEqual([r["route"] for r in rows if "route" in r], ["resume", "ignore", "ignore"])
        self.assertEqual([r["plan"]["next"] for r in rows if "plan" in r], ["wait", "prepare"])
        rows = list(demo("lost"))
        self.assertEqual((rows[-2]["reason"], rows[-1]["at"], rows[-1]["writes"]), ("reserve", 4, 1))
        rows = list(demo("stale"))
        self.assertEqual(rows[-2]["observed"], dict(stage="cancelled", rev=3))
        self.assertEqual(rows[-1], dict(status="refused", at=4, writes=0))

    def test_scope_and_revocation(self):
        for key in SCOPE:
            self.assertEqual(self.hint(**{key: "other"}), "ignore")
        self.assertIsNone(self.session.inspect(1))
        self.assertEqual(self.hint(), "resume")
        self.step("access", 2, read=False, act=True)
        self.assertIsNone(self.session.inspect(2))
        self.assertEqual(self.session.inspect(4)["plan"]["stage"], "denied")
        self.assertIsNone(self.session.inspect(5))

    def test_input_boundary(self):
        self.hint()
        self.step("put", 2, **dict(CARD, rev=2, since=5, seen=2, source="future"))
        received = []

        def capture(view):
            received.append(view)
            return decide(view)

        self.session.inspect(2, capture)
        self.assertEqual(received, [dict(stage="approved", goal="post", owner="editor",
                                         rev=1, sources=["key"], actor="editor", act=True,
                                         receipt=None)])
        self.assertIsNone(self.session.inspect(4))
        self.session.hidden.add("future")
        self.session.inspect(5, capture, intake=True)
        self.assertEqual(received[-1], dict(stage="denied", goal=None, owner=None,
                                            rev=None, sources=[], actor="editor", act=False,
                                            receipt=None))

    def test_strict_proposals_and_recheck(self):
        plan = self.session.inspect(1, intake=True)["plan"]
        for change in (dict(extra=0), dict(rev=True), dict(sources="key"),
                       dict(next="apply"), dict(stage="other")):
            with self.assertRaises(ValueError):
                self.session.accept(1, dict(plan, **change))
        for change in (dict(sources=["other"]), dict(next="stop"), dict(rev=2),
                       dict(stage="cancelled"), dict(owner="other"), dict(goal="other")):
            self.assertEqual(self.session.accept(1, dict(plan, **change)), "refused")
        self.assertEqual(self.session.accept(6, plan), "refused")
        self.assertFalse(self.session.receiver.audit)

    def test_receipt_and_replay(self):
        plan = self.session.inspect(1, intake=True)["plan"]
        self.assertEqual(self.session.accept(1, plan), "applied")
        self.assertEqual(self.session.accept(2, plan), "refused")
        self.assertEqual(sum(r["writes"] for r in self.session.receiver.audit), 1)
