"""Counterexamples and arithmetic controls, independent of reference scores."""

from dataclasses import fields, replace
from itertools import product
import json
import unittest

from acb.codec import digest, line
from acb.engine import Engine
from acb.experiment import execute
from acb.measure import measure, summarize
from acb.policy import Intake, MODES, Settings
from acb.scenarios import Case, FAMILIES, HORIZON, TARGET, design, generate


def observed(case, mode, period=2, capacity=4096):
    settings = Settings(mode, period, capacity)
    bundle = execute(case, settings)
    stats = measure(bundle, case, settings)["metrics"]
    return stats, bundle["trace"]["operations"]


class Model(unittest.TestCase):
    def test_grid_size_and_twins(self):
        cases = list(design())
        self.assertEqual(len(set(cases)), 240)
        main = [c for c in cases if c.panel == "primary"]
        for family in FAMILIES:
            family_cases = [c for c in main if c.family == family]
            self.assertEqual(len(family_cases), 48)
            # Ignore labels and unused switches when counting actual histories.
            unique = set()
            for c in family_cases:
                snap = generate(c).snapshot()
                del snap["case"]
                unique.add(digest(snap))
            self.assertGreaterEqual(len(unique), 8)
        for c in cases[-48:]:
            a, b = generate(c).snapshot(), generate(replace(c, repair=1)).snapshot()
            a["case"]["repair"] = 1
            self.assertEqual(a, b)

    def test_published_including_stale_retelling(self):
        for stale, mode in product((False, True), MODES):
            m, events = observed(Case("published", variant=stale), mode)
            self.assertEqual((m["resolved_at"], m["inspect"], m["resume"], m["switch"],
                              m["model"], m["success"]), (0, 1, 0, 0, 0, 1))
            self.assertNotEqual(next(r["answer"] for r in events if r["op"] == "apply"), "legacy")
            if mode != "broadcast":
                self.assertEqual(m["cost"], 8 + int(stale))

    def test_manual_poll_cost_and_pause_crossover(self):
        # Timer checks are 3 + 2. Every additional unresolved tick costs 2.
        for long, polls, poll_total, sub_total in ((False, 2, 44, 46), (True, 5, 71, 58)):
            case = Case("waiting", long_pause=long)
            poll, _ = observed(case, "read")
            sub, _ = observed(case, "subscribe")
            self.assertEqual((poll["polls"], poll["poll_cost"]), (polls, 5 * polls))
            self.assertEqual((poll["cost"], sub["cost"]), (poll_total, sub_total))
            self.assertEqual(poll["resolved_at"] - sub["resolved_at"], 1)
            self.assertEqual(sub["queue_peak"], 1)
            self.assertEqual(sub["restored_bytes"], 104)
            self.assertEqual(sub["inserted_bytes"], 146 + 96)

    def test_independent_broadcast_cost_queue_and_deadline(self):
        # Three eligible endpoints times two simultaneous deliveries at tick 4.
        m, rows = observed(Case("waiting"), "broadcast")
        self.assertEqual((m["deliver"], m["queue_peak"], m["resolved_at"]), (16, 6, 3))
        self.assertEqual(m["actors"], dict(bus=32, client=32, clock=6, driver=0,
                                           neighbor=4, observer=11, producer=18))
        self.assertEqual(m["cost"], 103)
        self.assertEqual(m["model"], 0)
        self.assertEqual(m["ack"], 1)
        self.assertEqual(m["apply"], 1)
        self.assertTrue(any(r.get("reason") == "old-revision" for r in rows))
        self.assertTrue(any(r["tick"] == HORIZON and r.get("reason") == "closed" for r in rows))

    def test_no_signal_means_failure_even_at_zero_context(self):
        lost = Case("waiting", variant=True)
        for mode in ("subscribe", "broadcast"):
            m, _ = observed(lost, mode)
            self.assertEqual((m["omitted"], m["missed_signals"], m["success"],
                              m["resume"], m["ack"], m["wait"]), (1, 1, 0, 0, 0, 17))
            self.assertGreater(m["cost"], 0)
        s = Settings("subscribe")
        scores = summarize([measure(execute(lost, s), lost, s)])
        self.assertIsNone(scores["cost_per_success"])
        self.assertIsNone(scores["noise_share"])
        self.assertIsNone(scores["mean_resolution"])
        self.assertEqual((scores["assignments"], scores["missed_share"]), (1, 1))
        poll, _ = observed(lost, "read")
        self.assertEqual(poll["success"], 1)

    def test_order_is_explicit_and_archive_is_free_of_new_reasoning(self):
        for mode in MODES:
            missing, rows = observed(Case("handoff"), mode)
            archived, _ = observed(Case("handoff", variant=True), mode)
            self.assertEqual((missing["start"], missing["resume"], missing["model"],
                              missing["switch"], missing["work"]), (2, 1, 1, 0, 2))
            self.assertEqual((archived["start"], archived["model"], archived["work"]), (0, 0, 0))
            self.assertEqual([r["label"] for r in rows if r["op"] == "restore"],
                             ["order", "checkpoint"])
            self.assertFalse(any(r.get("ref") == "question" for r in rows))

    def test_repair_avoided_only_with_information(self):
        blind = Case("collision", long_pause=True, repair=4)
        aware = replace(blind, variant=True)
        asked, _ = observed(aware, "ask")
        for c, mode in ((blind, "ask"), (blind, "read"), (aware, "read")):
            m, _ = observed(c, mode)
            self.assertEqual((m["resolved_at"], m["redo"], m["late"], m["success"]), (14, 4, 1, 0))
            self.assertEqual(m["unproductive_switches"], 2 * int(mode == "ask"))
        self.assertEqual((asked["switch"], asked["send"], asked["deliver"], asked["resolved_at"],
                          asked["redo"], asked["success"]), (2, 2, 2, 10, 0, 1))
        self.assertEqual(asked["model"], 0)

    def test_no_rights_from_topic_or_another_owner(self):
        for mode in ("subscribe", "broadcast"):
            _, rows = observed(Case("waiting", outage=True, overlap=True, noise=3), mode)
            for r in rows:
                if r["op"] not in ("insert", "restore"):
                    continue
                self.assertNotIn("elsewhere", r["frame"])
                if r["actor"] != "neighbor":
                    self.assertNotIn("foreign", r["frame"])
                else:
                    self.assertEqual(json.loads(r["frame"])["request"], "foreign")
                if r["actor"] == "client":
                    self.assertNotEqual(r["tick"], 3)
            self.assertEqual([r["tick"] for r in rows if r["op"] == "resume"], [4])

    def test_revoke_expiry_and_permission_gap(self):
        for mode in ("subscribe", "broadcast"):
            for fault in ("revoke", "expire"):
                m, _ = observed(Case("waiting", fault=fault), mode)
                self.assertEqual((m["resume"], m["success"], m["ack"]), (0, 0, 0))
            m, rows = observed(Case("waiting", fault="between"), mode)
            self.assertEqual((m["attempts_without_access"], m["resolved_at"], m["resume"]), (1, 4, 1))
            self.assertFalse(any(r["op"] == "insert" and r["actor"] == "client"
                                 and r["tick"] == 3 for r in rows))

    def test_recovery_before_and_after_atomic_effect(self):
        for mode, stage in product(("subscribe", "broadcast"), ("before", "after")):
            m, rows = observed(Case("waiting", fault=stage), mode)
            self.assertEqual((m["ack"], m["resume"], m["apply"], m["success"]), (1, 1, 1, 1))
            self.assertEqual(m["resolved_at"], 4 if stage == "before" else 3)
            self.assertEqual(m["restore"], 2)
            self.assertEqual([r["tick"] for r in rows if r["op"] == "ack"], [4])
            actions = [r["op"] for r in rows]
            self.assertLess(actions.index("apply"), actions.index("ack"))
            self.assertEqual(actions.index("crash") < actions.index("apply"), stage == "before")

    def test_changed_identity_is_invalid(self):
        for mode in MODES:
            with self.assertRaisesRegex(ValueError, "changed content"):
                execute(Case("waiting", fault="changed-id"), Settings(mode))

    def test_pressure_can_require_reloading_an_evicted_frame(self):
        case = Case("collision", overlap=True, noise=3, repair=4)
        small, _ = observed(case, "broadcast", capacity=256)
        large, _ = observed(case, "broadcast")
        self.assertGreater(small["evict"], large["evict"])
        self.assertEqual((small["reloads"], large["reloads"]), (1, 0))
        self.assertEqual(small["cost"] - large["cost"], 7)
        self.assertEqual(small["success"], large["success"])

    def test_same_prefix_different_future(self):
        self.assertEqual({f.name for f in fields(Intake)}, {"preparing", "producer_active", "needs_order"})
        for mode in MODES:
            for a, b in ((Case("waiting"), Case("waiting", variant=True)),
                         (Case("waiting"), Case("waiting", outage=True)),
                         (Case("collision"), Case("collision", repair=4))):
                first = generate(a).release
                prefix = lambda c: [r for r in observed(c, mode)[1] if r["tick"] < first]
                self.assertEqual(prefix(a), prefix(b))
            # The peer's initial draft is unchanged even if the eventual
            # authoritative artifact changes. No future bytes in its answer.
            w = generate(Case("collision", variant=True))
            future = dict(w.source, answer="unexpected")
            revised = tuple(replace(a, event=replace(a.event, artifact=digest(future)))
                            if a.event.scope == TARGET and a.event.rev == 2 else a for a in w.events)
            w2 = replace(w, source=future, events=revised)
            left, right = (Engine(x, Settings(mode)).run() for x in (w, w2))
            self.assertEqual([r for r in left if r["tick"] < w.release],
                             [r for r in right if r["tick"] < w.release])
            self.assertNotEqual(left, right)

    def test_seed_repeatability_and_even_release(self):
        case = Case("waiting", seed=17, outage=True, overlap=True, long_pause=True, noise=1)
        for mode in MODES:
            settings = Settings(mode)
            a, b = execute(case, settings), execute(case, settings)
            self.assertEqual(line(a), line(b))
            self.assertNotEqual(a["sha256"], execute(replace(case, seed=18), settings)["sha256"])
            measure(a, case, settings)
        even = next(c for c in (replace(case, seed=i) for i in range(20)) if generate(c).release == 10)
        m, _ = observed(even, "read")
        self.assertEqual((m["attempts_without_access"], m["resolved_at"], m["late"]), (1, 12, 1))
