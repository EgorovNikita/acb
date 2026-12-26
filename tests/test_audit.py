"""Reseal plausible corruptions. The independent timeline must still reject them."""

from copy import deepcopy
from unittest import TestCase
from unittest.mock import patch

from acb.audit import verify
from acb.codec import digest
from acb.experiment import execute
from acb.policy import Settings
from acb.scenarios import Case


class AuditMutations(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.case = Case("waiting", fault="after", noise=1, overlap=True)
        cls.settings = Settings("broadcast", capacity=256)
        cls.baseline = execute(cls.case, cls.settings)

    def setUp(self):
        self.data = deepcopy(self.baseline)
        self.trace = self.data["trace"]
        self.rows = self.trace["operations"]

    def reject(self, expected):
        self.data["sha256"] = digest(self.trace)
        with self.assertRaisesRegex(ValueError, expected):
            verify(self.data, self.case, self.settings)

    def first(self, op):
        return next(r for r in self.rows if r["op"] == op)

    def test_independent_of_engine_and_effect_handler(self):
        with patch("acb.engine.Engine.run", side_effect=AssertionError), (
             patch("acb.subscription.Subscription.offer", side_effect=AssertionError)), (
             patch("acb.ledger.Ledger.log", side_effect=AssertionError)):
            verify(self.data, self.case, self.settings)

    def test_changed_history(self):
        self.trace["history"]["source"]["answer"] = "else"
        self.reject("history differs")

    def test_changed_assignment(self):
        self.trace["case"]["noise"] = True
        self.reject("assignment")

    def test_changed_cost_including_claim(self):
        self.first("deliver")["cost"] += 1
        self.trace["claims"]["total"] += 1
        self.reject("deliver")

    def test_single_false_receipt(self):
        self.first("deliver")["to"] = "neighbor"
        self.reject("deliver")

    def test_impossible_depth(self):
        self.first("send")["depth"] = 10
        self.trace["claims"]["max_depth"] = 10
        self.reject("send")

    def test_early_ack(self):
        self.rows.insert(self.rows.index(self.first("apply")), self.rows.pop(self.rows.index(self.first("ack"))))
        self.reject("apply")

    def test_silence_repriced(self):
        self.rows.remove(self.first("apply"))
        self.trace["claims"].update(application_ticks=[], total=self.trace["claims"]["total"] - 1)
        self.reject("apply")

    def test_repeat_after_restart(self):
        self.rows.append(deepcopy(self.first("apply")))
        self.trace["claims"]["total"] += 1
        self.trace["claims"]["application_ticks"].append(3)
        self.reject("extra operations")

    def test_violation_is_fatal(self):
        self.first("deliver")["actor"] = "neighbor"
        self.reject("deliver")

    def test_equal_length_context_substitution(self):
        self.first("insert")["frame"] = self.first("insert")["frame"].replace("side", "leak")
        self.reject("insert")

    def test_shifted_deadline_and_boolean_fee(self):
        self.first("open")["deadline"] += 1
        self.reject("open")
        self.first("open")["deadline"] -= 1
        self.first("deliver")["cost"] = True
        self.reject("deliver")
