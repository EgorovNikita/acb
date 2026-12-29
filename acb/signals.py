"""A trusted offline driver with a replaceable, observation-only policy."""

from .codec import fields, require
from .reader import decide, observe, project
from .taskflow import Receiver, validate


def validate_proposal(plan):
    fields(plan, "next rev stage goal owner sources")
    require(type(plan["next"]) is str and plan["next"] in ("wait", "stop", "prepare", "reconcile"),
            "invalid action")
    require(type(plan["stage"]) is str and type(plan["sources"]) is list, "invalid evidence")
    if plan["stage"] in ("unknown", "denied"):
        require(all(plan[k] is None for k in ("rev", "goal", "owner"))
                and plan["sources"] == [], "unexpected evidence")
    else:
        require(len(plan["sources"]) == 1, "one source required")
        card = {k: plan[k] for k in ("rev", "stage", "goal", "owner")}
        validate(dict(card, source=plan["sources"][0]), "rev stage goal owner source")


class Session:
    """One trusted task. The driver owns the receiver and supplies monotone ticks."""

    def __init__(self, scope, actor, until, reserve):
        self.receiver = Receiver(scope, actor, "waiting", 0)
        self.until = until
        self.reserve = reserve
        self.hidden = set()

    def _inputs(self, at):
        r = self.receiver
        s = r.state
        journal = {goal: "pending" if status == "pending" else "done"
                   for goal, status in s["journal"].items()}
        cards = s["cards"].values()
        for card in cards:
            if card["stage"] == "executed" and max(card["since"], card["seen"]) <= at:
                journal.setdefault(card["goal"], "done")
        return cards, dict(actor=r.actor, now=at, as_of=at, known_at=at,
                           read=s["read"], act=s["act"], until=self.until,
                           hidden=self.hidden, journal=journal)

    def observe_at(self, at):
        """Direct source read for a trusted scheduler with its own read policy."""
        validate(dict(at=at), "at")
        with self.receiver.lock:
            return observe(*self._inputs(at))

    def inspect(self, at, adapter=decide, *, intake=False):
        r = self.receiver
        with r.lock:
            if intake:
                reason = "intake"
            elif r.release(at, safe=True) is not None:
                reason = "signal"
            elif self.reserve is not None and at >= self.reserve:
                reason = "reserve"
                self.reserve = None
            else:
                return None
            view = observe(*self._inputs(at))
            if reason == "signal" and view["stage"] not in ("denied", "unknown", "proposed"):
                self.reserve = None
        observed = dict(stage=view["stage"], rev=view["rev"])
        plan = adapter(view)
        validate_proposal(plan)
        return dict(reason=reason, observed=observed, plan=plan)

    def accept(self, at, plan):
        """Recompute under the receiver lock before any conditional effect."""
        validate_proposal(plan)
        r = self.receiver
        with r.lock:
            if plan != project(*self._inputs(at)):
                return "refused"
            if plan["next"] == "prepare":
                return r.step("attempt", at, rev=plan["rev"], goal=plan["goal"], lose_reply=False)
            if plan["next"] == "reconcile":
                r.step("reconcile", at, goal=plan["goal"])
            return plan["next"]
