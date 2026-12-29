"""Exogenous inputs and tick driver for the preregistered feed panel."""

from dataclasses import asdict, dataclass
from itertools import product

from .codec import digest, require
from .feed import Receiver
from .ledger import Ledger
from .policy import EXPANDED, fallback

SCOPE = dict(space="lab", project="atlas", task="build", topic="schema")
FACTORS = dict(state=("busy", "waiting", "recovering"), deadline=(6, 10),
               channel=("normal", "lost", "double", "late"), revoke=(False, True),
               noise=(0, 1), history=("approve", "done", "quiet"))


@dataclass(frozen=True)
class Trial:
    state: str
    deadline: int
    channel: str
    revoke: bool
    noise: int
    history: str


def design():
    for values in product(*FACTORS.values()):
        yield Trial(*values)


def card(at, rev, stage, goal="build"):
    return dict(op="put", at=at, rev=rev, goal=goal, owner="client", stage=stage,
                source=f"source-{rev}", since=at, seen=at)


def notice(rev, **updates):
    event = dict(SCOPE, id=f"notice-{rev}", rev=rev, level="critical",
                 ref=f"source-{rev}", expires=12)
    event.update(updates)
    return event


def arrivals(world, now):
    if world.noise and 0 < now < world.deadline:
        yield notice(now, task="sibling"), False
        yield notice(now, space="foreign"), False
    revisions = {"approve": (2,), "done": (2, 3), "quiet": ()}[world.history]
    for rev in revisions:
        due = rev + 1
        if world.channel == "late":
            due = 9 - rev
        if now == due or (world.channel == "double" and now == due + 1):
            yield notice(rev), world.channel == "lost"


class PanelLedger(Ledger):
    rates = dict(Ledger.rates, cursor=1, ack=1)


class Wire:
    """Replaceable synthetic publisher. ACK follows durable acceptance/filtering."""

    def __init__(self, ledger):
        self.book = ledger
        self.subscription = None

    def subscribe(self, receiver, broad=False):
        self.subscription = (receiver, broad)

    def publish(self, event, lost=False):
        if not self.subscription:
            return False
        r, broad = self.subscription
        if (not r.state["read"] or r.state["closed"]
                or event["space"] != r.scope["space"] or event["project"] != r.scope["project"]):
            self.book.log("bus", "filter")
            return False
        sibling = event["task"] != r.scope["task"] or event["topic"] != r.scope["topic"]
        if sibling and not broad:
            self.book.log("bus", "filter")
            return False
        key = event["id"]
        self.book.send("bus", "client", key)
        self.book.arrive("client", key, lost)
        if lost:
            return False
        if sibling:
            self.book.frame("client", "bulletin", event, ambient=True)
        else:
            route = r.step("notify", self.book.now, **event)
            self.book.log("bus", "route", **route)
            if route["action"] != "ignore":
                self.book.log("bus", "cursor")
        self.ack(key)
        return not sibling

    def ack(self, key):
        self.book.log("bus", "ack", ref=key)


class Client:
    """Knows the local job and clock. No trial, change time or delivery schedule."""

    def __init__(self, mode, state, deadline, ledger):
        self.mode, self.state, self.deadline = mode, state, deadline
        self.book = ledger
        self.alarm = fallback(deadline, 2) if mode == "reserve" else None
        self.buffer = None
        self.change = None
        self.work = 0
        self.plan = None

    def safe(self, t):
        if self.state == "busy":
            return t % 2 == 0
        return self.state == "waiting" or t >= 5

    def request(self, now):
        if self.change is not None or self.buffer is not None or now >= self.deadline:
            return None
        if self.alarm == now:
            self.alarm = None
            return "reserve"
        if self.mode in ("read", "ask") and now % 2 == 0:
            return "poll"
        return None

    def observe(self, view):
        if view["rev"] == 1 and view["stage"] == "proposed":
            return
        if self.alarm is not None:
            self.book.log("driver", "cancel", due=self.alarm)
            self.alarm = None
        self.buffer = view

    def boundary(self, now, readable):
        if not self.safe(now):
            return
        if self.buffer is not None:
            if not readable:
                self.buffer = dict(next="stop", stage="denied")
            if self.state == "waiting" and readable:
                self.book.log("client", "resume")
            self.plan, self.buffer = self.buffer, None
            self.change = now
            self.book.log("client", "change", action=self.plan["next"])
            if readable:
                self.book.frame("client", "source", self.plan)
            if self.plan["next"] == "prepare":
                self.book.log("client", "model", reason="plan")

    def progress(self):
        if self.plan and self.plan["next"] == "prepare" and self.work < 2:
            self.work += 1
            self.book.log("client", "work", reason="approved")
        elif self.state == "busy" and not self.plan:
            self.book.log("client", "work", reason="speculate")


def simulate(w, mode, transport=Wire):
    require(mode in EXPANDED, "unknown method")
    b = PanelLedger(256)
    r = Receiver(SCOPE, "client", "waiting" if w.state == "waiting" else "busy", 1)
    c = Client(mode, w.state, w.deadline, b)
    bus = transport(b)

    def inspect(reason, view=None):
        b.log("client", "tool", reason=reason)
        if view is None:
            view = r.step("read", b.now, as_of=b.now, known_at=b.now)
        b.log("client", "inspect", reason=reason, stage=view["stage"], rev=view["rev"])
        return view

    r.step("access", 0, read=True, act=True)
    r.step(**card(0, 1, "proposed"))
    b.frame("client", "intake", inspect("intake"))
    if mode in ("reserve", "subscribe", "broadcast"):
        if mode != "broadcast":
            b.log("client", "tool", reason="register")
        bus.subscribe(r, broad=mode == "broadcast")
    if c.alarm:
        b.log("driver", "arm", due=c.alarm)
    if mode == "ask" and w.state == "busy":
        for src, dst, label in (("client", "peer", "ask"), ("peer", "client", "unknown")):
            b.log(src, "switch")
            b.send(src, dst, label)
            b.arrive(dst, label)
            b.frame(dst, label, dict(message=label))
    if w.state == "recovering":
        b.unload("client")
    b.log("clock", "wait")
    for t in range(1, w.deadline + 1):
        b.now = t
        if t == 3:
            if w.revoke:
                r.step("access", t, read=False, act=False)
            if w.history != "quiet":
                b.log("peer", "tool", reason="publish")
                r.step(**card(t, 2, "approved" if w.history == "approve" else "executed"))
        if t == 4 and w.history == "done":
            b.log("peer", "tool", reason="publish")
            r.step(**card(t, 3, "proposed", "next"))
        if t == 5 and w.state == "recovering":
            r.step("restart", t)
            b.log("client", "start")
            b.frame("client", "checkpoint", dict(task="build"), restored=True)
        for event, lost in arrivals(w, t):
            bus.publish(event, lost)
        if t < w.deadline:
            if c.change is None and c.buffer is None and c.safe(t):
                view = r.fetch(t)
                if view is not None:
                    c.observe(inspect("fetch", view))
            reason = c.request(t)
            if reason:
                c.observe(inspect(reason))
            c.boundary(t, r.state["read"])
            c.progress()
            b.log("clock", "wait")
    final = inspect("final")
    if (c.work == 2 and final["next"] == "prepare"
            and (final["rev"], final["goal"]) == (c.plan["rev"], c.plan["goal"])):
        reply = r.step("attempt", b.now, rev=c.plan["rev"], goal=c.plan["goal"],
                       actor=r.actor, lose_reply=False)
        require(reply == "applied", "unexpected rejection")
        b.log("client", "apply", rev=c.plan["rev"])
    elif c.change is None and final["rev"] != 1:
        b.log("client", "change", action="gate-stop")
    r.close()
    return dict(profile="acb/feed/2", world=asdict(w), history=digest(asdict(w)),
                mode=mode, operations=b.rows, audit=r.audit)
