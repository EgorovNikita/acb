"""Independent, strict reconstruction of the evidence stream.

The assignment comes from the caller, outside the mutable trace. Local
checksums catch damage, then a deadline oracle and a consuming parser check
each permitted transition. No import of the simulation or its price table.
"""

from collections import defaultdict, deque
from dataclasses import asdict

from .codec import digest, fields, line, require
from .oracle import entitled, schedule
from .scenarios import ACTORS, DEADLINE, HORIZON, TARGET, generate

# Enumerate even cost-free markers. Unknown operations must not disappear.
FREE = set("open waiting save stop register revoke expire crash bind close publish "
           "arm cancel ack filter route loss evict".split())
TARIFF = {
    "apply": 1, "deliver": 1, "send": 2, "inspect": 2, "wait": 2, "resume": 2,
    "tool": 3, "switch": 3, "work": 4, "start": 4, "model": 8, "redo": 10, "human": 40,
}


def _fee(op, data):
    if op in ("restore", "insert"):
        actual = len(data["frame"].encode("utf-8"))
        return 1 + (actual - 1) // 64
    return 0 if op in FREE else TARIFF[op]


class Audit:
    """Parse in clock order with a separate FIFO, byte windows and address book."""

    def __init__(self, rows, world, settings):
        self.rows = rows
        self.world = world
        self.mode = settings.mode
        self.capacity = settings.capacity
        self.period = settings.period
        self.events = self.mode in ("subscribe", "broadcast", "reserve")
        self.plan = schedule(world, self.mode, self.period)
        self.index = self.time = self.depth = self.total = 0
        self.deliveries = self.inserted = self.restored = 0
        self.decisions = []
        self.queue = deque()
        self.frames = defaultdict(list)
        self.last = {}
        self.pointer = digest(world.source)
        self.acked = False
        self.client_active = not self.plan.sleeping
        self.closed = False

    def take(self, actor, op, **data):
        fee = _fee(op, data)
        expected = dict(actor=actor, op=op, tick=self.time, cost=fee, **data)
        if self.index >= len(self.rows) or line(self.rows[self.index]) != line(expected):
            raise ValueError(f"operation {self.index} at tick {self.time}: expected {actor}/{op}")
        self.total += fee
        self.index += 1
        if op == "stop":
            self.frames[actor].clear()

    def frame(self, who, label, value, *, restored=False, noise=False):
        encoded = line(value)
        n = len(encoded)
        window = self.frames[who]
        require(n <= self.capacity, "oversize frame")
        while sum(item[1] for item in window) > self.capacity - n:
            old, length = window.pop(0)
            self.take(who, "evict", label=old, bytes=length)
        window.append((label, n))
        self.take(who, "restore" if restored else "insert",
                  label=label, frame=encoded.decode(), bytes=n, ambient=noise)
        if restored:
            self.restored += n
        else:
            self.inserted += n

    def enqueue(self, actor, to, ref):
        self.queue.append((to, ref))
        self.depth = max(self.depth, len(self.queue))
        self.take(actor, "send", ref=ref, to=to, depth=len(self.queue))

    def dequeue(self, lost=False):
        who, ref = self.queue.popleft()
        if lost:
            self.take("bus", "loss", ref=ref, to=who, depth=len(self.queue))
        else:
            self.take(who, "deliver", ref=ref, to=who, depth=len(self.queue))
            self.deliveries += 1
        return who, ref

    def _inspection(self, name):
        allowed = entitled(self.world, "client", TARGET, self.time, fetch=True)
        status = "found" if self.time >= self.world.release else "absent"
        self.take("client", "tool", reason=name)
        self.take("client", "inspect", reason=name, status=status if allowed else "denied")

    @staticmethod
    def _pointer(event):
        return {"pointer": event.artifact, "rev": event.rev, "request": event.qid,
                "task": event.scope.task, "topic": event.scope.topic}

    def _restore_driver(self, stage):
        applied = stage == "after"
        self.take("driver", "crash", stage=stage)
        self.take("driver", "stop")
        self.take("driver", "start", process=1)
        self.frame("driver", "journal", {"cursor": 2 if applied else 1, "scope": asdict(TARGET),
                                         "expires": DEADLINE, "ack": "update" if applied else None,
                                         "applied": applied}, restored=True)

    def _effect(self):
        require(entitled(self.world, "client", TARGET, self.time, fetch=True),
                "forbidden application")
        require(self.time == self.plan.apply and not self.decisions, "unexpected effect")
        if "source" not in {label for label, _ in self.frames["client"]}:
            self._inspection("reload")
            self.frame("client", "source", self.world.source)
        self.take("client", "apply", answer=self.world.source["answer"],
                  pointer=self.pointer, task=TARGET.task)
        self.decisions.append(self.time)
        self.take("client", "close", task=TARGET.task)
        self.closed = True
        if self.plan.notification is not None:
            event = self.world.events[self.plan.notification].event
            if self.world.case.fault == "after":
                self._restore_driver("after")
            else:
                self.take("driver", "ack", ref=event.id, recovered=False)
                self.acked = True

    def _accept(self):
        require(self.time == self.plan.read, "ineligible discovery")
        if self.plan.sleeping:
            self.take("client", "start", process=1)
            self.frame("client", "checkpoint", self.memory, restored=True)
            self.take("client", "resume", task=TARGET.task, process=1)
            self.client_active = True
        if self.plan.notification is not None:
            event = self.world.events[self.plan.notification].event
            self.frame("client", "notice", self._pointer(event))
        self.frame("client", "source", self.world.source)
        if self.mode == "reserve" and self.time and not self.plan.polls:
            self.take("driver", "cancel", due=self.due)
        self.take("client", "bind", pointer=self.pointer, rev=2)
        if self.plan.apply == self.time:
            self._effect()

    def _initial(self):
        case = self.world.case
        self.take("client", "open", task=TARGET.task, deadline=DEADLINE, process=0)
        if case.family == "published" and case.variant:
            self.frame("client", "note", {"rev": 1, "answer": "legacy"}, noise=True)
        self._inspection("intake")
        if not self.world.release:
            self._accept()
            return
        if self.mode in ("subscribe", "reserve"):
            self.take("client", "tool", reason="register")
            self.take("client", "register", scope=asdict(TARGET), after=1, expires=DEADLINE,
                      condition="open-and-fresh")
        if self.mode == "reserve":
            self.due = DEADLINE - (case.repair if case.family == "collision" else 0)
            self.take("driver", "arm", due=self.due)
        if self.plan.ordered:
            self.order = {"need": "decide", "after": 1, "task": TARGET.task}
            self.enqueue("client", "producer", "order")
            self.dequeue()
            self.take("producer", "tool", reason="save-order")
            self.take("producer", "save", value=self.order)
        if self.plan.asks:
            self.take("client", "switch", ref="question")
            self.enqueue("client", "producer", "question")
            self.dequeue()
            self.frame("producer", "question", {"task": TARGET.task, "ask": "draft"})
            self.take("producer", "switch", ref="question")
            self.enqueue("producer", "client", "reply")
            self.dequeue()
            self.frame("client", "reply", {"approved": False, "draft": self.world.peer_draft})
        if case.family == "collision":
            expected = "legacy" if self.plan.repaired else self.world.source["answer"]
            self.take("client", "work", reason="prepare", draft=expected)
        self.take("client", "waiting", period=None if self.events else self.period)
        if self.plan.sleeping:
            self.memory = {"need": "apply", "after": 1, "scope": asdict(TARGET)}
            self.take("client", "tool", reason="checkpoint")
            self.take("client", "save", value=self.memory)
            self.take("client", "stop")

    def _production(self):
        t, release = self.time, self.world.release
        if self.plan.ordered:
            if t == 1:
                self.take("producer", "start", process=1)
                self.frame("producer", "order", self.order, restored=True)
                self.take("producer", "model", reason="new-decision")
            if t < release:
                self.take("producer", "work", reason="decide")
        elif t + 1 == release:
            self.take("producer", "work", reason="build")
        if t == release:
            self.take("producer", "tool", reason="publish")
            self.take("producer", "publish", pointer=self.pointer)

    def _transmit(self, i, item):
        event, fault = item.event, self.world.case.fault
        ref = f"event-{i}"
        for who in ACTORS if self.mode == "broadcast" else ("client",):
            cause = None
            if not entitled(self.world, who, event.scope, self.time):
                cause = "access"
            elif self.mode in ("subscribe", "reserve"):
                if event.scope != TARGET:
                    cause = "scope"
                elif self.closed:
                    if not (fault == "after" and not self.acked and event.id == "update"):
                        cause = "closed"
                elif fault == "revoke" and self.time >= 2:
                    cause = "revoked"
                elif self.time > (2 if fault == "expire" else DEADLINE):
                    cause = "expired"
                elif event.rev < 2:
                    cause = "old-revision"
            if cause:
                self.take("bus", "filter", ref=ref, to=who, reason=cause)
            else:
                self.enqueue("bus", who, ref)

    def _ambient(self, event, who, ref):
        key = (who, event.scope)
        offline = self.world.offline and (not self.time or self.world.archived)
        if ((who == "client" and (self.closed or not self.client_active))
                or (who == "producer" and offline)):
            cause = "inactive"
        elif event.scope.topic != TARGET.topic:
            cause = "topic"
        elif self.last.get(key, 0) >= event.rev:
            cause = "old-revision"
        else:
            cause = "ambient"
            self.last[key] = event.rev
        self.take("driver", "route", ref=ref, to=who, reason=cause)
        if cause == "ambient":
            self.frame(who, "bulletin", self._pointer(event), noise=True)

    def _target(self, i, event, ref):
        fault = self.world.case.fault
        if self.closed:
            recovery = fault == "after" and not self.acked and event.id == "update"
            cause = "committed" if recovery else "closed"
        elif fault == "revoke":
            cause = "revoked"
        elif self.time > (2 if fault == "expire" else DEADLINE):
            cause = "expired"
        elif event.rev < 2:
            cause = "old-revision"
        elif self.plan.read is not None and self.time > self.plan.read:
            cause = "busy"
        else:
            cause = "reserve"
        self.take("driver", "route", ref=ref, to="client", reason=cause)
        if cause == "committed":
            self.take("driver", "ack", ref=event.id, recovered=True)
            self.acked = True
        elif cause == "reserve":
            if fault == "before" and self.time == self.world.release:
                self._restore_driver("before")
                return
            self._inspection("fetch")
            if i == self.plan.notification:
                self._accept()
            else:
                require(fault == "between" and self.time == self.world.release,
                        "unjustified attempt")

    def _mail(self, batch):
        for i, item in batch:
            self._transmit(i, item)
        while self.queue:
            who, ref = self.queue[0]
            i = int(ref.removeprefix("event-"))
            item = self.world.events[i]
            self.dequeue(item.lost)
            if item.lost:
                continue
            if who == "client" and item.event.scope == TARGET:
                self._target(i, item.event, ref)
            else:
                self._ambient(item.event, who, ref)

    def check(self):
        buckets, identities = defaultdict(list), {}
        for i, item in enumerate(self.world.events):
            event = item.event
            record = asdict(event)
            del record["at"]
            require(identities.setdefault(event.id, record) == record, "conflicting event bodies")
            buckets[event.at].append((i, item))

        for t in range(HORIZON + 1):
            self.time = t
            if t == 0:
                self._initial()
            else:
                self._production()
            if t == 2 and self.events:
                if self.world.case.fault == "expire":
                    self.take("driver", "expire", last=2)
                if self.world.case.fault == "revoke":
                    self.take("driver", "revoke")
            if self.plan.repaired and t == self.plan.apply:
                self._effect()
            if self.events:
                self._mail(buckets[t])
            if t in self.plan.polls:
                self._inspection("reserve" if self.mode == "reserve" else "poll")
                if t == self.plan.read:
                    self._accept()
            if self.plan.apply is None or t < self.plan.apply:
                if self.plan.repaired and self.plan.read is not None and t >= self.plan.read:
                    self.take("client", "redo")
                self.take("clock", "wait")
        require(self.index == len(self.rows) and not self.queue, "extra operations or queue debt")
        require((self.plan.notification is None) == (not self.acked), "acknowledgement debt")
        return dict(total=self.total, deliveries=self.deliveries, max_depth=self.depth,
                    application_ticks=self.decisions, inserted_bytes=self.inserted,
                    restored_bytes=self.restored)


def verify(bundle, case, settings):
    fields(bundle, "trace sha256")
    trace = bundle["trace"]
    fields(trace, "profile case settings history operations claims")
    require(trace["profile"] == "acb/trace/1" and digest(trace) == bundle["sha256"],
            "bad trace identity")
    require(line(trace["case"]) == line(asdict(case)) and
            line(trace["settings"]) == line(asdict(settings)), "unexpected assignment")
    world = generate(case)
    require(line(trace["history"]) == line(world.snapshot()), "history differs from assignment")
    require(type(trace["operations"]) is list, "missing operations")
    checked = Audit(trace["operations"], world, settings).check()
    require(line(checked) == line(trace["claims"]), "unsubstantiated claims")
    return checked
