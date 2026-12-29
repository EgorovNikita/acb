"""Tick engine. The scheduler owns the world and sends only current observations."""

from collections import defaultdict
from dataclasses import asdict

from . import policy
from .codec import digest, require
from .ledger import Ledger
from .scenarios import ACTORS, DEADLINE, HORIZON, TARGET, World
from .subscription import Identity, Notice, Scope, Subscription


def reference(event: Notice):
    return dict(task=event.scope.task, topic=event.scope.topic, rev=event.rev,
                pointer=event.artifact, request=event.qid)


class Engine:
    """One stable obligation. The transport lease lives outside the process."""

    def __init__(self, world: World, settings: policy.Settings):
        self.world = world
        self.settings = settings
        self.book = Ledger(settings.capacity)
        self.feed = settings.mode in ("subscribe", "broadcast", "reserve")
        self.identity = Identity()
        self.watching = Subscription(TARGET, 1, expires=DEADLINE)
        self.live = set(ACTORS)
        if world.offline:
            self.live.remove("producer")
        self.ambient_cursor = {}
        self.plan = None
        self.alarm = None
        self.order = None
        self.checkpoint = None
        self.prepared = None
        self.verified = None
        self.finish_at = None
        self.done = False
        self.owes_ack = None
        self.crashed = False

    def _exchange(self, sender, to, tag, frame):
        self.book.send(sender, to, tag)
        self.book.arrive(to, tag)
        self.book.frame(to, tag, frame)

    def _ask(self):
        require("producer" in self.live, "no implicit producer start")
        self.book.log("client", "switch", ref="question")
        self._exchange("client", "producer", "question", dict(task=TARGET.task, ask="draft"))
        self.book.log("producer", "switch", ref="question")
        hint = self.world.peer_draft
        self._exchange("producer", "client", "reply", dict(draft=hint, approved=False))
        return hint

    def _intake(self):
        c = self.world.case
        self.book.log("client", "open", task=TARGET.task, process=0, deadline=DEADLINE)
        if c.family == "published" and c.variant:
            self.book.frame("client", "note", dict(answer="legacy", rev=1), ambient=True)
        if self._read("intake"):
            return
        view = policy.Intake(preparing=c.family == "collision",
                             producer_active="producer" in self.live,
                             needs_order=c.family == "handoff")
        self.plan = policy.after_miss(self.settings, view)
        if self.plan.register:
            self.book.log("client", "tool", reason="register")
            self.book.log("client", "register", scope=asdict(TARGET), after=1,
                          expires=self.watching.expires, condition="open-and-fresh")
        if self.settings.mode == "reserve":
            self.alarm = policy.fallback(DEADLINE, c.repair if view.preparing else 0)
            self.book.log("driver", "arm", due=self.alarm)
        if self.plan.order:
            self.order = dict(task=TARGET.task, need="decide", after=1)
            self.book.send("client", "producer", "order")
            self.book.arrive("producer", "order")
            self.book.log("producer", "tool", reason="save-order")
            self.book.log("producer", "save", value=self.order)
        if view.preparing:
            hint = self._ask() if self.plan.ask else None
            self.prepared = policy.prepare(hint)
            self.book.log("client", "work", reason="prepare", draft=self.prepared)
        self.book.log("client", "waiting", period=self.plan.timer)
        if self.plan.sleep:
            self.checkpoint = dict(scope=asdict(TARGET), after=1, need="apply")
            self.book.log("client", "tool", reason="checkpoint")
            self.book.log("client", "save", value=self.checkpoint)
            self.book.unload("client")
            self.live.remove("client")

    def _producer(self, tick):
        release = self.world.release
        if self.order and tick == 1:
            self.live.add("producer")
            self.book.log("producer", "start", process=1)
            self.book.frame("producer", "order", self.order, restored=True)
            self.book.log("producer", "model", reason="new-decision")
        if self.order and 1 <= tick < release:
            self.book.log("producer", "work", reason="decide")
        elif not self.order and tick == release - 1:
            self.book.log("producer", "work", reason="build")
        if tick == release and tick > 0:
            require("producer" in self.live, "unfulfilled work order")
            self.book.log("producer", "tool", reason="publish")
            self.book.log("producer", "publish", pointer=digest(self.world.source))

    def _start_consumer(self):
        if "client" not in self.live:
            require(self.checkpoint is not None, "unpaid recovery")
            self.live.add("client")
            self.book.log("client", "start", process=1)
            self.book.frame("client", "checkpoint", self.checkpoint, restored=True)
            self.book.log("client", "resume", task=TARGET.task, process=1)

    def _inspect(self, reason):
        self.book.log("client", "tool", reason=reason)
        status, source = self.world.inspect(self.book.now)
        self.book.log("client", "inspect", status=status, reason=reason)
        return source

    def _read(self, reason, notice=None):
        source = self._inspect(reason)
        if source is None:
            return False
        pointer = digest(source)
        if notice is not None:
            require(notice.artifact == pointer and notice.qid == source["request"]
                    and notice.rev == source["rev"], "unverified source")
        self._start_consumer()
        if notice is not None:
            self.book.frame("client", "notice", reference(notice))
        self.book.frame("client", "source", source)
        if self.alarm is not None:
            self.book.log("driver", "cancel", due=self.alarm)
            self.alarm = None
        self.verified = source
        self.book.log("client", "bind", pointer=pointer, rev=source["rev"])
        repair = self.prepared is not None and self.prepared != source["answer"]
        self.finish_at = self.book.now + (self.world.case.repair if repair else 0)
        if not repair:
            self._apply()
        return True

    def _apply(self):
        require(not self.done and self.verified is not None, "missing or repeated effect")
        require(self.world.permitted("client", TARGET, self.book.now, reading=True),
                "no permission to apply")
        if not self.book.contains("client", "source"):
            # A long repair can outlive a volatile source frame under pressure.
            source = self._inspect("reload")
            require(source == self.verified, "source changed during repair")
            self.book.frame("client", "source", source)
        item = self.watching.pending
        self.book.log("client", "apply", task=TARGET.task, answer=self.verified["answer"],
                      pointer=digest(self.verified))
        if item is not None:
            self.watching.commit(item)
        self.watching.close()
        self.done = True
        self.book.log("client", "close", task=TARGET.task)
        if item is not None:
            if self.world.case.fault == "after":
                self.owes_ack = item.id
                self._restart("after")
            else:
                self.book.log("driver", "ack", ref=item.id, recovered=False)

    def _restart(self, stage):
        self.crashed = True
        self.book.log("driver", "crash", stage=stage)
        self.book.unload("driver")
        # The durable routing record and committed effect survive. A lease does
        # not. Rebuild the handler without carrying process-local fields over.
        record = dict(scope=asdict(self.watching.scope), cursor=self.watching.cursor,
                      expires=self.watching.expires, applied=self.done, ack=self.owes_ack)
        self.book.log("driver", "start", process=1)
        self.book.frame("driver", "journal", record, restored=True)
        self.watching = Subscription(Scope(**record["scope"]), record["cursor"], record["expires"])
        if record["applied"]:
            self.watching.close()
        self.owes_ack = record["ack"]

    def _route(self, event, who):
        """Trusted pre-context routing. A denial is never sent as a notification."""
        if not self.world.permitted(who, event.scope, event.at):
            return "access"
        if self.settings.mode in ("subscribe", "reserve"):
            if event.scope != TARGET:
                return "scope"
            if self.owes_ack == event.id:
                return None
            if self.done:
                return "closed"
            if self.watching.revoked:
                return "revoked"
            if event.at > self.watching.expires:
                return "expired"
            if event.rev <= self.watching.cursor:
                return "old-revision"
        return None

    def _ambient(self, event, who, ref):
        key = (who, event.scope)
        if who not in self.live or (who == "client" and self.done):
            reason = "inactive"
        elif event.scope.topic != TARGET.topic:
            reason = "topic"
        elif event.rev <= self.ambient_cursor.get(key, 0):
            reason = "old-revision"
        else:
            self.ambient_cursor[key] = event.rev
            reason = "ambient"
        self.book.log("driver", "route", ref=ref, to=who, reason=reason)
        if reason == "ambient":
            self.book.frame(who, "bulletin", reference(event), ambient=True)

    def _recipient(self, event, who, ref):
        permitted = self.world.permitted(who, event.scope, event.at)
        require(permitted, "unauthorized delivery")
        if who != "client" or event.scope != TARGET:
            self._ambient(event, who, ref)
            return
        if self.owes_ack == event.id:
            self.book.log("driver", "route", ref=ref, to=who, reason="committed")
            self.book.log("driver", "ack", ref=event.id, recovered=True)
            self.owes_ack = None
            return
        reason = self.watching.offer(event, permitted)
        self.book.log("driver", "route", ref=ref, to=who, reason=reason)
        if reason != "reserve":
            return
        if self.world.case.fault == "before" and not self.crashed:
            self._restart("before")
        elif not self._read("fetch", event):
            self.watching.release()

    def _batch(self, group):
        pending = []
        for i, arrival in group:
            event, ref = arrival.event, f"event-{i}"
            self.identity.record(event)
            if not self.feed:
                continue
            recipients = ACTORS if self.settings.mode == "broadcast" else ("client",)
            for who in recipients:
                reason = self._route(event, who)
                if reason:
                    self.book.log("bus", "filter", ref=ref, to=who, reason=reason)
                    continue
                self.book.send("bus", who, ref)
                pending.append((arrival, who, ref))
        for arrival, who, ref in pending:
            self.book.arrive(who, ref, arrival.lost)
            if not arrival.lost:
                self._recipient(arrival.event, who, ref)

    def run(self):
        slots = defaultdict(list)
        for i, arrival in enumerate(self.world.events):
            slots[arrival.event.at].append((i, arrival))
        for tick in range(HORIZON + 1):
            self.book.now = tick
            if tick == 0:
                self._intake()
            else:
                self._producer(tick)
            if tick == 2 and self.feed:
                if self.world.case.fault == "revoke":
                    self.watching.revoked = True
                    self.book.log("driver", "revoke")
                if self.world.case.fault == "expire":
                    self.watching.expires = tick
                    self.book.log("driver", "expire", last=tick)
            if not self.done and self.finish_at == tick:
                self._apply()
            self._batch(slots[tick])
            if tick == self.alarm:
                self.alarm = None
                self._read("reserve")
            if not self.done and self.finish_at is None and self.plan.poll(tick):
                self._read("poll")
            if not self.done:
                if self.finish_at is not None:
                    self.book.log("client", "redo")
                self.book.log("clock", "wait")
        require(not self.book.queue, "undrained delivery queue")
        return self.book.rows
