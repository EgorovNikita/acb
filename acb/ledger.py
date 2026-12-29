"""The writer's cost model. The verifier has an independent tariff."""

from collections import defaultdict, deque

from .codec import line, require

RATES = dict(send=2, deliver=1, tool=3, inspect=2, switch=3, start=4, resume=2,
             model=8, work=4, redo=10, apply=1, human=40, wait=2)


class Ledger:
    rates = RATES

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.rows = []
        self.now = 0
        self.queue = deque()
        self.windows = defaultdict(deque)

    def log(self, actor, op, **data):
        cost = self.rates.get(op, 0)
        if op in ("insert", "restore"):
            cost = (data["bytes"] + 63) // 64
        self.rows.append(dict(tick=self.now, actor=actor, op=op, cost=cost, **data))

    def frame(self, actor, label, value, *, ambient=False, restored=False):
        text = line(value).decode("utf-8")
        size = len(text.encode("utf-8"))
        require(size <= self.capacity, "essential frame exceeds window")
        window = self.windows[actor]
        while sum(n for _, n in window) + size > self.capacity:
            removed, n = window.popleft()
            self.log(actor, "evict", label=removed, bytes=n)
        window.append((label, size))
        self.log(actor, "restore" if restored else "insert",
                 label=label, frame=text, bytes=size, ambient=ambient)

    def contains(self, actor, label):
        return any(key == label for key, _ in self.windows[actor])

    def unload(self, actor):
        self.windows[actor].clear()
        self.log(actor, "stop")

    def send(self, sender, to, ref):
        self.queue.append((to, ref))
        self.log(sender, "send", to=to, ref=ref, depth=len(self.queue))

    def arrive(self, to, ref, lost=False):
        require(self.queue.popleft() == (to, ref), "queue order")
        self.log("bus" if lost else to, "loss" if lost else "deliver",
                 ref=ref, to=to, depth=len(self.queue))
