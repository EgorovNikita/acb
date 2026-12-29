"""Trusted, one-task synthetic receiver. No network or execution of message bodies."""

from threading import RLock

from .codec import fields, line, natural, parse, require

ADDRESS = "space project task topic"
SCHEMA = {
    "put": "rev stage goal owner source since seen",
    "attempt": "actor goal rev lose_reply",
    "access": "read act",
    "notify": "id " + ADDRESS + " rev level ref expires",
    "read": "as_of known_at",
    "reconcile": "goal",
    "restart": "",
}
ENUM = dict(stage={"approved", "executed", "cancelled", "proposed"},
            level={"info", "warning", "critical"}, mode={"waiting", "busy"})


def validate(row, keys):
    fields(row, keys)
    for k, v in row.items():
        if k in ("at", "rev", "since", "seen", "as_of", "known_at", "expires", "cursor"):
            require(natural(v) and v < 2**53, "invalid integer")
        elif k in ("read", "act", "lose_reply"):
            require(type(v) is bool, "boolean required")
        else:
            require(type(v) is str and v and v.isprintable(), "invalid identifier")
            if k in ENUM:
                require(v in ENUM[k], "invalid enum")


class Receiver:
    """One trusted session per scope. The session supplies the authenticated actor.

    The state dictionary represents durable storage. Restart discards the
    process copy. A lock serializes changes to source, rights and effects.
    """

    def __init__(self, scope, actor, mode, cursor):
        validate(scope, ADDRESS)
        validate(dict(actor=actor, mode=mode, cursor=cursor), "actor mode cursor")
        self.scope = scope.copy()
        self.actor = actor
        self.lock = RLock()
        self.state = dict(mode=mode, cursor=cursor, seen={}, cards={}, journal={},
                          pending=None, read=False, act=False, closed=False)
        self.audit = []

    def step(self, op, at, **data):
        require(type(op) is str and op in SCHEMA, "unsupported operation")
        validate(dict(at=at, **data), "at " + SCHEMA[op])
        with self.lock:
            s = self.state
            if op == "access":
                s.update(data)
                if not s["read"]:
                    s["pending"] = None
            elif op == "put":
                require(data["seen"] == at, "wrong knowledge time")
                key = str(data["rev"])
                require(s["cards"].setdefault(key, data) == data, "conflicting revision")
            elif op == "notify":
                return self._route(at, data)
            elif op == "read":
                require(max(data.values()) <= at, "future cutoff")
                return self._read(**data)
            elif op == "attempt":
                return self._attempt(at, **data)
            elif op == "reconcile":
                if s["read"] and s["journal"].get(data["goal"]) == "pending":
                    s["journal"][data["goal"]] = "duplicate"
            elif op == "restart":
                self.state = parse(line(s))

    def close(self):
        with self.lock:
            self.state.update(closed=True, pending=None)

    def _current(self, as_of, known_at):
        return max((c for c in self.state["cards"].values()
                    if c["since"] <= as_of and c["seen"] <= known_at),
                   key=lambda c: c["rev"], default=None)

    def _outcome(self, goal, at, known):
        recorded = self.state["journal"].get(goal)
        if recorded:
            return recorded
        if any(c["stage"] == "executed" and c["goal"] == goal
               and c["seen"] <= known and c["since"] <= at
               for c in self.state["cards"].values()):
            return "duplicate"
        return None

    def _read(self, as_of, known_at):
        s = self.state
        card = self._current(as_of, known_at) if s["read"] else None
        if not card:
            return dict(rev=None, goal=None, owner=None, sources=[],
                        stage="unknown" if s["read"] else "denied",
                        next="wait" if s["read"] else "stop")
        result = self._outcome(card["goal"], as_of, known_at)
        action = "stop"
        if result == "pending":
            action = "reconcile"
        elif not result:
            if card["stage"] == "proposed":
                action = "wait"
            if card["stage"] == "approved" and s["act"] and card["owner"] == self.actor:
                action = "prepare"
        return dict(next=action, sources=[card["source"]],
                    **{k: card[k] for k in ("rev", "stage", "goal", "owner")})

    def _route(self, at, event):
        s = self.state
        ignore = dict(action="ignore", ref=None)
        if any(event[k] != v for k, v in self.scope.items()):
            return ignore
        key = event["id"]
        require(s["seen"].setdefault(key, event) == event, "changed event identity")
        if (not s["read"] or s["closed"] or at >= event["expires"]
                or event["rev"] <= s["cursor"]):
            return ignore
        card = s["cards"].get(str(event["rev"]))
        require(card and card["source"] == event["ref"] and card["seen"] <= at,
                "unbound notice")
        action = {"info": "digest", "warning": "queue",
                  "critical": "resume" if s["mode"] == "waiting" else "interrupt"}[event["level"]]
        s.update(cursor=event["rev"], pending=event)
        if action == "resume":
            s["mode"] = "busy"
        return dict(action=action, ref=event["ref"])

    def fetch(self, at):
        """One atomic source inspection and freshness check at a safe boundary."""
        with self.lock:
            s = self.state
            e = s["pending"]
            if not e or e["level"] == "info":
                return None
            if not s["read"] or s["closed"] or at >= e["expires"]:
                s["pending"] = None
                return None
            view = self._read(at, at)
            s["pending"] = None
            return view

    def release(self, at, *, safe=False, reading=False):
        """One consumer handoff. Never return a stale or inaccessible pointer."""
        with self.lock:
            s = self.state
            e = s["pending"]
            if not e:
                return None
            if not s["read"] or s["closed"] or at >= e["expires"]:
                s["pending"] = None
                return None
            if not (reading if e["level"] == "info" else safe):
                return None
            card = self._current(at, at)
            if card and card["rev"] > e["rev"]:
                s["pending"] = None
            if card and card["rev"] == e["rev"]:
                s["pending"] = None
                return e["ref"]

    def _attempt(self, at, actor, goal, rev, lose_reply):
        s = self.state
        result = "denied"
        writes = 0
        if s["read"] and s["act"]:
            card = self._current(at, at)
            if not card or (card["rev"], card["goal"]) != (rev, goal):
                result = "stale"
            elif card["stage"] != "approved":
                result = "inactive"
            elif card["owner"] != actor:
                result = "other_owner"
            elif outcome := self._outcome(goal, at, at):
                result = outcome
            else:
                writes = 1
                result = "unknown" if lose_reply else "applied"
                s["journal"][goal] = "pending" if lose_reply else "duplicate"
        self.audit.append(dict(at=at, result=result, writes=writes))
        return result


def replay(world):
    """Trusted harness. Labels and future inputs stay outside Receiver."""
    fields(world, "actor case cursor scope mode steps")
    validate({"case": world["case"]}, "case")
    require(type(world["steps"]) is list, "missing steps")
    target = Receiver(world["scope"], world["actor"], world["mode"], world["cursor"])
    routes = []
    previous = -1
    for step in world["steps"]:
        require(type(step) is dict and {"op", "at"} <= step.keys(), "bad step")
        at = step["at"]
        require(natural(at) and at > previous, "non-increasing clock")
        previous = at
        result = target.step(**step)
        if step["op"] == "notify":
            routes.append(dict(case=world["case"], at=at, **result))
    return routes, [dict(case=world["case"], **item) for item in target.audit]
