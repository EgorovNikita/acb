"""Offline one-task receiver with revocable subscriptions and effective-time delivery."""

import re

from . import feed
from .codec import fields, natural, require

SCHEMA = dict(feed.SCHEMA, notify=feed.SCHEMA["notify"] + " epoch", bind="epoch")
IDENTIFIER = re.compile(r"[A-Za-z0-9._-]+")
NUMBERS = {"at", "rev", "since", "seen", "as_of", "known_at", "expires", "cursor", "epoch"}


def validate(row, keys):
    fields(row, keys)
    for k, v in row.items():
        if k in NUMBERS:
            require(natural(v) and v < 2**53 and (k != "rev" or v > 0), "invalid integer")
        elif k in ("read", "act", "lose_reply", "safe", "reading"):
            require(type(v) is bool, "boolean required")
        elif k == "owner" and v is None and row.get("stage") == "proposed":
            continue
        else:
            require(type(v) is str and IDENTIFIER.fullmatch(v), "invalid identifier")
            if k in feed.ENUM:
                require(v in feed.ENUM[k], "invalid enum")


class Receiver(feed.Receiver):
    """One trusted (space, project, task) and its goal journal per instance."""

    def __init__(self, scope, actor, mode, cursor):
        validate(scope, feed.ADDRESS)
        validate(dict(actor=actor, mode=mode, cursor=cursor), "actor mode cursor")
        super().__init__(scope, actor, mode, cursor)
        self.state.update(epoch=0, bound=True, timers={})

    def _invalidate(self):
        s = self.state
        require(s["epoch"] < 2**53 - 1, "epoch overflow")
        s.update(epoch=s["epoch"] + 1, bound=False, pending=None, timers={}, seen={})

    def handover(self, actor):
        """Trusted session replacement. The task retains its cards and receipts."""
        validate(dict(actor=actor), "actor")
        with self.lock:
            if actor != self.actor:
                self._invalidate()
                self.state.update(read=False, act=False)
                self.actor = actor

    def close(self):
        with self.lock:
            self.state.update(closed=True, read=False, act=False, bound=False,
                              pending=None, timers={}, seen={})

    def bind(self, epoch):
        validate(dict(epoch=epoch), "epoch")
        with self.lock:
            s = self.state
            if s["read"] and not s["closed"] and not s["bound"] and epoch == s["epoch"]:
                s.update(bound=True, cursor=0)

    def step(self, op, at, **data):
        require(type(op) is str and op in SCHEMA, "unsupported operation")
        with self.lock:
            if op == "attempt":
                data.setdefault("actor", self.actor)
            validate(dict(at=at, **data), "at " + SCHEMA[op])
            s = self.state
            if op == "access":
                if s["closed"]:
                    return
                if s["read"] and not data["read"]:
                    self._invalidate()
                s.update(data)
            elif op == "bind":
                self.bind(data["epoch"])
            elif op == "put":
                require(data["seen"] == at, "wrong knowledge time")
                key = str(data["rev"])
                require(s["cards"].get(key, data) == data, "conflicting revision")
                s["cards"][key] = data
            elif op == "notify":
                return self._route(at, data)
            else:
                if op == "attempt":
                    require(data["actor"] == self.actor, "wrong session actor")
                return super().step(op, at, **data)

    def _eligible(self, at, event):
        s = self.state
        return (s["read"] and s["bound"] and not s["closed"]
                and event["epoch"] == s["epoch"] and at < event["expires"]
                and all(event[k] == v for k, v in self.scope.items()))

    def _matches_current(self, at, event):
        card = self._current(at, at)
        return bool(card and card["rev"] == event["rev"] and card["source"] == event["ref"])

    def _route(self, at, event, *, timer=False):
        s = self.state
        ignore = dict(action="ignore", ref=None)
        if not self._eligible(at, event):
            return ignore
        key = event["id"]
        if not timer and key in s["seen"]:
            require(event == s["seen"][key], "changed event identity")
            return ignore
        if event["rev"] <= s["cursor"]:
            return ignore
        if not timer:
            rev = str(event["rev"])
            card = s["cards"].get(rev)
            require(card and card["seen"] <= at and card["source"] == event["ref"],
                    "unbound notice")
            if card["since"] > at:
                prior = s["timers"].get(rev)
                if prior and at < prior["event"]["expires"]:
                    return ignore
                # Preserve the count of expired deliveries due for dismissal.
                expired = prior["expired"] + 1 if prior else 0
                s["timers"][rev] = dict(since=card["since"], event=event, expired=expired)
                s["seen"][key] = event
                return dict(action="defer", ref=None)
        if not self._matches_current(at, event):
            return ignore
        action = {"info": "digest", "warning": "queue",
                  "critical": "resume" if s["mode"] == "waiting" else "interrupt"}[event["level"]]
        s["seen"][key] = event
        s.update(cursor=event["rev"], pending=event)
        if action == "resume":
            s["mode"] = "busy"
        return dict(action=action, ref=event["ref"])

    def due(self, at):
        """Consume matured timers, including dismissals, newest revision first."""
        validate(dict(at=at), "at")
        with self.lock:
            timers = self.state["timers"]
            ready = [rev for rev, row in timers.items() if row["since"] <= at]
            routes = []
            for rev in sorted(ready, key=int, reverse=True):
                row = timers.pop(rev)
                routes.extend(dict(action="ignore", ref=None) for _ in range(row["expired"]))
                routes.append(self._route(at, row["event"], timer=True))
            return routes

    def _take(self, at, safe, reading):
        s = self.state
        event = s["pending"]
        if event is None:
            return None
        if not self._eligible(at, event) or not self._matches_current(at, event):
            s["pending"] = None
            return None
        permitted = reading if event["level"] == "info" else safe
        if permitted:
            s["pending"] = None
            return event

    def fetch(self, at):
        validate(dict(at=at), "at")
        with self.lock:
            if self._take(at, safe=True, reading=False):
                return self._read(at, at)

    def release(self, at, *, safe=False, reading=False):
        validate(dict(at=at, safe=safe, reading=reading), "at safe reading")
        with self.lock:
            event = self._take(at, safe, reading)
            if event:
                return event["ref"]
