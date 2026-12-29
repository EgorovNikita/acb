"""Trace an offline museum label approval, loss and replacement."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from acb.codec import line, require
from acb.signals import Session


def demo(case):
    scope = dict(space="museum", project="garden", task="label", topic="proof")
    session = Session(scope, "curator", until=6, reserve=4)
    step = session.receiver.step
    step("access", 0, read=True, act=True)
    step("put", 0, rev=1, stage="proposed", owner=None, goal="display",
         source="draft", seen=0, since=0)
    first = session.inspect(0, intake=True)
    yield dict(at=0, **first)
    step("put", 1, rev=2, stage="approved", owner="curator", goal="display",
         source="label", seen=1, since=1)
    if case != "lost":
        for rev, ref in [(2, "label"), (1, "draft"), (2, "label")]:
            route = step("notify", 1, **scope, epoch=0, id=f"event-{rev}", rev=rev,
                         level="critical", ref=ref, expires=6)
            yield dict(at=1, hint=rev, route=route["action"])
    for at in (2, 4):
        result = session.inspect(at)
        if result is None:
            continue
        yield dict(at=at, **result)
        plan = result["plan"]
        require(first["plan"]["next"] == "wait" and plan["next"] == "prepare",
                "expected approval")
        if case == "stale":
            step("put", 3, rev=3, stage="cancelled", owner="curator", goal="display",
                 source="withdrawn", seen=3, since=3)
            step("notify", 3, **scope, epoch=0, id="event-3", rev=3,
                 level="critical", ref="withdrawn", expires=6)
            at = 4

            def replay_old_approval(view):
                return plan.copy()

            result = session.inspect(at, replay_old_approval)
            yield dict(at=at, **result)
        status = session.accept(at, result["plan"])
        writes = sum(item["writes"] for item in session.receiver.audit)
        expected = ("refused", 0) if case == "stale" else ("applied", 1)
        require((status, writes) == expected, "unexpected effect")
        yield dict(at=at, status=status, writes=writes)
        return
    raise AssertionError("missed approval")


if __name__ == "__main__":
    for case in ("reordered", "lost", "stale"):
        for event in demo(case):
            sys.stdout.buffer.write(line(dict(case=case, **event)))
