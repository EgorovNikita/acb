"""Compare read schedules for a synthetic museum website update."""

from copy import deepcopy
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from acb.boundaries import read_reason
from acb.codec import line, require
from acb.reader import decide
from acb.signals import Session, validate_proposal


SCOPE = dict(space="museum", project="garden", task="label", topic="proof")


def recommend(view, memory):
    return decide(view)


def repeat(view, memory):
    return decide(memory or view)


def misapply(view, memory):
    return dict(decide(view), next="prepare")


CASES = {
    "cancel-2": dict(cancel=2),
    "cancel-3": dict(cancel=3),
    "cancel-4": dict(cancel=4),
    "lost-2": dict(cancel=2, channel="lost"),
    "lost-3": dict(cancel=3, channel="lost"),
    "lost-4": dict(cancel=4, channel="lost"),
    "phantom": dict(channel="phantom"),
    "retry": dict(channel="retry"),
    "foreign": dict(channel="foreign"),
    "future": dict(channel="future"),
    "revoke": dict(channel="future", revoke=True),
    "deadline": dict(cancel=None, until=4),
    "repeat": dict(policy=repeat),
    "forbidden": dict(policy=misapply),
    "moved": dict(cancel=None, moved=True),
    "stable": dict(cancel=None),
}


def hint(rev, **address):
    return dict(SCOPE, **address, epoch=0, id=f"event-{rev}", rev=rev,
                level="warning", ref=f"source-{rev}", expires=7)


def transport(receiver, tick, published, channel):
    for route in receiver.due(tick):
        yield dict(at=tick, op="due", action=route["action"])
    if channel == "phantom" and tick == 2:
        event = hint(99)
        try:
            route = receiver.step("notify", tick, **event)
        except ValueError as exc:
            if str(exc) != "unbound notice":
                raise
            route = {"action": "rejected"}
        yield dict(at=tick, op="delivery", hint=event, action=route["action"])
    if tick == published:
        if channel == "lost":
            yield dict(at=tick, op="loss")
            return
        if channel == "foreign":
            batch = [hint(2, topic="other"), hint(2, project="other")]
        elif channel == "retry":
            batch = [hint(2), hint(1), hint(2)]
        else:
            batch = [hint(2)]
    elif channel == "retry" and published is not None and tick == published + 1:
        batch = [hint(2)]
    else:
        return
    for event in batch:
        route = receiver.step("notify", tick, **event)
        yield dict(at=tick, op="delivery", hint=event, action=route["action"])


def demo(*, feed, cancel=4, until=7, channel="direct", revoke=False,
         moved=False, policy=recommend):
    """Trusted scheduler. Only the decision callback receives a source view."""
    session = Session(SCOPE, "curator", until, reserve=None)
    receiver = session.receiver
    step = receiver.step
    step("access", 0, read=True, act=True)
    step("put", 0, rev=1, stage="approved", source="source-1", goal="post",
         owner="curator", since=0, seen=0)
    published = 1 if channel == "future" else cancel
    head = base = "commit-a"
    previous = final_plan = None
    changed = False
    for tick in range(7):
        if tick == published:
            step("put", tick, rev=2, stage="cancelled", source="source-2",
                 goal="post", owner="curator", since=cancel, seen=tick)
            yield dict(at=tick, op="publish", rev=2, since=cancel)
        if revoke and tick == 2:
            step("access", tick, read=False, act=False)
            yield dict(at=tick, op="revoke")
        if (channel == "future" and tick == 3) or (channel == "retry" and tick == 5):
            step("restart", tick)
            yield dict(at=tick, op="restart")
        if feed:
            yield from transport(receiver, tick, published, channel)
        released = receiver.release(tick, safe=True) is not None
        reason = read_reason(tick, feed=feed, delivered=released, changed=changed, until=until)
        if reason is None:
            continue
        view = session.observe_at(tick)
        permitted = view["stage"] != "denied"
        yield dict(at=tick, op="read", reason=reason, permitted=permitted, view=view)
        if tick == 0:
            initial = view
        if permitted and view != initial:
            changed = True
        plan = policy(deepcopy(view), deepcopy(initial) if permitted else None)
        validate_proposal(plan)
        yield dict(at=tick, op="proposal", plan=plan,
                   action_changed=previous is not None and previous["next"] != plan["next"],
                   changed=previous is not None and previous != plan)
        if tick == 0 and plan == decide(view) and plan["next"] == "prepare":
            draft = f'{plan["goal"]} from {plan["sources"][0]}'
            yield dict(at=tick, op="draft", text=draft, rev=plan["rev"], writes=0)
        previous = plan
        if tick == 6 and reason == "final":
            final_plan = plan

    # Another writer can move the simulated Git ref even after a valid final read.
    require(final_plan is not None, "missing final read")
    if moved:
        head = "commit-b"
    with receiver.lock:
        observed = head
        matches = head == base
        status = session.accept(6, final_plan) if matches else "stale-head"
        if status == "applied":
            head = "commit-c"
    yield dict(at=6, op="git_guard", expected=base, observed=observed, matches=matches)
    yield dict(at=6, op="effect", status=status, head=head,
               writes=sum(row["writes"] for row in receiver.audit))


if __name__ == "__main__":
    for case, settings in CASES.items():
        for mode in ("poll", "feed"):
            for row in demo(feed=mode == "feed", **settings):
                sys.stdout.buffer.write(line(dict(case=case, mode=mode, **row)))
