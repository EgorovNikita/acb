"""Derive the required timeline analytically from the assigned history.

No policy, event handler, cost writer or simulation is called. The input
authorizes a single answer and determines when it could first be obtained.
"""

from dataclasses import dataclass

from .codec import digest, require
from .scenarios import DEADLINE, HORIZON, TARGET


@dataclass(frozen=True)
class Schedule:
    read: int | None
    apply: int | None
    notification: int | None
    polls: tuple[int, ...]
    asks: bool
    ordered: bool
    repaired: bool
    sleeping: bool


def entitled(world, actor, scope, tick, *, fetch=False):
    """Check the access matrix without consulting the production predicate."""
    owner = "indigo" if actor == "neighbor" else "amber"
    if scope.owner != owner or scope.project != "atlas":
        return False
    if actor == "client":
        if tick == world.blocked_at:
            return False
        if fetch and world.case.fault == "between" and tick == world.release:
            return False
    return True


def schedule(world, mode, period):
    case, first = world.case, world.release
    require(world.source["rev"] == 2 and world.source["task"] == TARGET.task, "wrong target")
    ask = mode == "ask" and case.family == "collision"
    order = case.family == "handoff" and not case.variant
    sleeping = first > 0 and case.family != "collision"
    draft = world.peer_draft if ask and world.peer_draft else "legacy"
    repair = case.family == "collision" and draft != world.source["answer"]
    chosen = None
    probes = ()
    if first == 0:
        found = 0
    elif mode in ("read", "ask"):
        possible = range(period, HORIZON + 1, period)
        found = next((t for t in possible if t >= first
                      and entitled(world, "client", TARGET, t, fetch=True)), None)
        probes = tuple(t for t in possible if found is None or t <= found)
    else:
        matches = [(i, item.event.at) for i, item in enumerate(world.events)
                   if not item.lost and item.event.scope == TARGET
                   and item.event.rev == world.source["rev"]
                   and item.event.qid == world.source["request"]
                   and item.event.artifact == digest(world.source)
                   and first <= item.event.at <= DEADLINE
                   and case.fault not in ("expire", "revoke")
                   and entitled(world, "client", TARGET, item.event.at, fetch=True)]
        if case.fault == "before":
            matches = matches[1:]
        chosen, found = matches[0] if matches else (None, None)
        last_start = DEADLINE - (case.repair if case.family == "collision" else 0)
        if mode == "reserve" and (found is None or found > last_start):
            probes = (last_start,)
            if first <= last_start and entitled(world, "client", TARGET, last_start, fetch=True):
                chosen, found = None, last_start
    finished = None if found is None else found + (case.repair if repair else 0)
    return Schedule(found, finished, chosen, probes, ask, order, repair, sleeping)
