"""Read one synthetic task at independent effective and knowledge cutoffs."""

from .codec import natural, require


def observe(records, cut):
    """Project trusted inputs onto current, readable evidence and local rights."""
    empty = dict(rev=None, goal=None, owner=None, sources=[], stage="denied",
                 actor=cut["actor"], act=False, receipt=None)
    if not cut["read"]:
        return empty
    winner = None
    for card in records:
        require(natural(card["rev"]) and card["rev"] > 0, "invalid revision")
        if card["since"] <= cut["as_of"] and card["seen"] <= cut["known_at"]:
            if winner is None or card["rev"] > winner["rev"]:
                winner = card
    if winner is None:
        return dict(empty, stage="unknown")
    if winner["source"] in cut["hidden"]:
        return empty
    return dict(rev=winner["rev"], stage=winner["stage"], goal=winner["goal"],
                owner=winner["owner"], sources=[winner["source"]], actor=cut["actor"],
                act=cut["act"] and cut["now"] < cut["until"],
                receipt=cut["journal"].get(winner["goal"]))


def decide(view):
    """A deterministic proposal using only the supplied observation."""
    action = "stop"
    if view["receipt"] == "pending":
        action = "reconcile"
    elif view["receipt"] is None:
        if view["stage"] in ("proposed", "unknown"):
            action = "wait"
        elif (view["stage"] == "approved" and view["act"]
              and view["owner"] == view["actor"]):
            action = "prepare"
    return dict(next=action, rev=view["rev"], stage=view["stage"], goal=view["goal"],
                owner=view["owner"], sources=view["sources"].copy())


def project(records, cut):
    """Return a full plan. The caller supplies immutable cards for a single scope."""
    return decide(observe(records, cut))
