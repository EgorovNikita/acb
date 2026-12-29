"""Read scheduling at seven safe boundaries, independent of the source history."""

from .codec import natural, require


def read_reason(tick: int, *, feed: bool, delivered: bool, changed: bool,
                until: int | None) -> str | None:
    """Choose one read. Only an eligible released pointer counts as delivered.

    The caller remembers whether a permitted read has established a change
    since intake. A new hint can still prompt a read after a previous change.
    """
    require(natural(tick) and tick <= 6, "expected a boundary from 0 to 6")
    require(all(type(flag) is bool for flag in (feed, delivered, changed)), "expected flags")
    require(until is None or natural(until), "expected an optional deadline")
    if tick == 0:
        return "intake"
    if tick == 6:
        return "final"
    if tick == until:
        return "timer"
    if feed:
        if delivered:
            return "signal"
        if tick == 5 and not changed:
            return "reserve"
    elif tick == 3:
        return "poll"
    return None
