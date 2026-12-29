"""Policy boundary. Only immutable local observations and the clock enter."""

from dataclasses import dataclass

from .codec import natural, require

MODES = ("read", "ask", "subscribe", "broadcast")


EXPANDED = (*MODES, "reserve")


def fallback(deadline, remaining):
    """Spend the one inspection at the last viable start of work."""
    return max(1, deadline - remaining)


@dataclass(frozen=True)
class Settings:
    mode: str
    period: int = 2
    capacity: int = 4096

    def __post_init__(self):
        require(self.mode in EXPANDED and natural(self.period) and self.period in (2, 4)
                and natural(self.capacity) and self.capacity in (256, 4096), "invalid policy")


@dataclass(frozen=True)
class Intake:
    preparing: bool
    producer_active: bool
    needs_order: bool


@dataclass(frozen=True)
class Plan:
    ask: bool
    order: bool
    sleep: bool
    register: bool
    timer: int | None

    def poll(self, now: int) -> bool:
        return bool(self.timer and now > 0 and now % self.timer == 0)


def after_miss(settings: Settings, view: Intake) -> Plan:
    """The same intake inspection precedes this decision under all policies."""
    return Plan(ask=settings.mode == "ask" and view.preparing and view.producer_active,
                order=view.needs_order and not view.producer_active,
                sleep=not view.preparing, register=settings.mode in ("subscribe", "reserve"),
                timer=settings.period if settings.mode in ("read", "ask") else None)


def prepare(hint: str | None) -> str:
    """Drafts can guide speculative work. Only a source read allows an effect."""
    return hint or "legacy"
