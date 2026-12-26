"""An exact dependency, with separate delivery, effect and acknowledgement."""

from dataclasses import dataclass, field

from .codec import require


@dataclass(frozen=True)
class Scope:
    owner: str
    project: str
    task: str
    topic: str


@dataclass(frozen=True)
class Notice:
    at: int
    id: str
    kind: str
    scope: Scope
    rev: int
    artifact: str
    qid: str

    def content(self) -> tuple:
        return self.kind, self.scope, self.rev, self.artifact, self.qid


class Identity:
    """Transport-level validation. Retrying an uncommitted item is allowed."""

    def __init__(self):
        self.by_id = {}

    def record(self, notice: Notice) -> None:
        body = notice.content()
        require(self.by_id.setdefault(notice.id, body) == body, "event ID changed content")


@dataclass
class Subscription:
    scope: Scope
    cursor: int
    expires: int | None = None
    revoked: bool = False
    state: str = "waiting"
    pending: Notice | None = None
    handled: set[str] = field(default_factory=set)

    def offer(self, notice: Notice, allowed: bool) -> str:
        """Filter before any recipient work. Reserve, but do not acknowledge."""
        if not allowed:
            return "forbidden"
        if notice.scope != self.scope:
            return "off-scope"
        if self.state == "closed":
            return "closed"
        if notice.kind == "closed":
            self.state = "closed"
            self.pending = None
            return "close"
        if self.revoked:
            return "revoked"
        if self.expires is not None and notice.at > self.expires:
            return "expired"
        if notice.id in self.handled:
            return "redelivery"
        if notice.rev <= self.cursor:
            return "old-revision"
        if self.state != "waiting" or self.pending is not None:
            return "busy"
        self.pending = notice
        return "reserve"

    def release(self) -> None:
        """Lose only the volatile lease, so recovery can retry the same ID."""
        self.pending = None

    def commit(self, notice: Notice) -> None:
        require(self.state == "waiting" and self.pending == notice, "no matching reservation")
        self.cursor = notice.rev
        self.handled.add(notice.id)
        self.pending = None
        self.state = "active"

    def close(self) -> None:
        self.state = "closed"
        self.pending = None
