"""Exogenous histories. Neither a policy nor a process gets a World."""

from dataclasses import asdict, dataclass, replace
from itertools import product

from .codec import digest, natural, require
from .subscription import Notice, Scope

FAMILIES = ("published", "collision", "waiting", "handoff")
NOISE = (0, 1, 3)
FAULTS = ("none", "before", "after", "revoke", "expire", "between", "changed-id")
SEED = 271828
HORIZON = 16
DEADLINE = 11
PROFILE = "acb/history/1"
ACTORS = ("client", "producer", "observer", "neighbor")
TARGET = Scope("amber", "atlas", "layout", "schema")
READERS = {
    "client": ("amber", "atlas"),
    "producer": ("amber", "atlas"),
    "observer": ("amber", "atlas"),
    "neighbor": ("indigo", "atlas"),
}


@dataclass(frozen=True)
class Case:
    family: str
    long_pause: bool = False
    outage: bool = False
    overlap: bool = False
    variant: bool = False
    noise: int = 0
    repair: int = 1
    seed: int = SEED
    fault: str = "none"

    def __post_init__(self):
        require(self.family in FAMILIES and self.fault in FAULTS, "unknown scenario")
        require(all(type(x) is bool for x in
                    (self.long_pause, self.outage, self.overlap, self.variant)), "invalid flag")
        require(natural(self.noise) and self.noise in NOISE
                and natural(self.repair) and self.repair in (1, 4)
                and natural(self.seed) and self.seed < 2**32, "invalid scenario setting")
        require(self.repair == 1 or self.family == "collision", "only collisions have rework")
        require(self.fault == "none" or (self.family == "waiting" and not self.variant
                                       and not self.outage), "use a reliable wait for fault probes")

    @property
    def panel(self):
        return "primary" if self.repair == 1 else "costly"


def design(seed=SEED):
    """192 main histories and the matched 48-world repair panel."""
    for repair in (1, 4):
        for family in FAMILIES if repair == 1 else ("collision",):
            for flags in product((False, True), repeat=4):
                for noise in NOISE:
                    yield Case(family, *flags, noise, repair, seed)


@dataclass(frozen=True)
class Arrival:
    event: Notice
    lost: bool = False


@dataclass(frozen=True)
class World:
    case: Case
    release: int
    blocked_at: int | None
    source: dict
    events: tuple[Arrival, ...]
    peer_draft: str | None
    offline: bool
    archived: bool

    def snapshot(self):
        return dict(profile=PROFILE, deadline=DEADLINE, horizon=HORIZON,
                    scope=asdict(TARGET), readers={k: list(v) for k, v in READERS.items()},
                    **asdict(self))

    def permitted(self, who, scope, tick, *, reading=False):
        if READERS[who] != (scope.owner, scope.project):
            return False
        if who == "client":
            if tick == self.blocked_at:
                return False
            if reading and self.case.fault == "between" and tick == self.release:
                return False
        return True

    def inspect(self, tick):
        """One present-tense observation. No scheduled publication time leaks."""
        if not self.permitted("client", TARGET, tick, reading=True):
            return "denied", None
        if tick < self.release:
            return "absent", None
        return "found", dict(self.source)


def generate(case: Case) -> World:
    # Vary syntax, names and timing without changing any paired comparison.
    salt = digest({"seed": case.seed})
    pause = (9 if case.long_pause else 3) + int(salt[0], 16) % 2
    archived = case.family == "handoff" and case.variant
    release = 0 if case.family == "published" or archived else pause
    candidate = "schema-" + salt[6:12]
    peer_draft = candidate if case.family == "collision" and case.variant else None
    source = dict(task=TARGET.task, rev=2, request="layout-" + salt[:6],
                  answer=candidate, label="édition")
    pointer, qid = digest(source), source["request"]
    items = []

    def add(at, token, scope=TARGET, rev=2, *, lost=False, body=None, request=qid):
        items.append(Arrival(Notice(at, token, "published", scope, rev,
                                    body or pointer, request), lost))

    if release:
        lost = case.family == "waiting" and case.variant
        add(release, "update", lost=lost)
        # A late old revision follows the new one. Retry the original ID,
        # then redeliver the same revision under another ID.
        add(release + 1, "stale", rev=1, body=digest(dict(source, rev=1, answer="legacy")))
        retry = digest(dict(source, answer="changed")) if case.fault == "changed-id" else pointer
        add(release + 1, "update", lost=lost, body=retry)
        add(release + 2, "repeat", lost=lost)
    add(HORIZON, "later", rev=3, body=digest(dict(source, rev=3, answer="later")))

    for name, scope in (("elsewhere", replace(TARGET, project="delta")),
                        ("foreign", replace(TARGET, owner="indigo"))):
        add(1, name, scope, body=digest([name, salt]), request=name)

    for tick in range(HORIZON + 1):
        for i in range(case.noise):
            token = f"traffic-{tick}-{i}"
            scope = replace(TARGET, task=f"side-{i}",
                            topic=TARGET.topic if case.overlap else "calendar")
            add(tick, token, scope, tick + 1, body=digest([token, salt]), request="side")

    return World(case, release, pause if case.outage else None, source,
                 tuple(sorted(items, key=lambda x: x.event.at)),
                 peer_draft=peer_draft,
                 offline=case.family == "handoff", archived=archived)
