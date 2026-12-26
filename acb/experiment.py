"""Generate evidence without using the answer checker."""

from dataclasses import asdict

from .codec import digest
from .engine import Engine
from .policy import Settings
from .scenarios import Case, generate


def execute(case: Case, settings: Settings):
    world = generate(case)
    operations = Engine(world, settings).run()
    effects = [r["tick"] for r in operations if r["op"] == "apply"]
    claims = dict(total=sum(r["cost"] for r in operations),
                  max_depth=max(r.get("depth", 0) for r in operations),
                  application_ticks=effects,
                  deliveries=sum(r["op"] == "deliver" for r in operations),
                  inserted_bytes=sum(r["bytes"] for r in operations if r["op"] == "insert"),
                  restored_bytes=sum(r["bytes"] for r in operations if r["op"] == "restore"))
    trace = dict(profile="acb/trace/1", case=asdict(case), settings=asdict(settings),
                 history=world.snapshot(), operations=operations, claims=claims)
    return dict(trace=trace, sha256=digest(trace))
