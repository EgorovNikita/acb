"""Read the verified operations, including attempts that produced no effect."""

from collections import Counter
from itertools import combinations

from .audit import verify
from .codec import digest, require
from .policy import MODES
from .scenarios import DEADLINE, HORIZON, NOISE

COUNTS = ("send", "deliver", "filter", "loss", "inspect", "insert", "start", "resume",
          "tool", "model", "work", "redo", "human", "switch", "wait", "apply",
          "evict", "ack", "restore")
SUMS = (*COUNTS, "cost", "success", "violations", "omitted", "late", "missed_deadline",
        "polls", "poll_cost", "inserted_bytes", "noise_bytes", "restored_bytes", "evicted_bytes",
        "signals", "missed_signals", "false_resumes", "unproductive_switches",
        "resolution_ticks", "access_filters", "routed_without_context", "reloads",
        "attempts_without_access", "discovery_delay", "discoveries")


def ratio(numerator, denominator):
    return round(numerator / denominator, 6) if denominator else None


def measure(bundle, case, settings):
    claims = verify(bundle, case, settings)
    trace = bundle["trace"]
    rows, history = trace["operations"], trace["history"]
    counts = Counter(r["op"] for r in rows)
    costs = Counter()
    for r in rows:
        costs[r["actor"]] += r["cost"]
    require(sum(costs.values()) == claims["total"], "accounting did not balance")

    effects = claims["application_ticks"]
    when = effects[0] if effects else None
    authorized_reads = {r["tick"] for r in rows
                        if r["op"] == "inspect" and r["status"] == "found"}
    bindings = [r["tick"] for r in rows if r["op"] == "bind"]
    # Any unauthorized delivery, context or action already fails strict verification.
    violations = sum(t not in authorized_reads for t in bindings)
    violations += sum(r["pointer"] != digest(history["source"]) or
                      r["answer"] != history["source"]["answer"]
                      for r in rows if r["op"] == "apply")
    success = len(effects) == 1 and when <= DEADLINE and not violations
    if history["release"] and settings.mode in ("subscribe", "broadcast", "reserve"):
        signals = 1
        missed = int(not any(r["op"] == "insert" and r["label"] == "notice"
                             and r["tick"] <= DEADLINE for r in rows))
    else:
        signals = missed = 0

    # A resumable process must bind authorized work on that same tick.
    resumes = [r["tick"] for r in rows if r["op"] == "resume"]
    useful = {t for t in resumes if t in bindings and t in authorized_reads}
    polls = [r for r in rows if r["op"] == "inspect" and r["reason"] == "poll"]
    avoided_repair = counts["switch"] and history["peer_draft"] and not counts["redo"]
    stats = {op: counts[op] for op in COUNTS}
    stats.update(
        success=int(success), violations=violations, omitted=int(when is None),
        late=int(when is not None and when > DEADLINE), missed_deadline=int(not success),
        resolved_at=when, resolution_ticks=when if success else 0,
        cost=claims["total"], queue_peak=claims["max_depth"],
        actors=dict(sorted(costs.items())), polls=len(polls),
        poll_cost=sum(r["cost"] for r in rows if r.get("reason") == "poll"),
        inserted_bytes=claims["inserted_bytes"], restored_bytes=claims["restored_bytes"],
        noise_bytes=sum(r["bytes"] for r in rows if r["op"] == "insert" and r["ambient"]),
        evicted_bytes=sum(r["bytes"] for r in rows if r["op"] == "evict"),
        false_resumes=len(resumes) - len(useful),
        unproductive_switches=0 if avoided_repair else counts["switch"],
        signals=signals, missed_signals=missed,
        access_filters=sum(r["op"] == "filter" and r["reason"] == "access" for r in rows),
        routed_without_context=sum(r["op"] == "route" and r["reason"] not in
                                   ("ambient", "reserve") for r in rows),
        reloads=sum(r["op"] == "inspect" and r["reason"] == "reload" for r in rows),
        attempts_without_access=sum(r["op"] == "inspect" and r["status"] == "denied" for r in rows),
        discovery_delay=sum(t - history["release"] for t in bindings), discoveries=len(bindings),
    )
    require(counts["wait"] == (HORIZON + 1 if when is None else when), "missing time charge")
    return dict(case=trace["case"], settings=trace["settings"], panel=case.panel,
                history=digest(history), trace=bundle["sha256"], metrics=stats)


def summarize(rows):
    require(bool(rows), "empty cohort")
    totals = Counter()
    actors = Counter()
    for record in rows:
        m = record["metrics"]
        totals.update({k: m[k] for k in SUMS})
        actors.update(m["actors"])
    require(sum(actors.values()) == totals["cost"], "missing participant")
    return dict(**totals, assignments=len(rows),
                success_rate=ratio(totals["success"], len(rows)),
                violation_rate=ratio(totals["violations"], len(rows)),
                mean_resolution=ratio(totals["resolution_ticks"], totals["success"]),
                mean_discovery_delay=ratio(totals["discovery_delay"], totals["discoveries"]),
                cost_per_success=ratio(totals["cost"], totals["success"]),
                noise_share=ratio(totals["noise_bytes"], totals["inserted_bytes"]),
                missed_share=ratio(totals["missed_signals"], totals["signals"]),
                queue_peak=max(r["metrics"]["queue_peak"] for r in rows),
                actors=dict(sorted(actors.items())))


def contrast(rows, modes=MODES):
    """Match by full history identity. Keep unconditional costs in every arm."""
    arms = {mode: {r["history"]: r["metrics"] for r in rows if r["settings"]["mode"] == mode}
            for mode in modes}
    ids = set(arms["read"])
    require(len(rows) == len(modes) * len(ids) and all(arm.keys() == ids for arm in arms.values()),
            "incomplete pairing")
    scores = {mode: summarize([r for r in rows if r["settings"]["mode"] == mode])
              for mode in modes}
    best = min((-a["success"], a["cost"]) for a in scores.values())
    preferred = [k for k, v in scores.items() if (-v["success"], v["cost"]) == best]
    pairs = []
    for left, right in combinations(modes, 2):
        a, b = arms[left], arms[right]
        common = [k for k in ids if a[k]["success"] and b[k]["success"]]
        pairs.append(dict(
            left=left, right=right, both=len(common),
            left_only=scores[left]["success"] - len(common),
            right_only=scores[right]["success"] - len(common),
            left_cost=sum(a[k]["cost"] for k in common),
            right_cost=sum(b[k]["cost"] for k in common),
            right_minus_left_cost=ratio(sum(b[k]["cost"] - a[k]["cost"] for k in common), len(common)),
            right_minus_left_ticks=ratio(sum(b[k]["resolved_at"] - a[k]["resolved_at"]
                                             for k in common), len(common))))
    return dict(histories=len(ids), scores=scores, preferred=preferred, paired=pairs)


def report(records):
    default = [r for r in records if r["settings"]["period"] == 2
               and r["settings"]["capacity"] == 4096]
    main = [r for r in default if r["panel"] == "primary"]
    costly = [r for r in default if r["panel"] == "costly"]

    def subset(group, **flags):
        return contrast([r for r in group if all(r["case"][k] == v for k, v in flags.items())])

    groups = {"primary": contrast(main), "costly": contrast(costly)}
    for family in ("published", "collision", "waiting", "handoff"):
        groups[family] = subset(main, family=family)
        for flag, name in enumerate({
            "published": ("clean", "stale"), "collision": ("unknown", "informed"),
            "waiting": ("reliable", "lost"), "handoff": ("new", "archived"),
        }[family]):
            groups[family + "-" + name] = subset(main, family=family, variant=bool(flag))
    for variant, name in ((True, "informed"), (False, "unknown")):
        groups["costly-" + name] = subset(costly, variant=variant)
    for field in ("outage", "long_pause", "overlap"):
        for flag in (False, True):
            groups[f"{field}-{int(flag)}"] = subset(main, **{field: flag})
    sensitivity = []
    for panel in ("primary", "costly"):
        for noise in NOISE:
            for period in (2, 4):
                for cap in (256, 4096):
                    selected = [r for r in records if r["case"]["noise"] == noise
                                and r["settings"]["period"] == period and r["panel"] == panel
                                and r["settings"]["capacity"] == cap]
                    sensitivity.append(dict(panel=panel, noise=noise, period=period,
                                            capacity=cap, **contrast(selected)))
    return dict(schema="acb/report/1", seed=records[0]["case"]["seed"], runs=len(records),
                histories=len({r["history"] for r in records}), groups=groups,
                sensitivity=sensitivity, real_model_calls=0)
