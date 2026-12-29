"""Matched reports. Recompute from the assigned design before trusting any hash."""

from collections import Counter
from itertools import combinations, product

from . import panel, scenarios
from .codec import digest, inventory, line, read_file, require
from .experiment import execute
from .measure import contrast, measure, ratio
from .policy import EXPANDED, Settings

FILES = {"original.jsonl", "panel.jsonl", "summary.json"}


def original():
    for case in scenarios.design():
        for period, cap, mode in product((2, 4), (256, 4096), EXPANDED):
            settings = Settings(mode, period, cap)
            bundle = execute(case, settings)
            record = measure(bundle, case, settings)
            record["discovery"] = [[r["tick"], r.get("reason", r["op"])]
                                   for r in bundle["trace"]["operations"]
                                   if r["op"] in ("inspect", "arm", "cancel")]
            yield record


def original_summary(rows):
    results = {}
    for cohort, period, cap in product(("primary", "costly"), (2, 4), (256, 4096)):
        group = [r for r in rows if r["panel"] == cohort and r["settings"]["period"] == period
                 and r["settings"]["capacity"] == cap]
        summary = contrast(group, EXPANDED)
        summary["probes"] = {m: dict(Counter(kind for r in group if r["settings"]["mode"] == m
                                              for _, kind in r["discovery"])) for m in EXPANDED}
        results[f"{cohort}-{period}-{cap}"] = summary
    return results


# Reprice without importing the simulated ledger's tariff.
PRICES = dict(send=2, deliver=1, tool=3, inspect=2, switch=3, start=4, resume=2,
              model=8, work=4, apply=1, wait=2, ack=1, cursor=1, loss=0, stop=0,
              change=0, route=0, cancel=0, arm=0, filter=0, evict=0)


def score(trace):
    w = trace["world"]
    rows = trace["operations"]
    total = noise = inserted = 0
    for r in rows:
        if r["op"] in ("insert", "restore"):
            size = len(r["frame"].encode())
            require(size == r["bytes"] and size <= 256, "invalid frame")
            cost = (size + 63) // 64
            if r["op"] == "insert":
                inserted += size
                if r["ambient"]:
                    noise += size
        else:
            cost = PRICES[r["op"]]
        require(cost == r["cost"], "fee mismatch")
        total += cost

    def times(op, **conditions):
        return [r["tick"] for r in rows if r["op"] == op
                and all(r.get(k) == v for k, v in conditions.items())]

    calls = Counter(r["reason"] for r in rows if r["op"] == "inspect")
    require(times("inspect", reason="final") == [w["deadline"]] and calls["intake"] == 1
            and calls["reserve"] <= int(trace["mode"] == "reserve"), "inspection budget")
    require(len(times("change")) <= 1, "repeated change")
    changes = times("change")
    arrivals = times("route")
    reads = times("inspect", reason="fetch")
    effects = times("apply")
    required = w["history"] == "approve" and not w["revoke"]
    changed = w["history"] != "quiet" or w["revoke"]
    require(changed == bool(changes), "missing or spurious change")
    require(not w["revoke"] or not any(
        r["tick"] >= 3 and (r["op"] in ("deliver", "insert", "apply")
                            or (r["op"] == "inspect" and r["stage"] != "denied"))
        for r in rows), "access leak")
    require(len(effects) == sum(row["writes"] for row in trace["audit"]), "write mismatch")
    require(not effects or (required and effects == [w["deadline"]]
                             and len(times("work", reason="approved")) == 2
                             and times("apply", rev=2) == effects), "unsafe effect")
    latency = changes[0] - 3 if changes else None
    delay = changes[0] - arrivals[0] if arrivals and reads else None
    require(delay is None or delay >= 0, "backwards reaction")
    return dict(success=int(required == bool(effects)), required=int(required),
                misses=int(required and not effects), violations=0, cost=total,
                delivered=len(arrivals), fetch=len(reads), changes=len(changes),
                writes=len(effects), lost_work=sum(t >= 3 and changed
                                                  for t in times("work", reason="speculate")),
                resumes=len(times("resume")), false_resumes=sum(
                    not changed or t < 3 or t not in changes for t in times("resume")),
                inserted=inserted, noise=noise, reserve=calls["reserve"], poll=calls["poll"],
                final=calls["final"], intake=calls["intake"], cancelled=len(times("cancel")),
                switches=len(times("switch")), latency=latency, from_signal=delay)


def panel_rows():
    for w in panel.design():
        for mode in EXPANDED:
            trace = panel.simulate(w, mode)
            yield dict(trace=trace, sha256=digest(trace), metrics=score(trace))


def paired(group):
    arms = {m: {r["trace"]["history"]: r["metrics"] for r in group
                if r["trace"]["mode"] == m} for m in EXPANDED}
    ids = set(arms["read"])
    require(len(group) == len(ids) * len(arms) and all(ids == a.keys() for a in arms.values()),
            "incomplete panel")
    totals = {}
    for name, arm in arms.items():
        counts = Counter()
        for row in arm.values():
            counts.update({k: v for k, v in row.items() if k not in ("latency", "from_signal")})
        for key in ("latency", "from_signal"):
            delays = [r[key] for r in arm.values() if r[key] is not None]
            counts["mean_" + key] = ratio(sum(delays), len(delays))
            counts["n_" + key] = len(delays)
        totals[name] = dict(counts, cost_per_success=ratio(counts["cost"], counts["success"]),
                            noise_share=ratio(counts["noise"], counts["inserted"]))
    pairs = []
    for left, right in combinations(arms, 2):
        a, b = arms[left], arms[right]
        common = [i for i in ids if a[i]["latency"] is not None and b[i]["latency"] is not None]
        pairs.append(dict(left=left, right=right,
                          both=sum(a[i]["success"] * b[i]["success"] for i in ids),
                          gained=sum(b[i]["success"] > a[i]["success"] for i in ids),
                          lost=sum(b[i]["success"] < a[i]["success"] for i in ids),
                          cost_delta=sum(b[i]["cost"] - a[i]["cost"] for i in ids),
                          work_saved=sum(a[i]["lost_work"] - b[i]["lost_work"] for i in ids),
                          paired_changes=len(common),
                          mean_ticks_saved=ratio(sum(a[i]["latency"] - b[i]["latency"]
                                                     for i in common), len(common))))
    return dict(histories=len(ids), scores=totals, paired=pairs)


def panel_summary(rows):
    result = {"all": paired(rows)}
    for key, values in panel.FACTORS.items():
        for value in values:
            result[f"{key}-{value}"] = paired([r for r in rows if r["trace"]["world"][key] == value])
    return result


def compare(path, check=False):
    if check:
        inventory(path, FILES)
    else:
        path.mkdir()
    results = {}
    for label, generator, summarize in (("original", original, original_summary),
                                        ("panel", panel_rows, panel_summary)):
        rows = list(generator())
        blob = b"".join(map(line, rows))
        target = path / (label + ".jsonl")
        if check:
            require(read_file(target, 64 << 20) == blob, "changed " + label)
        else:
            with target.open("xb") as f:
                f.write(blob)
        results[label] = summarize(rows)
    summary = path / "summary.json"
    if check:
        require(read_file(summary) == line(results), "changed aggregates")
    else:
        with summary.open("xb") as f:
            f.write(line(results))
    return results
