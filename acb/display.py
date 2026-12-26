"""Human-readable output built only from the audited aggregates."""


def table(summary):
    lines = ["| Policy | On time | Violations | Omitted | Late | All units | Units/success | Mean tick | Noise bytes | Signals missed |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]

    def value(number):
        return "n/a" if number is None else f"{number:.2f}"

    def share(m, top, base):
        return f"{m[top]}/{m[base]}" if m[base] else "n/a"

    for name, m in summary["scores"].items():
        lines.append(f"| {name} | {m['success']}/{m['assignments']} | {m['violations']} | "
                     f"{m['omitted']} | {m['late']} | {m['cost']} | {value(m['cost_per_success'])} | "
                     f"{value(m['mean_resolution'])} | {share(m, 'noise_bytes', 'inserted_bytes')} | "
                     f"{share(m, 'missed_signals', 'signals')} |")
    return "\n".join(lines)


def markdown(report):
    sections = ["# Synthetic communication study",
                f"Seed {report['seed']}, {report['histories']} histories, {report['runs']} runs. "
                "Primary settings use period 2 and a 4096-byte window. "
                "The value n/a marks a zero denominator. Units include every attempt. "
                "Mean tick includes timely successes only. No real model calls."]
    for name, detail in report["groups"].items():
        title = {"overlap-0": "Different background topic",
                 "overlap-1": "Shared background topic"}.get(name)
        sections.extend(["## " + (title or name.replace("_", " ").replace("-", " ").capitalize()),
                         table(detail)])
    sections.append("## Sensitivity")
    for item in report["sensitivity"]:
        title = (f"### {item['panel'].title()}, {item['noise']} background events per tick, "
                 f"period {item['period']}, {item['capacity']} bytes")
        sections.extend([title, table(item)])
    return ("\n\n".join(sections) + "\n").encode()
