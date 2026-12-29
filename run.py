"""Run or independently verify offline ACB evidence on CPython 3.12."""

import argparse
from pathlib import Path
import sys
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parent))

from acb.codec import line, read_file
from acb.display import table
from acb.measure import measure
from acb.policy import EXPANDED, Settings
from acb.scenarios import Case, FAMILIES, FAULTS, NOISE, SEED
from acb.study import TRACE_LIMIT, check_study, compare, decode, write_new


def options():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("case", "check", "compare", "check-study"):
        cmd = actions.add_parser(action, allow_abbrev=False)
        cmd.add_argument("--seed", type=int, default=SEED)
        cmd.add_argument("--input" if action.startswith("check") else "--output",
                         dest="path", type=Path, required=True)
        if action in ("case", "check"):
            cmd.add_argument("--family", choices=FAMILIES, required=True)
            cmd.add_argument("--mode", choices=EXPANDED, required=True)
            for flag in ("long-pause", "outage", "overlap", "variant"):
                cmd.add_argument("--" + flag, action="store_true")
            cmd.add_argument("--noise", type=int, choices=NOISE, default=0)
            cmd.add_argument("--repair", type=int, choices=[1, 4], default=1)
            cmd.add_argument("--period", type=int, choices=[2, 4], default=2)
            cmd.add_argument("--capacity", type=int, choices=[256, 4096], default=4096)
            cmd.add_argument("--fault", choices=FAULTS, default="none")
            if action == "check":
                cmd.add_argument("--explain", action="store_true")
    return parser.parse_args()


def main():
    # Keep redirected Windows output identical to the UTF-8 evidence files.
    sys.stdout.reconfigure(encoding="utf-8", newline="\n")
    args = options()
    if args.action in ("compare", "check-study"):
        study = (compare if args.action == "compare" else check_study)(args.path, args.seed)
        print(f"PASS {args.action} | {study['histories']} histories | {study['runs']} audited runs")
        print(table(study["groups"]["primary"]))
        return
    case = Case(args.family, args.long_pause, args.outage, args.overlap, args.variant,
                args.noise, args.repair, args.seed, args.fault)
    settings = Settings(args.mode, args.period, args.capacity)
    if args.action == "case":
        from acb.experiment import execute

        bundle = execute(case, settings)
        write_new(args.path, line(bundle))
        print("Created trace", bundle["sha256"])
    else:
        bundle = decode(read_file(args.path, TRACE_LIMIT))
        result = measure(bundle, case, settings)
        if args.explain:
            for row in bundle["trace"]["operations"]:
                details = {k: v for k, v in row.items() if k not in ("tick", "actor", "op", "cost")}
                print(f"{row['tick']:2} {row['actor']:9} {row['op']:9} {row['cost']:2}  "
                      + line(details).decode().rstrip())
            print("Verified metrics")
        print(line(result).decode().rstrip())


if __name__ == "__main__":
    try:
        main()
    except (OSError, EOFError, zlib.error, ValueError, RecursionError, TypeError, KeyError) as error:
        sys.exit(f"invalid run: {error}")
