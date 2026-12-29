"""Replay a trusted taskstate/1.0.0 synthetic stream into a new directory."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from acb.codec import line, parse, read_file, require
from acb.feed import replay


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    worlds = read_file(args.input).splitlines()
    require(worlds, "empty stream")
    data = [replay(parse(raw)) for raw in worlds]
    args.output.mkdir()
    for i, name in enumerate(("routes.jsonl", "effects.jsonl")):
        with (args.output / name).open("xb") as out:
            for pair in data:
                out.writelines(map(line, pair[i]))


if __name__ == "__main__":
    main()
