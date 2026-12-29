"""Write or replay both paired five-arm comparisons in an external directory."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from acb.comparison import compare

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "check"))
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    summary = compare(args.directory, args.action == "check")
    for group, key in (("original", "primary-2-4096"), ("panel", "all")):
        print(group, key)
        for name, row in summary[group][key]["scores"].items():
            print(name, row["success"], row["cost"], row["cost_per_success"])
