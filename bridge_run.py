"""Run one depbridge delivery stream. Emit the trusted audit on stdout."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from acb.bridge import run
from acb.codec import line


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    audit = run(args.input, args.output, args.config)
    sys.stdout.buffer.write(line(audit))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, RecursionError) as error:
        sys.exit(f"invalid run: {error}")
