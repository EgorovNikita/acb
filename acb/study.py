"""Streaming study writer and offline replay of its complete evidence."""

import gzip
from itertools import product
from pathlib import Path

from .codec import inventory, line, parse, read_file, require
from .display import markdown
from .measure import measure, report
from .policy import MODES, Settings
from .scenarios import design

TRACE_LIMIT = 4 * 1024 * 1024
ARTIFACTS = {"traces.jsonl.gz", "runs.jsonl", "summary.json", "report.md"}


def assignments(seed):
    for case in design(seed):
        for period, capacity, mode in product((2, 4), (256, 4096), MODES):
            yield case, Settings(mode, period, capacity)


def write_new(path: Path, data: bytes):
    with path.open("xb") as stream:
        stream.write(data)


def compare(dest: Path, seed: int):
    from .experiment import execute

    dest.mkdir()
    records = []
    with (dest / "traces.jsonl.gz").open("xb") as out, gzip.GzipFile(
            filename="", fileobj=out, mode="wb", compresslevel=3, mtime=0) as traces, (
            dest / "runs.jsonl").open("xb") as runs:
        for case, settings in assignments(seed):
            bundle = execute(case, settings)
            record = measure(bundle, case, settings)
            traces.write(line(bundle))
            runs.write(line(record))
            records.append(record)
    result = report(records)
    write_new(dest / "summary.json", line(result))
    write_new(dest / "report.md", markdown(result))
    return result


def decode(raw):
    require(len(raw) <= TRACE_LIMIT, "trace too large")
    obj = parse(raw)
    require(line(obj) == raw, "expected canonical trace")
    return obj


def check_study(dest: Path, seed: int):
    inventory(dest, ARTIFACTS)
    for name in ARTIFACTS:
        path = dest / name
        require(path.is_file() and not path.is_symlink() and path.stat().st_nlink == 1
                and path.stat().st_size <= 256 * 1024 * 1024, "invalid study file")
    records = []
    with gzip.open(dest / "traces.jsonl.gz", "rb") as traces, (
            dest / "runs.jsonl").open("rb") as runs:
        for case, settings in assignments(seed):
            bundle = decode(traces.readline(TRACE_LIMIT + 1))
            record = measure(bundle, case, settings)
            require(runs.readline(65537) == line(record), "run metrics mismatch")
            records.append(record)
        require(not traces.read(1) and not runs.read(1), "unexpected extra run")
    result = report(records)
    require(read_file(dest / "summary.json") == line(result), "summary mismatch")
    require(read_file(dest / "report.md") == markdown(result), "display mismatch")
    return result
