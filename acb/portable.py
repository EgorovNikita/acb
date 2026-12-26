"""Trusted local registry for a single depbridge/1.0.0 artifact.

Only the selected query is returned across the lookup boundary. This adapter
does not answer compatibility questions or distribute policies to readers.
"""

import re
from pathlib import Path

from .codec import digest, fields, natural, parse, read_file, require, sha
from .subscription import Notice, Scope

PROTOCOL = "depbridge/1.0.0"
FACT_TYPES = {
    "requires": ("parent child minimum", ("minimum",)),
    "version": ("component version", ("version",)),
    "waiver": ("rule accept until", ("accept", "until")),
    "revoke": ("waiver", ()),
}


def identifier(value) -> bool:
    return type(value) is str and re.fullmatch(r"[a-zA-Z0-9._-]{1,96}", value) is not None


def rows(value) -> bool:
    return type(value) is list and 0 < len(value) <= 4096


def parse_file(raw: bytes):
    require(b"\r" not in raw and raw.endswith(b"\n"), "expected LF-terminated input")
    return parse(raw)


def index_queries(facts, queries) -> dict:
    fields(facts, "protocol facts")
    require(facts["protocol"] == PROTOCOL and rows(facts["facts"]) and rows(queries),
            "unsupported artifact")
    by_id, path, requests = {}, {}, {}
    sources = set()
    for record in facts["facts"]:
        require(type(record) is dict and type(record.get("kind")) is str
                and record["kind"] in FACT_TYPES, "unknown fact type")
        kind = record["kind"]
        extra, numbers = FACT_TYPES[kind]
        fields(record, "kind id source project since seen " + extra)
        for key in ("since", "seen", *numbers):
            require(natural(record[key]), "invalid fact number")
        for key in ("id", "source", *extra.split()):
            if key not in numbers:
                require(identifier(record[key]), "invalid fact identifier")
        require(record["project"] == "*" if kind == "requires" else identifier(record["project"]),
                "invalid fact scope")
        require(record["id"] not in by_id and record["source"] not in sources,
                "duplicate fact or source")
        sources.add(record["source"])
        by_id[record["id"]] = record
        if kind == "requires":
            parent, child = record["parent"], record["child"]
            require(parent not in path and child not in path.values(), "nonlinear requirements")
            path[parent] = child

    roots = set(path) - set(path.values())
    require(len(roots) == 1 and len(path) <= 8, "expected one short path")
    root = next(iter(roots))
    visited = {root}
    node = root
    while node in path:
        node = path[node]
        require(node not in visited, "cycle")
        visited.add(node)
    require(len(visited) == len(path) + 1, "disconnected requirement")

    for record in by_id.values():
        if record["kind"] == "version":
            require(record["component"] in visited, "unbound component")
        elif record["kind"] == "waiver":
            require(by_id.get(record["rule"], {}).get("kind") == "requires"
                    and record["until"] > record["since"], "invalid waiver")
        elif record["kind"] == "revoke":
            waiver = by_id.get(record["waiver"], {})
            require(waiver.get("kind") == "waiver" and waiver["project"] == record["project"],
                    "unbound revocation")

    for query in queries:
        fields(query, "qid project root as_of known_at local")
        local = query["local"]
        fields(local, "reviewed hidden")
        hidden = local["hidden"]
        require(identifier(query["qid"]) and query["qid"] not in requests
                and identifier(query["project"]) and query["root"] == root
                and natural(query["as_of"]) and natural(query["known_at"])
                and type(local["reviewed"]) is bool and type(hidden) is list
                and len(hidden) <= 4096 and all(identifier(s) and s in sources for s in hidden)
                and len(hidden) == len(set(hidden)), "invalid request or unknown source")
        requests[query["qid"]] = query
    return requests


def notice(row, previous: int) -> Notice:
    fields(row, "at id kind task topic rev artifact qid")
    require(natural(row["at"]) and row["at"] > previous and natural(row["rev"]),
            "out-of-order occurrence or invalid revision")
    require(all(identifier(row[k]) for k in ("id", "task", "topic", "qid"))
            and row["kind"] in ("closed", "published") and type(row["artifact"]) is str
            and re.fullmatch(r"[a-f0-9]{64}", row["artifact"]), "invalid event")
    return Notice(row["at"], row["id"], row["kind"],
                  Scope("local", "registry", row["task"], row["topic"]),
                  row["rev"], row["artifact"], row["qid"])


class Registry:
    """One trusted input read. Only an authorized fetch returns a request."""

    def __init__(self, path: Path):
        self.path = path
        self.binding = None
        self.audit = []

    def _open(self, expected: str):
        require(self.binding is None, "more than one artifact read")
        raw = {name: read_file(self.path / (name + ".json")) for name in ("facts", "queries")}
        hashes = {name: sha(data) for name, data in raw.items()}
        pointer = digest(hashes)
        require(pointer == expected, "artifact digest mismatch")
        index = index_queries(parse_file(raw["facts"]), parse_file(raw["queries"]))
        self.binding = pointer, frozenset(index)
        return index, hashes, {k: len(v) for k, v in raw.items()}

    def fetch(self, message: Notice, allowed: bool) -> dict:
        require(allowed, "access changed before read")
        index, hashes, sizes = self._open(message.artifact)
        require(message.qid in index, "unknown query")
        selected = index[message.qid]
        self.audit.append(dict(at=message.at, artifact=message.artifact, qid=message.qid,
                               query_sha256=digest(selected), files=hashes, bytes=sizes))
        return selected

    def validate_stream(self, events):
        """Trusted caller only, after routing. A skipped task cannot hide bad input."""
        if self.binding is None:
            self._open(events[0]["artifact"])
        pointer, queries = self.binding
        require(all(r["artifact"] == pointer and r["qid"] in queries for r in events),
                "unbound reference in stream")
