"""Offline delivery driver. The live handler receives one occurrence at a time."""

from pathlib import Path

from .codec import fields, inventory, line, natural, parse, read_file, require, sha
from .portable import PROTOCOL, Registry, identifier, notice, parse_file, rows
from .subscription import Identity, Scope, Subscription


def receive(gate, message, allowed, fetch):
    reason = gate.offer(message, allowed())
    if reason == "reserve":
        try:
            request = fetch(message, allowed())
            require(request["qid"] == message.qid, "query binding mismatch")
        except Exception:
            gate.release()
            raise
        gate.commit(message)
        return "resume", "verified"
    return ("close" if reason == "close" else "ignore"), reason


def run(folder: Path, output: Path, config: Path) -> dict:
    require(folder.is_absolute(), "use an absolute input directory")
    inventory(folder, {"facts.json", "queries.json", "events.json"})
    require(not output.exists() and not output.is_symlink() and not output.is_junction()
            and output.parent.is_dir() and not output.resolve().is_relative_to(folder.resolve()),
            "expected a new external output directory")
    settings = parse(read_file(config, 4096))
    fields(settings, "protocol")
    require(settings["protocol"] == PROTOCOL, "unknown protocol")
    raw = read_file(folder / "events.json")
    data = parse_file(raw)
    fields(data, "at_start events")
    start = data["at_start"]
    fields(start, "after_rev read_allowed state task topic")
    require(natural(start["after_rev"]) and type(start["read_allowed"]) is bool
            and start["state"] == "waiting" and identifier(start["task"])
            and identifier(start["topic"]) and rows(data["events"]), "invalid subscription")

    def permitted():
        return start["read_allowed"]

    scope = Scope("local", "registry", start["task"], start["topic"])
    gate = Subscription(scope, start["after_rev"])
    identity, registry = Identity(), Registry(folder)
    result, audit = [], []
    previous = -1
    for row in data["events"]:
        event = notice(row, previous)
        previous = event.at
        identity.record(event)
        action, reason = receive(gate, event, permitted, registry.fetch)
        resume = action == "resume"
        result.append(line(dict(at=event.at, action=action,
                                fetch=event.artifact if resume else None,
                                qid=event.qid if resume else None)))
        audit.append(dict(at=event.at, action=action, reason=reason))

    # Check the one-artifact envelope outside the recipient. No speculative
    # read for a stream without an authorized, matching publication.
    if registry.binding is not None:
        pointer, queries = registry.binding
        require(all(r["artifact"] == pointer and r["qid"] in queries for r in data["events"]),
                "unbound reference in stream")
    payload = b"".join(result)
    output.mkdir()
    with (output / "events.jsonl").open("xb") as file:
        file.write(payload)
    return dict(protocol=PROTOCOL, events_sha256=sha(raw), output_sha256=sha(payload),
                deliveries=audit, fetches=registry.audit)
