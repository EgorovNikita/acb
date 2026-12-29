"""Run an offline approval and cancellation across two safe boundaries."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from acb.codec import line
from acb.taskflow import Receiver


def demo():
    scope = dict(space="studio", project="atlas", task="proof", topic="print")
    receiver = Receiver(scope, "designer", "waiting", 1)
    step = receiver.step
    for at in range(5):
        if at == 0:
            step("access", at, read=True, act=True)
            step("put", at, rev=1, stage="proposed", owner=None, goal="print",
                 source="draft", seen=at, since=at)
        if at == 1:
            step("put", at, rev=2, stage="approved", owner="designer", goal="print",
                 source="proof", seen=at, since=at)
            step("put", at, rev=3, stage="cancelled", owner="designer", goal="print",
                 source="withdrawal", seen=at, since=4)
        if at == 3:
            step("restart", at)
        for route in receiver.due(at):
            yield dict(at=at, timer=route)
        if at == 0:
            yield dict(at=at, intake=step("read", at, as_of=at, known_at=at))
        if at == 1:
            for rev, ref in [(3, "withdrawal"), (2, "proof")]:
                route = step("notify", at, **scope, epoch=0, id=f"event-{rev}", rev=rev,
                             level="critical", ref=ref, expires=6)
                yield dict(at=at, notice=route)
        if at in (2, 4):
            view = receiver.fetch(at)
            if view:
                yield dict(at=at, plan=view)
    yield dict(at=4, writes=sum(row["writes"] for row in receiver.audit))


if __name__ == "__main__":
    for row in demo():
        sys.stdout.buffer.write(line(row))
