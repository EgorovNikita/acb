# What changed the museum label decision?

Run the synthetic example with CPython 3.12 from the checkout.

```sh
python -I -B signal_demo.py
python -I -B -m unittest discover -s tests -t . -p test_signals.py -v
```

A curator needs an approved label. At intake the source contains a draft.
A critical signal may wake the curator. Only a fresh source read at a safe
boundary can change the plan. Follow the JSON lines in order.

| Case | Delivery and read | Receiver outcome |
|---|---|---|
| reordered | Revision 2 arrives before 1, then repeats. Only the first hint wakes the curator. At tick 2 the curator reads the approved label and switches from wait to prepare. | One simulated write at 2 |
| lost | No hint arrives. The one reserved read at 4 finds the same approval. | One simulated write at 4 |
| stale | After preparation the museum withdraws the label. The next read sees revision 3. A replacement policy replays approval 2. | Refused at 4, zero writes |

## Read a single task

Call `acb.reader.project(records, cut)` with trusted full cards in any
order. Each immutable positive integer revision identifies one card with
`rev, since, seen, stage, source, goal, owner`. Supply `actor, now, as_of,
known_at, read, act, until, hidden, journal` in the cut. Use integer ticks,
both cutoffs at or before now, Boolean rights, a collection of hidden
source IDs and a mapping from goal to pending or done. The caller owns
input validation and isolation by task. Supply the complete receipt
history in the journal.

Choose the largest revision with since at or before as_of and seen at or
before known_at. Missing read rights or a hidden winner produce denied
and stop, with no fallback. An empty readable cut produces unknown and
wait. Both omit evidence through null rev, goal and owner plus empty
sources. Otherwise the projection copies rev, stage, goal and owner
and includes the single winning source in sources. Pending takes priority
and requires reconciliation. Done stops. A proposal waits. Approval allows
preparation only for the owner with act rights while now is strictly
before until. Other stages stop.

## Replace the decision policy

Pass a callable to `Session.inspect(at, adapter)` in
[signals.py](acb/signals.py). Use `intake=True` for the initial direct
read. The [driver](signal_demo.py) supplies monotone ticks, one scope
and an authenticated actor. It uses [taskflow](TASKFLOW.md) to check
scope including topic, version, expiry, binding and source. A valid
critical pointer is consumed at a safe boundary. A conclusive signal read
cancels the one reserve. On loss, call inspect at the reserve tick.

The callable receives a fresh dictionary with rev, stage, goal, owner,
sources, actor, effective act permission and the selected goal's receipt.
It receives no expected next step, future cards, hidden sources, raw
journal, case label or routing history. This is a data boundary for
cooperative Python functions. It provides no process isolation.

Return exactly rev, stage, goal, owner, sources and next. Use the card
identifiers and integer limits in [taskflow](TASKFLOW.md). A malformed
shape raises ValueError. Pass the plan to `Session.accept(at, plan)` at
the intended effect time. The receiver reconstructs the complete plan
under lock and refuses any mismatch. The same deterministic rule drives
the default policy and recheck. Hand-written expectations and the stale
policy exercise the gate. The driver treats accepted preparation as
instantaneous work and submits a conditional attempt under the same lock.
It maps prior execution and completed receipts to done. A pending
receipt requires reconciliation before any further attempt.

The example uses a single in-memory receiver and a serialized trusted
driver. It makes no model calls and measures no transport latency.
It leaves the [frozen comparisons](FEED.md) unchanged.
