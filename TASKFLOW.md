# Revising a plan more than once

Run the offline example from the checkout with CPython 3.12.

```sh
python -I -B taskflow_demo.py
python -I -B -m unittest discover -s tests -t . -p test_taskflow.py -v
```

A designer waits for approval to print a proof. Two notices arrive at tick
1. The withdrawal arrives first but takes effect at tick 4. The approval
is already valid. Follow the [demo](taskflow_demo.py) output in order.

| Tick | Observation | Consequence |
|---|---|---|
| 0 | Draft, revision 1 | Wait for approval |
| 1 | Future withdrawal, then current proof | Defer revision 3 and resume on revision 2 |
| 2 | Safe boundary, fresh read of the proof | Prepare the print job |
| 3 | Simulated restart | Keep the timer and cursor |
| 4 | Timer fires, fresh read of the withdrawal | Stop before printing, zero writes |

The two plan changes occur on source reads. A timer only makes a notice
eligible for routing. The driver visits every safe boundary even after a
plan change. Compare revision and source as well as the next action. A new
proof can require new work even if both reads say `prepare`.

## Driver contract

Use one [Receiver](acb/taskflow.py) per synthetic task. Construct it with
`Receiver(scope, actor, mode, cursor)`. Scope has exactly `space`, `project`,
`task` and `topic`. The last field filters notices. Mode is `waiting` or
`busy`. Identifiers match `[A-Za-z0-9._-]+`. Integers are exact Python
integers in 0 through 2⁵³−1, with revisions starting at 1. Flags are booleans.
The trusted driver supplies nondecreasing ticks, allowing multiple calls
at one tick. Use `step(op, at, **fields)` with these fields.

| Operation | Fields | Meaning |
|---|---|---|
| access | read, act | Set current rights |
| put | rev, stage, goal, owner, source, since, seen | Publish an immutable card with seen equal to the current tick |
| bind | epoch | Reopen a revoked subscription in its current epoch |
| restart | none | Restore serialized state in memory |
| notify | id, space, project, task, topic, epoch, rev, level, ref, expires | Submit a source pointer |
| read | as_of, known_at | Read the highest revision effective and known by the given cutoffs, both at most the current tick |
| attempt | goal, rev, lose_reply | Recheck authority and current approval under the write lock |
| reconcile | goal | Resolve an uncertain receipt while readable |

Apply control changes and publications first. Call `due(at)` each tick
before new deliveries. It consumes matured timers in descending numerical
revision order and returns one action and reference per disposition,
including ignored notices. Then deliver new notices, inspect sources at safe
boundaries and submit any conditional attempts. A proposed card may have
a null owner. Other stages are approved, executed and cancelled.

The initial binding has epoch 0 and no rights. Losing read access advances
`state["epoch"]`, invalidates the binding and drops buffers, timers and
notice IDs. Granting access permits direct reads. Reopening delivery also
requires a fresh `bind(epoch)` while readable. This resets `state["cursor"]`
to 0 and preserves mode. Repeating an active bind leaves the cursor intact.
Trusted `handover(actor)` replaces the recipient, invalidates the previous
subscription and clears rights. `close()` permanently disables this receiver.

## Routing and effects

Foreign, inaccessible, expired or unbound notices are ignored. Expiry is
exclusive. A live accepted ID has immutable content within its epoch,
apart from delivery time. A retry or revision at or behind the cursor is
ignored. Eligible notices must name a published revision and its exact
source. A future notice returns `defer` with a null reference and keeps one
active timer per revision. It leaves the cursor and current buffer alone.
A new ID may replace an expired notice. The old dismissal remains visible
at maturity. Timer delivery rechecks access, binding, expiry, cursor and
the highest applicable source.

Only a current route advances the cursor and replaces the single pending
pointer. Info enters a digest for `release(at, reading=True)`. A warning
queues for a safe boundary. Critical signals resume a waiting worker into
busy mode or interrupt a busy worker. For warning and critical, use
`fetch(at)` for the fresh view or `release(at, safe=True)` for the reference.
Both revalidate the pending source and consume it once. Neither consumes a
future timer.

The actor comes from the trusted session. An explicit attempt actor must
match. The synthetic sink keys receipts by space, project, task and goal.
One receiver owns that task's journal across owner and revision changes.
A lost reply returns `unknown`, retries return `pending`, and reconciliation
leaves a `duplicate` receipt. The auditor can count writes in `receiver.audit`.
The lock and restart model cover a single in-memory receiver. They provide
no cross-process persistence or real delivery guarantees. This example
does not change the [frozen feed comparison](FEED.md).
