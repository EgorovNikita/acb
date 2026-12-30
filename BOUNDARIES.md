# When does the proposal change?

A curator prepares a museum website update. The proof is approved at
intake. How long will the curator keep preparing after a withdrawal?
Replay the paired examples offline from the checkout with CPython 3.12.

```sh
python -I -B boundary_demo.py
python -I -B -m unittest discover -s tests -t . -p test_boundaries.py -v
```

Each UTF-8 JSON line records one operation. Group lines by `case` and
`mode`, preserving their order. Look for the first `proposal` with
`action_changed` true. These are the ticks when preparation stops.

| Case | Withdrawal effective | Poll | Feed with reserve |
|---|---:|---:|---:|
| cancel-2 | 2 | 3 | 2 |
| cancel-3 | 3 | 3 | 3 |
| cancel-4 | 4 | 6 | 4 |
| lost-2 | 2 | 3 | 5 |
| lost-3 | 3 | 3 | 5 |
| lost-4 | 4 | 6 | 5 |

Both modes start with the same approval, remember the intake observation
and use the same decision function. Poll reads at 0, 3 and 6. Feed reads at
0, on a released hint and at 6. It also reads at 5 if no permitted read
has yet shown a change from intake. With a lost hint the reserve trails
polling by two ticks for the first two withdrawals and beats it by one for
the last. No schedule skips the final read.

## Follow one draft

At intake the driver constructs the draft `post from source-1` in memory
from the approved plan. The `draft` event records its contents before any
transport event, with zero writes. Compare these synthetic feed traces.

| Case | Arrival | Reads | First stop | Final writes |
|---|---|---|---|---:|
| cancel-2 | 2 | 0, 2, 6 | 2 | 0 |
| lost-2 | none | 0, 5, 6 | 5 | 0 |
| stable | none | 0, 5, 6 | never | 1 |

In `phantom` an unsupported claim about revision 99 at tick 2 must leave
the cursor intact. The genuine withdrawal at 4 still prompts a read and
a stop. Try the test suite with
`python -I -B -m unittest discover -s tests -t . -v`.

Use an on-demand check for a single action. Set a timer for a known
expiry. During preparation, keep polling when missing a warning could
cost more than waiting for the next poll. Early reads help when warnings
arrive between polls and work can stop at that boundary. Keep an
independent fallback for lost warnings and recheck before writing.

## What the trace establishes

The [driver](boundary_demo.py) visits safe boundaries 0 through 6. At each
tick it updates sources and permissions, handles due timers and deliveries,
then schedules a read and asks for a proposal if there was a read.
Publication at tick 3 therefore precedes the poll at 3. An addressed
warning can be consumed at the same tick's safe boundary.

* `delivery` records a transport arrival at the trusted router. The hint
  carries scope, identity, revision, reference, priority, epoch and expiry.
  It carries no instruction or source contents. A queued pointer still
  needs an authorized release. See [routing rules](TASKFLOW.md).
* `read` records the reason, permission and current observation. The
  callback receives copies of this view and the remembered intake view.
  A denial supplies no evidence and withholds the remembered view.
  Only the trusted driver sees the schedule, case label and routing log.
* `proposal.changed` compares the whole plan with its predecessor.
  `action_changed` compares just the recommended action. In `repeat` the
  policy keeps recommending the old approval after the curator sees the
  withdrawal. In `forbidden` it cites the correct withdrawal but still
  recommends preparation. Both fail the final [plan check](SIGNALS.md).
* `git_guard` compares the branch version remembered at intake with the
  simulated current head under lock. In `moved` a competing writer moves
  the branch after the final read. A mismatch prevents submission. On a
  match the receiver rechecks the full plan under the same lock.
  `effect` records the result and count of writes by the curator. Only
  `stable` applies once in each mode.

The `retry` case delivers revision 2 before 1, repeats 2 and retries after a
receiver restart. Only one hint prompts a read. In `foreign` a wrong topic
and a wrong project each fail routing. In `future` the router defers a
notice at 1, survives a restart and releases the hint at 4. In `revoke`
loss of read rights clears the timer and later reads return denied.

## Reuse the schedule

Call `acb.boundaries.read_reason(tick, *, feed, delivered, changed, until)`
once per integer tick. Supply Boolean flags for the mode, a just-released
pointer and whether earlier permitted observations established a change.
The last flag depends on evidence even when a policy repeats an old plan.
Use a known exclusive deadline or `None` for `until`. The return value is
one reason or `None` for no read. Intake and final take priority, then the
common deadline timer, then signal or poll and finally reserve. In
`deadline`, both modes read at `now == until == 4`. The same approval has
lost its authority at that instant.

The driver simulates a single receiver, serialized source changes and a
Git ref in memory. It never opens a repository or interrupts a running
agent. The trace measures decisions at safe boundaries. It cannot establish
live delivery latency, preemption, token savings or crash durability. The
[frozen comparisons](FEED.md) are unchanged.

Copyright 2026 Nikita Egorov. Licensed under [Apache-2.0](LICENSE).
