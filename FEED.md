# Reserving one read · offline comparison v2

## Frozen choices

For the additional arm on [the original grid](STUDY.md), register after
an intake miss. Set one alarm for max(1, inclusive deadline minus an upper
bound on remaining work). Use the local repair size during preparation and
zero for an unloaded client. An authorized successful lookup cancels it,
including on the due tick (messages first). Failure spends the alarm,
never the subscription. No inferred release, family, loss indicator,
generator key or future rights. Alarm metadata is free like the old
scheduler. Inspection still costs 5. Keep the four original arms, tariffs,
assignment order within each arm and horizon unchanged. Count wins first
by correctness, then by total cost. At period 2 and cap 4096 require all
previous subscription successes and recoveries on exactly its misses,
zero violations or spurious resumes and a strict saving against polling.

## Independent synthetic panel acb/feed/2

Enumerate the complete Cartesian product below once (288 histories, no
random sampling). Use five paired strategies. Give each a proposed goal at
0, the receiver state and a deadline. An approved revision requires two
ticks of work even if a draft was available. Apply once with a fresh check
at the common release gate D, inclusive. Everyone pays for that last read,
even on silence or denial. It may veto but cannot create completed work.

* Busy, waiting or recovering. Busy can change at even boundaries and
  prepares speculative work each tick from 1 until a change or D. Waiting
  can resume immediately. Recovery restores at 5, then checks each tick.
  A durable receiver can buffer while offline. D is 6 or 10, so the one
  alarm at D−2 can run even during recovery. No second fallback.
* At 3 approve the current goal, record prior execution followed at 4 by
  a proposal for a different goal, or leave the original proposal alone.
  Each third is equally weighted. Thus 1/3 have no target publication.
  Access stays or both rights end before publication at 3. Only 1/3 of
  all histories have a readable target change. A new plan is never an order.
* Target deliveries are immediate, dropped, doubled (retry one tick later)
  or delayed and reordered (latest at 6, older at 7, single change at 7).
  All use critical references expiring at 12. Background at ticks 1..D−1
  is absent or one authorized sibling task and one foreign space per tick,
  same topic. Only an authorized broad channel inserts sibling bulletins.
* Poll at positive even ticks strictly before D. Ask adds an exchange
  with an active peer only for a busy client at intake. This panel has
  no available draft. Use the original collision panel to measure a useful
  answer. Narrow and broad wait for references. Reserve adds one alarm
  to narrow. Deliver before timers. Successful discovery cancels further
  probes. An unchanged proposal leaves the consumer waiting. A denial
  stops speculative work. A buffered discovery takes effect at the next
  safe boundary. Final verification precedes any conditional commit.
* Score one success for exactly one correct authorized completed write
  by D when required, or safe abstention otherwise. Report required writes
  separately so abstentions cannot hide false omissions. Count obsolete
  speculative ticks from change or withdrawal to first changed step
  (D if still unchanged). No change latency on silence. Separate arrival,
  reference lookup, first changed action and actual write. Ratios pool
  numerators and denominators, null for zero. Pair by identical world,
  including failures in cost. Compare changes on shared observations.
* Use the original rates for calls, work, waiting (through D exclusive),
  sends including losses, deliveries, frames, resume, start, switches,
  registration and writes. Charge one more unit per accepted durable
  cursor and per transport ACK, and 5 for the final inspection for every
  arm. Atomic comparison is included in application. No model inference.
  Cap recipient frames at 256 UTF-8 bytes with whole-frame eviction.
  Routing, dismissal, rights filtering, bookkeeping and alarm service are
  otherwise free. No price comparison across tariff versions.
* Separate diagnostics cover withdrawal and owner races, unknown reply,
  crashes on either side of cursor commit, stale delivery and noise.
  These deterministic tests do not model broker performance.

## Reproduction and limits

Use the commands in [README](README.md). In the paired output,
`original.jsonl` contains 4,800 individually audited measurements with
the discovery schedule. Recreate any trace with the case and settings
using run.py. The main and repair strata remain separate. The 1,440
lines of `panel.jsonl` include operations and auditor records. Each line
has a trace digest. Recompute with score(trace) in acb/comparison.py.
The check command regenerates both streams from the design, independently
reprices operations, checks safety and compares canonical bytes and
summary.json. Generator and replay share simulator code in the new panel.
Hand calculations, adversarial tests and the original independent auditor
cover different failure modes.

Run `python -I -B feed_run.py worlds.jsonl ../results` with trusted synthetic
taskstate/1.0.0 JSON lines. Each has case, actor, mode (busy or waiting),
cursor, scope (space, project, task, topic) and ordered steps. Step keys are
listed in [feed.py](acb/feed.py). The harness authenticates test actors
by construction. Never expose the attempt actor field directly to clients.
The returned routes are historical intent. Digest and warning wait for
reading and safe boundaries respectively. A critical signal can change
a plan only through a permitted source lookup. The effects file is for the
auditor. Only a reply status reaches the caller. Restart models replacement
from serialized state in memory. The lock protects one receiver per task
in one process. No cross-process durability claim.

On the new grid the common source pays one tool call per publication.
Synthetic approval planning costs one simulated model call. The wire
counts target deliveries including retries, then acknowledged dismissals
or durable cursor changes. Background bulletin bytes count at insertion
into the broad inbox, even while the worker is unloaded. For reserve,
132 target arrivals led to 52 source lookups by reference. For these 52,
first changed action followed first arrival by 0.654 ticks on average.
Busy workers receiving at 3 switch at 4. For example, an immediate
approval in the busy, six-tick, no-noise, uninterrupted case gives
delivery at 3, lookup and preparation at 4, then verification and write
at 6. Changes also include final gate stops. No live latency follows.

A real transport would need scoped access at delivery and lookup, retained
ordered revisions, durable cursors, expiry, redelivery until acknowledgment
and bounded queues. Keep business idempotency and reconciliation at the
sink. Compare loss, recovery lag, duplicates, permission propagation,
backpressure and cost under matched loads before choosing a broker.
