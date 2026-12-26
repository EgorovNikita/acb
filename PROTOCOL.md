# Reproducing and inspecting ACB

## Boundaries

The scheduler has the synthetic world. A policy gets its mode and timer,
the local job (preparing work, peer availability and whether an order is
needed), and present observations. An informed peer has its own draft at
intake. A draft can change preparation but cannot authorize an effect.
The clock, durable subscription and timer can outlive the process.
Neither a strategy nor a recipient receives the trace, a future event,
a seed, a scenario label or the evaluator.

A trace is a **trusted research record**. It contains hidden synthetic facts
and filter reasons. Do not copy it into a participant's context. A denied
route produces no delivery to that actor. A direct request made during an
outage receives only a permission denial, independent of record existence.
Recipients are scoped by owner and project. A matching topic in another
owner or project grants nothing.

## Assignment and timing

Use the same flags for `case` and `check`, changing only the output path to
the input path. The checker rebuilds the assignment from the flags, including
the default seed. The internal hash cannot authorize a different assignment.

| Family | Hidden difference under `--variant` | Required work |
|---|---|---|
| `published` | Stale account present | Inspect the actual source and apply its answer once |
| `collision` | Producer has a useful draft | Prepare locally, check publication, repair any mismatch, apply |
| `waiting` | All copies of the signal lost | Resume from paid memory, resolve a current artifact, apply once |
| `handoff` | Answer already archived | On a miss, issue an order, start the producer, restore, decide and publish before use |

The stable task is `layout`. Its initial client process is 0. A timer can
inspect metadata for an unloaded process. A successful discovery starts
process 1, restores the paid checkpoint and resumes the task. Unloading
clears the entire volatile window. The order and checkpoint contain the
obligation and cursor, without an answer. The producer's new decision costs
one simulated model call plus a work unit per active preparation tick.
The archived-answer twin takes the ordinary direct path.

Use `--long-pause`, `--outage`, `--overlap`, `--noise 0|1|3`,
`--period 2|4`, `--capacity 256|4096`, `--repair 1|4` (collision only)
and `--seed` (unsigned 32-bit integer). Modes are `read`, `ask`,
`subscribe` and `broadcast`. The outage blocks the client for one tick.
High overlap means sibling tasks share the target topic. Low overlap
uses a different topic. This factor measures topic overlap between tasks.
It has no effect at zero background traffic and does not measure how long
two people work simultaneously. A separate fixture in each world includes both
a second owner at the same project name and an unrelated project.

Intake is at 0. At each subsequent integer tick the producer progresses
and publishes any due work. Control changes and finished repairs precede
the tick's message batch. Inspect publications in generator order, then
recipients in client, producer, observer, neighbor order. Enqueue all
permitted sends before consuming the batch FIFO. A transport loss drains
an item without delivering it. The event handler checks current access
again on lookup. Scheduled polls follow the batch. Charge repair work
and unresolved time at the end of the tick. A repair of length k after
discovery at t applies at t + k. Tick 11 counts as on time. A silent task
pays 17 ticks through the end of tick 16.

The narrow gate checks owner, project, task, topic, version cursor, expiry,
obligation status and permission. It retains an uncommitted reservation
until application. Committing the effect and advancing the durable cursor
precede acknowledgement. The broad feed delivers to every permitted
endpoint, including the producer. Inactive endpoints and unrelated topics
can discard traffic without context. Active endpoints accept fresh
same-topic bulletins into their windows. The same target handler performs
the useful work. No policy asks an unloaded peer a question. Explicit
orders remain available under every mode.

Probe a reliable `waiting` case with `--fault before` (crash before effect),
`after` (after effect, before acknowledgement), `between` (access changes
before fetch), `revoke`, `expire` or `changed-id` (invalid transport).
Use one fault per case without `--variant` or `--outage`. The first two
recover from a paid routing journal. An invalid transport must exit nonzero.

## Files and fields

| File or field | Meaning |
|---|---|
| Single trace | UTF-8 JSON with sorted keys, compact separators and one final LF. SHA-256 covers the canonical line of its `trace` member |
| `profile`, `case`, `settings` | Trace version, scenario switches and run configuration |
| `history` | Versioned world with source, release, rights, actors and ordered occurrences. Repeated IDs may differ only in time |
| `operations` | Ordered records with integer `tick`, `actor`, `op`, synthetic `cost` and operation-specific data |
| `send`, `deliver`, `loss` | `to`, `ref` and FIFO `depth` after the transition. An event reference indexes the ordered history from 0 |
| `filter`, `route` | Trusted explanations for suppressed routes, ambient context, reservation or duplicate handling |
| `insert`, `restore`, `evict` | Label and byte length. Insert and restore include exact UTF-8 text with its LF. Capacity is per process. Evict whole oldest frames |
| `inspect`, `bind`, `apply`, `ack` | Separate observation, checked source, useful effect and transport receipt. An evicted source must be read again before application |
| `claims` | Writer totals checked against the independently reconstructed stream |
| `traces.jsonl.gz` | Complete ordered trace stream. Gzip header has a fixed timestamp |
| `runs.jsonl` | History and trace digests with audited per-run counts, cost by actor, discovery delay and completion |
| `summary.json` | Cohorts, paired common successes, sensitivity cells, denominators and decision rule |
| `report.md` | Tables generated from the same aggregates |

The [frozen tariff](STUDY.md) counts a poll as a tool request and source
inspection. `poll_cost` excludes context and recovery, which are counted
separately. A false resumption lacks a useful same-tick binding. Both
switches in an exchange are unproductive if it avoids no repair.
`noise_share` includes the old note and unrelated messages in inserted
bytes. Restorations have their own denominator-free byte total.
`missed_share` uses needed post-intake publications in event arms. Retries
do not expand that denominator. `omitted` means no action by the horizon.
`late` means completion after the deadline. Ratios use pooled counts and
are null for empty denominators. Access or transition violations invalidate
a run and stop the study. A legitimate loss or late completion stays in it.

The independent checker derives earliest permitted discovery and expected
completion from the assigned input. It consumes every operation, verifies
placement, recipients, bytes, costs, queue depth, rights and effects, then
rebuilds the reports. It shares the public history generator and wire types,
so tests also use hand calculations, changed futures and corruptions with
fresh hashes. Run `check-study` with the original seed in a separate process.

## Portable subscription

Run `python -I -B bridge_run.py --input INPUT --output OUT --config CONFIG`.
Use a trusted absolute input directory with only `events.json`, `facts.json`
and `queries.json`. Use a new external directory for OUT and a local config
file containing `{"protocol":"depbridge/1.0.0"}`. The adapter works offline
with the single-path, single-artifact profile. It emits only `events.jsonl`
in OUT and prints a separate JSON audit to stdout.

The trusted reader opens the fact and query files once on an authorized
reservation. It verifies SHA-256 over a canonical line containing the
`facts` and `queries` hex digests of the exact source bytes. It resolves
the requested ID and returns only that request. It makes no compatibility
decision. The pointer grants no access. If no delivery qualifies, the
trusted input validator opens the files after routing to reject malformed
data or unbound references. It returns nothing to the recipient. The audit
distinguishes this check from a task fetch. Permission is constant here.
Use the simulation controls to test permission changes.

For a self-contained synthetic example, inspect `example()` and the
external-process tests in [test_bridge.py](tests/test_bridge.py). They
generate all three inputs, compute the pointer independently and exercise
changed bytes, invalid identities, sparse ticks and repeated delivery.

## Adding a scenario

1. Define a new version or extend `Case` and `generate` in
   [scenarios.py](acb/scenarios.py). Specify hidden facts, allowed
   observations, required work, deadline and forbidden effects before running.
2. Expose only current observations in [policy.py](acb/policy.py). Keep
   transport, lifecycle and charges in the engine and ledger. Do not make
   the policy select behavior by family or by hidden outcome.
3. Derive a separate schedule in [oracle.py](acb/oracle.py) and check the new
   transitions in [audit.py](acb/audit.py). Add a hand-priced example,
   a shared-prefix pair, an access control and a resealed mutation.
4. Version the design and cohort definitions for a changed study. Run the
   tests, compare all arms on identical histories and recheck the full
   output in a fresh process. Preserve the old design for comparison.
