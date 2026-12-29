# Agent Communication Benchmark

**When should an agent interrupt a colleague?**

A consumer needs a revised interface by tick 11. If a repair takes four ticks
and the producer already knows the new shape, asking during preparation can
save the deadline. If the producer has no information, the same exchange
adds work for both parties without changing the answer.

ACB lets you replay both cases. It compares polling, asking an active peer,
subscribing to one dependency with or without a backup read, and receiving
an authorized broadcast. The
experiment is deterministic and offline. Every actor, source and model call
is simulated. There are no API keys, external services or package installs.

[Run it](#run-it) · [Results](#what-changed-the-choice) · [Frozen design](STUDY.md) · [Fields and integration](PROTOCOL.md) · [Citation](CITATION.cff)

## Run it

Use CPython 3.12 from a clean checkout. CI uses 3.12.6 and the standard
library. Give each output a new name outside the checkout.

```sh
python -I -B -m unittest discover -s tests -t . -v
python -I -B run.py case --family waiting --mode subscribe --fault after --output ../retry.json
python -I -B run.py check --family waiting --mode subscribe --fault after --input ../retry.json --explain
python -I -B run.py compare --output ../study
python -I -B run.py check-study --input ../study
```

Look for one `apply` at tick 3 in the example. The handler crashes between
the effect and its acknowledgement. At tick 4 the same event returns.
The durable record lets the handler acknowledge it without a second effect,
context restoration for the consumer or model call.

To reproduce **silence**, replace `--fault after` with `--variant` in both
single-case commands and use a new file. The matching notification and its
retries are lost. The checker accepts the trace and reports `success=0`.
A valid measurement can describe a failed policy.

## What happens if approval is withdrawn?

Run `python -I -B boundary_demo.py` to compare two curators who remember
the same approval. A cancellation at tick 4 misses the scheduled poll at 3.
The curator with a signal stops at 4, or at 5 if the signal is lost. Both
must read again at 6. A cancellation at 3 gives both the same decision time.
See [When does the proposal change?](BOUNDARIES.md) for the traces and
the separate check on the simulated Git branch.

Run `python -I -B taskflow_demo.py` to watch a designer prepare a print job
at tick 2 and stop at tick 4. The withdrawal arrives before approval and
takes effect after a restart. Follow both changes in the
[taskflow guide](TASKFLOW.md).

## Can one backup read cover a lost signal?

Try the same silent wait with one scheduled read. Look for an alarm at
intake, a single reserve inspection at tick 11, and one application.

```sh
python -I -B run.py case --family waiting --mode reserve --variant --output ../lost.json
python -I -B run.py check --family waiting --mode reserve --variant --input ../lost.json --explain
python -I -B compare_feed.py run ../paired
python -I -B compare_feed.py check ../paired
```

On the original main grid, one backup read recovered all 24 losses and
kept all 168 other successes. It cost **8,232 units**, saving 348 against
polling. Of 120 alarms, verified source reads cancelled 96. Each recovery
added four units net. In the short silent example the inspection costs 5,
restart and restoration 8, insertion and application 3. Earlier completion
saves 12 in waiting costs. An authorized source must be available at the
alarm. In the four-tick repair panel 24 alarms fired before publication.
They added 120 units without improving coverage.

The [separate feed experiment](FEED.md) requires a final inspection even
on silence. Of 288 worlds, 48 require a write and 240 require abstention.

| Method | Correct by deadline | Writes of 48 | Misses | Violations | Total | Per success | Obsolete ticks |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read | 280 | 40 | 8 | 0 | 14,968 | 53.46 | 80 |
| Ask | 280 | 40 | 8 | 0 | 16,312 | 58.26 | 80 |
| Subscribe | 266 | 26 | 22 | 0 | 14,296 | 53.74 | 324 |
| Broadcast | 266 | 26 | 22 | 0 | 17,968 | 67.55 | 324 |
| Reserve | 280 | 40 | 8 | 0 | 15,338 | 54.78 | 204 |

Reserve recovered 14 writes and saved 120 speculative ticks against
subscribe. Polling matched its coverage for 370 fewer units. At deadline
6 the recovering process returns at 5 with two ticks of work left. All
methods miss those eight required writes. The final gate prevents an
unsafe write even when the signal is lost. Broad routing inserted 91,368
irrelevant bytes out of 125,540. No method caused a false resumption.
These are constructed frequencies. A simulated boundary crossing gives
no evidence of live agent interruption, broker speed or API savings.

## What changed the choice

Seed 271828, polling period 2, windows of 4096 UTF-8 bytes. Each arm received
the same 192 assignments, equally distributed across four scenario families.
Units include failures, unfinished time, the sender and every recipient.
The rates are synthetic conventions fixed in [the plan](STUDY.md).

| Policy | On time | Access violations | Missing actions | Total units | Units per success |
|---|---:|---:|---:|---:|---:|
| Read | 192/192 | 0 | 0 | 8,580 | 44.69 |
| Ask | 192/192 | 0 | 0 | 8,964 | 46.69 |
| Subscribe | 168/192 | 0 | 24 | 8,136 | 48.43 |
| Broadcast | 168/192 | 0 | 24 | 67,632 | 402.57 |

* **Read a published answer.** All four policies read it at intake, including
  when a stale note was available. No intermediary had to wake up.
* **Ask when the draft could prevent expensive repair.** In a separate
  four-tick repair panel, asking an informed producer met 24 of 24 deadlines.
  Polling met 12. With an uninformed producer the question cost 14 extra
  units per case and saved no ticks.
* **Subscribe when waiting is long and delivery is reliable.** On the 24
  reliable waits, polling and subscribing both finished every task.
  Subscribing saved 4.5 units and half a tick on average. A short wait can
  reverse that result. At release tick 3 without an outage, polling cost
  44 units and subscribing 46. At release tick 9 the costs were 71 and 58.
* **Plan for loss.** All 24 missing actions came from losing every copy of a
  needed update without a polling fallback. On the 168 shared successes,
  subscriptions cost 6,768 units against 7,200 for reading. At polling
  period 4 the read arm fell to 132/192 on time. The event arms stayed at
  168/192.
* **Price the whole audience.** Broadcast matched narrow delivery on timely
  completions. Irrelevant messages accounted for 704,544 of 734,688 inserted
  bytes in the broadcast arm. Automatic filters kept model calls independent
  of notification volume.

The original four-arm comparison uses 192 primary histories and 48 paired repair variants,
each under four modes, two periods and two window sizes, for 3,840 runs.
Open `report.md` in the output directory for the breakdown and `summary.json`
for paired differences, denominators and costs by participant. Some switches
are inert in some families. Overlap means a shared topic across tasks and
has no effect at zero background traffic. These repetitions control conditions and provide
no estimate of how often real teams encounter them. The simulator makes zero
real model calls. Logical ticks and units do not measure service latency or
money.

## Integrate or extend

Run `python -I -B signal_demo.py` to compare a timely hint, a lost hint
and a stale decision. [Signals and decisions](SIGNALS.md) explains how
to replace the policy and verify a proposal before a simulated write.

Use [the trace and adapter guide](PROTOCOL.md) to inspect raw operations,
run a **depbridge/1.0.0** delivery stream or add a new scenario. Keep routing
and current permissions outside the artifact. Give policies only the current
observation. Give evaluators the assigned history and the full audit trail.

## Author, citation and license

Created by [Nikita Egorov](https://github.com/EgorovNikita). Cite
**Nikita Egorov, Agent Communication Benchmark** with the exact Git revision.
[CITATION.cff](CITATION.cff) contains the machine-readable citation.

Copyright 2026 Nikita Egorov. Original materials are licensed under
[Apache-2.0](LICENSE). Third-party materials retain their own licenses and notices.
