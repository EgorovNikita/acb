# Agent Communication Benchmark

**When should an agent interrupt a colleague?**

A consumer needs a revised interface by tick 11. If a repair takes four ticks
and the producer already knows the new shape, asking during preparation can
save the deadline. If the producer has no information, the same exchange
adds work for both parties without changing the answer.

ACB lets you replay both cases. It compares polling, asking an active peer,
subscribing to one dependency and receiving an authorized broadcast. The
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

The full comparison uses 192 primary histories and 48 paired repair variants,
each under four modes, two periods and two window sizes, for 3,840 runs.
Open `report.md` in the output directory for the breakdown and `summary.json`
for paired differences, denominators and costs by participant. Some switches
are inert in some families. Overlap means a shared topic across tasks and
has no effect at zero background traffic. These repetitions control conditions and provide
no estimate of how often real teams encounter them. The simulator makes zero
real model calls. Logical ticks and units do not measure service latency or
money.

## Integrate or extend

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
