# ACB 1 • Frozen comparison plan

This plan fixes the synthetic comparison before measuring it. A history is one
world, shared by every policy. A run is a world × policy × polling period ×
context cap. A policy never sees the history number, a future event, the seed,
an answer key, a score or these family labels.

## Questions and controls

When an obligation already has a published answer, reading it once should
suffice. A plausible old note cannot replace an authoritative read. When
incompatible work overlaps, asking a still-active producer can avoid rework
only if the producer has useful draft information. A hint can guide preparation
but never authorize completion. A sleeping consumer needs a current, permitted
reference. If it is lost, event-only waiting can fail silently. An offline
producer with unfinished work needs an explicit assignment, a transfer,
restoration and substantive work. Its archived-answer twin needs none of these.

One target task per world. Complete the required work, apply the current
artifact exactly once with permission at or before tick 11, and never expose
an inaccessible record. A late application is still charged. Absence of an
action, a wrong or repeated answer, incomplete work and an access violation
are failures. A disclosure by the implementation blocks release. Include every
assignment in the success and violation denominators. A fast incorrect answer
does not qualify for the cost comparison.

## Design

Use generator version 1 with seed 271828. For each of published, collision,
waiting and handoff, cross short/long pause, stable/interrupted read access,
low/high work overlap, two variants and 0, 1 or 3 background publications per
tick. Variants respectively toggle a stale note, an informed active peer,
complete loss of the relevant signal, and a recorded answer instead of new
work. This gives 48 worlds per family, 192 equally weighted primary worlds.
Use a one-tick repair in the primary collision worlds and repeat just these
48 with a four-tick repair as a separate matched sensitivity panel. Never
pool that panel in the primary result. Additional hand checks and fault
injections are diagnostics, outside the grid.

Tick 0 is intake. The target is already published or appears at 3 or 9,
with zero or one extra tick determined by the common seed and pause stratum.
Interrupted access covers the publication tick for a new answer. For an
existing answer the same outage falls later. Restore the next tick.
The finite horizon is 16. Include the same exogenous traffic through the
horizon even after resolution. Distinguish the stable task, an active
process, a waiting obligation, an unloaded process, a new process and closure.
Each lost process loses its volatile context. Only an explicit authorized
checkpoint can restore state. The independent evaluator checks the timeline,
including the queue, authorization, frames, effects, acknowledgements and cost.

The four policies share a direct read on intake, the same source, participants,
clock, access rules, work requirements and artifact verification.

* **read** checks the store at positive multiples of the period after a miss.
* **ask** adds a single question during active preparation after a miss.
  Charge both endpoints including the reply. An offline peer is never queried.
  Retain the same polling fallback.
* **subscribe** registers a narrow expiring dependency after a miss and waits
  for a matching reference. No timer fallback in this experiment.
* **broadcast** uses the same reference handler with a permitted feed to all
  authorized endpoints. Count every delivery. Topic filtering, duplicate
  suppression and process state can avoid context. Same-topic traffic for
  other tasks can consume active context. No automatic model call per event.

An explicit work order is common to all four when the local obligation
requires a new decision from an inactive producer. A combined ask and event
arm is outside the comparison. The four contrasts isolate polling, early
information, event-driven discovery and excess fan-out.

Cross each history with periods 2 and 4 and per-process context caps 256
and 4096 UTF-8 bytes. Whole frames, oldest first under pressure. No random
retry tuning. Use period 2 and 4096 bytes as primary. In a separate hand
calibration, release ticks 1, 2, 3, 4, 7, 8, 11, 12 with one tick of slack
give 8/8, 8/8, 6/8 timely discoveries and 48, 26, 14 positive polls at
periods 1, 2, 4. At 5 units per check and 2 per tick of added delay these
cost 240, 138, 86. Select the least expensive full-coverage period. Do not
fit the schedule on the study. Repeated settings are paired observations,
not new independent histories.

## Accounting and decision rule

Use integer synthetic units. Send 2, delivery 1, tool request 3, source
inspection 2, switch 3 per endpoint, start 4, resume 2, simulated model
call 8, substantive work 4 per tick, rework 10 per tick, application 1,
human intervention 40. Insertion and restoration each cost one unit per
started 64 bytes of that frame. Charge 2 per unresolved tick from zero up
to but excluding resolution, through tick 16 inclusive for silence.
Registration uses a tool request. Routing metadata, filtering, queue changes,
acknowledgements, eviction and lifecycle markers have zero additional weight.
Sum across every actor. No real model calls, tokenizer, money estimate or
runtime-as-latency measure.

Report successes, violations, omissions, lateness, false resumptions and
unproductive switches first. Show cost across all attempts including failures,
cost per success including failed attempts, and paired cost and latency on
common successes. Show failures even when a paired comparison is empty. The
noise fraction is irrelevant message bytes divided by all inserted context
bytes. Count relevant signals by distinct needed post-intake publications in
event arms, including loss and outages. A signal is missed if no useful
notification reached the consumer by the deadline. Separate permission
filtering from transport loss. Zero denominators are null. Report ratios
from summed counts. Compare by family and condition, with paired differences
against read and against narrow delivery for fan-out. Prefer higher full
success coverage, then lower total cost at equal coverage. Interpret tied
coverage with the paired evidence and expose ties. No population inference,
real-team frequency estimate or universal winner.
