# Agent Communication Benchmark

**When does an AI agent need to interrupt another agent?**

ACB is a research project on coordination cost. Its first study will compare agents that read shared state, ask active peers, subscribe to relevant changes, or receive every event.

**Status · Study design.** This repository currently describes the proposed experiment. No benchmark scores or runnable implementation have been released.

[First experiment](#first-experiment) · [Measures](#what-to-measure) · [Related work in this project](#related-projects) · [Cite ACB](CITATION.cff)

## A case worth testing

A maintainer publishes a revised data format. A consumer has paused work until a compatible example is available. Another team is working on an unrelated component. The event is delivered twice.

A useful coordination system should let the consumer find the right artifact once, avoid waking the unrelated team, and ignore the duplicate. If a reader can already fetch the answer from a shared source, why spend a model call asking the maintainer to repeat it?

## First experiment

Give every strategy the same tasks, permissions, source revisions and clock. Change only how information reaches a participant.

1. **Read shared state.** An agent checks the authoritative source directly at predefined opportunities.
2. **Ask an active peer.** An agent can request information that is still being worked on.
3. **Subscribe to events.** A relevant change can resume an unfinished task. The recipient fetches the source at the referenced revision.
4. **Broadcast.** Deliver all permitted events as a comparison for noise and cost.

Start with a published fact, an incompatible change in progress, a paused dependency and a question that still needs a decision. Replay duplicates, stale versions, revoked access and events arriving after task closure. Include cases where doing nothing is the right outcome.

## What to measure

Score a correct, authorized outcome first. Record missed obligations and unwanted disclosures separately. For equivalent outcomes, compare time to resolution, context restored, messages, repeated reads, interruptions, model calls and total input across all participants.

A silent system can look inexpensive by missing work. A fast notification can look helpful by shifting effort to another agent. Count the whole task, including the sender and every recipient.

## For researchers and builders

The initial target is a deterministic offline simulation on synthetic data. A useful test case specifies who knows what, when a fact becomes available, who may see it, the deadline and the expected outcome. Keep delivery, context insertion and model invocation as separate events. Include a control where the subscriber should remain idle.

You can propose a synthetic scenario in [Issues](https://github.com/EgorovNikita/acb/issues). Please omit private conversations, credentials and production logs.

## Related projects

[Knowledge Transfer Benchmark](https://github.com/EgorovNikita/ktb) asks which answers and evidence survive a transfer. [Personal Intelligence Memory](https://github.com/EgorovNikita/pim) provides a local reader for time-dependent decisions. ACB asks when a participant needs to learn that something has changed.

## Author, citation and license

Created by [Nikita Egorov](https://github.com/EgorovNikita). If you use ACB in research, cite **Nikita Egorov, *Agent Communication Benchmark*** and include the commit you studied. The [citation file](CITATION.cff) provides machine-readable metadata.

Copyright 2026 Nikita Egorov. Original project materials are licensed under [Apache-2.0](LICENSE). Third-party materials and dependencies retain their respective licenses and notices.
