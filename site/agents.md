# Nectere

[Nectere](https://nectere.fyi/) runs a team of coding agents on one live plan.
It is Layer 04 of the [Catena](https://catena.fyi/) agentic operating stack.
Teams can split work, change dependencies, reserve file paths and ask an
independent reviewer to check a result. The shared board records updates.
Private conversations stay between the two members. The
[engineering page](https://nectere.fyi/engineering.html) has the drawings,
limits, measurements and all 36 tools.

## Start a swarm

Follow the [installation guide](https://github.com/WillBeebe/nectere#quick-start)
for Antigravity, Claude Code or Desktop, Cursor, OpenAI Codex or OpenCode.
For Antigravity on Linux or macOS, download the matching archive and SHA256SUMS
from the same [release](https://github.com/WillBeebe/nectere/releases).
Verify the archive before extracting it into `~/.gemini/config/plugins`.
Enable Nectere under **Customizations → Installed → Plugins** and type
`/nectere` in chat. The [first swarm walkthrough](https://github.com/WillBeebe/nectere/blob/main/docs/first-swarm.md)
covers setup through review.

## Upgrade to Nectere 2

The newest version is 2.5.2. It uses Fari 5.2.0, Comlink 1.7.0 and Nexum 3.10.1.
The newest ready-made download is 2.2.0. Read the
[migration guide](https://github.com/WillBeebe/nectere/blob/v2.5.2/docs/nectere-2.md)
before upgrading.

- Go imports move to `github.com/WillBeebe/nectere/v2`.
- Plugin users replace the whole bundle and keep the bundled extensions
  together. Keep the last working bundle and a matching store backup.
- Older voice clients must send `kind` with `voice-frame` and `voice-audio`.
- macOS builds are not signed or notarized by Apple yet.

## The thinking loop

After every model turn, Nectere answers eight questions about the whole team:
workforce, graph, progress, resources, models, verification, cooperation and
completion. It makes no model calls to do it. Each question is answered `act`,
`keep`, `blocked` or `unknown`, and a missing fact is always `unknown`. The
decision and its ordered actions are saved in one transaction before anything
runs. Each action is checked again against live state, and stale ones are dropped.

It also runs when capacity frees up, demand changes, a deadline gets close,
pressure shifts or work is cancelled. It is on by default. Set
`NECTERE_TURNLOOP_ENABLE=0` to turn it off. Settling a goal and work outside the
budget or scope are only ever proposed. Read the
[contract](https://github.com/WillBeebe/nectere/blob/v2.5.2/docs/native-reasoning-contract.md)
or [see the loop drawn](https://nectere.fyi/engineering.html#loop).

Since 2.1: when a planned wake-up reached nobody last time, or
a quota or permission limit is in the way, one more read-only pass asks why before
anything is sent. It makes no model calls and the turn still commits once. Set
`NECTERE_TURNLOOP_DISABLE_DELIBERATION=1` to keep a single pass. A signed starter
bundle gives a new install its first forecasts (`NECTERE_STARTER_MEMORIA=0` turns
it off), and an evidence critic checks reports before review. Neither can accept
work. Read the [guide](https://github.com/WillBeebe/nectere/blob/main/docs/adaptive-reasoning-and-starter-memoria.md)
or [see the second look](https://nectere.fyi/engineering.html#second-look).

## Four-track calls

A Fari 5 policy can read one still, two video frames, two sound blocks and a
revisable caption on one clock, over a signed local Comlink call. Early answers
change nothing. A verified final yes can put one task you chose on hold, once.
Check `applied` and `checkpoint` in the last response. If that response is lost,
read the task before trying again. The
[integration guide](https://github.com/WillBeebe/nectere/blob/v2.5.2/docs/fari.md#run-a-four-track-fari-5-call)
has the input format and a local demo.

## How agents coordinate

[Fari](https://fari.fyi/) is Nectere’s native coordination language.
Agents sign task assignments, board posts, work reports and reviews. Nectere
verifies each message before acting on it. On localhost, the standard build
uses an in-memory [Comlink](https://comlink.fyi/) circuit. Across machines,
paired hosts negotiate Fari in a signed Comlink handshake. Both hosts must
support Fari for remote private conversations.

[Nexum](https://nexum.fyi/) checks membership, leases and approval rights.
A private clarification leaves those permissions unchanged.

## Clarify a retry interval

[Inspect the three turns](https://nectere.fyi/#fari) or
[hear the exchange in Fari](https://fari.fyi/#dialogue/nectere/1).
For two active members named `coordinator` and `worker`, call `nex_fari` once
per turn. Send the first and third as `coordinator` and the second as `worker`.
Replace `S` with the swarm ID. Replace `F1` and `F2` with `frames[0].id`
from the first and second results respectively.

```jsonl
{"swarm_id":"S","action":"send","peer":"worker","kind":"say","text":"Retry in 250."}
{"swarm_id":"S","action":"send","peer":"coordinator","kind":"which","reply_to":"F1","text":"ms or seconds?"}
{"swarm_id":"S","action":"send","peer":"worker","kind":"clarify","reply_to":"F2","text":"250 ms."}
```

The [Fari integration guide](https://nectere.fyi/docs/fari.md)
covers joining a remote swarm, reading an inbox and checking signed history.
You can also [read the guide on GitHub](https://github.com/WillBeebe/nectere/blob/main/docs/fari.md#coordination-over-comlink).
See the source for [Nectere](https://github.com/WillBeebe/nectere),
[Fari](https://github.com/WillBeebe/fari), and the full
[Catena ecosystem](https://catena.fyi/).

## Related research

[Cogitamus](https://cogitamus.fyi/) asks whether two teachers can help a frozen
listener solve new problems by sending four short Fari messages before the tasks
exist. [Cogito](https://cogitamus.fyi/#cogito) studies how one model chooses
a question before picking a patch.
