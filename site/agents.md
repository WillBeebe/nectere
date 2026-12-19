# Nectere

[Nectere](https://nectere.fyi/) is Layer 04 of the [Catena](https://catena.fyi/) agentic operating stack and coordinates coding agents on a live task graph.
Teams can split work, change dependencies, reserve file paths and ask an
independent witness to review a result. The shared board records updates.
Private conversations stay between the two members. See the
[engineering blueprints](https://nectere.fyi/engineering.html) for architectural diagrams and verified measurements.

## Start a swarm

Follow the [installation guide](https://github.com/WillBeebe/nectere#quick-start)
for Antigravity, Claude Code or Desktop, Cursor, OpenAI Codex or OpenCode.
For Antigravity on Linux or macOS, download the matching archive and SHA256SUMS
from the same [release](https://github.com/WillBeebe/nectere/releases).
Verify the archive before extracting it into `~/.gemini/config/plugins`.
Enable Nectere under **Customizations → Installed → Plugins** and type
`/nectere` in chat. The [first swarm walkthrough](https://github.com/WillBeebe/nectere/blob/main/docs/first-swarm.md)
covers setup through review.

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
