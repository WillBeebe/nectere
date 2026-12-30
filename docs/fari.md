# Fari

Nectere uses Fari to coordinate work over Comlink on one machine and across hosts. Use `nex_fari` for a signed conversation between two active members of the same swarm (see [fari.fyi](https://fari.fyi) for the protocol overview). A worker can ask exactly which proposal another worker meant, get a clarification, and cite the answer in a [Scriptum](scriptum.md) edit. Fari works in ordinary swarms too. It needs no language model, training set, external service or separate installation.

For Go callers, the [public Fari package](../fari/README.md) implements the Fari v0 (`fari/stream/v0`) and v1 (`fari/stream/v1`) frame grammar, decision verification and a binding for accepted Comlink handset calls. `nex_fari` uses `fari/stream/v1` by default. `fari/stream/v0` remains supported for Go callers (`fari.New`) and legacy citations.

The browser dashboard uses [five Fari 4 surfaces](#render-task-progress-with-fari-4) for task selection, member filtering, progress style, theme selection and dependency navigation. Fari also compiles [Aurora's styles](../internal/server/themes) to CSS and drives the [animated graph backdrop](#animate-the-graph-backdrop).

## Send media observations

Go applications can use the [signed media routes](../fari/README.md#send-signed-audio-and-video-observations) on an answered Comlink binary v2 call. Both routes use eight glyphs per word, each with one million possible IDs. The audio route carries 24 spectral levels per hop. The video route verifies all 144 tile descriptions before delivering a frame. These routes run separately from `nex_fari` and the timing policy below.

## Run a four-track Fari 5 call

Nectere 2.9.0 uses the [Fari 5](https://github.com/WillBeebe/fari/releases/tag/v5.5.0) timing policy in `dag-runner` with [Comlink 1.9.0](https://github.com/WillBeebe/comlink/releases/tag/v1.9.0). The server accepts four tracks for one two-second window on a local, answered call. The CLI needs a swarm ID, an operator token in `NECTERE_TOKEN` and an explicit target task. Choose an unclaimed or waiting task in a local swarm with TurnLoop enabled.

```sh
bin/nectere-voice -nectere "$NECTERE_URL" -swarm "$SWARM_ID" \
  -timing observations.ndjson -hold-if-yes "$TASK"
```

Supply one JSON object per line. Use `-` in place of the file for standard input. The still and video frames are 64 × 36 grayscale bytes. Each audio block is 320 mono signed 16-bit little-endian samples at 16 kHz. Encode media bytes as base64 in `data`. Supply one `still`, two `video` and two `audio` observations using slots 0 and 1 for video and audio. Send `caption` with `text` set to `together` or `apart` and a positive `revision`. A draft uses `partial: true`. End with `{"kind":"finish"}` or `{"kind":"cancel"}`. The [packaged test](../internal/mcp/packaged_conversation_test.go) shows a full input sequence.

Only a verified final yes can hold the selected task. Check `applied` and `checkpoint` in the last response. If delivery of that response fails, read back the task before making another attempt. The ordinary voice and transcript commands keep their existing behavior, and both stock and enhanced `nectere-voice` builds share this invocation (see [Voice Distributions](voice-distributions.md)).

### Run the local example

Run these commands from the Nectere checkout. The demo creates two local endpoints, a temporary SQLite swarm and a single test task. Running it authorizes one hold on that task. It has no option to select an existing swarm or an external number.

```sh
make demo-fari5
make check-fari5
```

The [call adapter](../internal/conversation/timing/pair.go) uses a signed dial and answer. It sends two PCM blocks, a reference still, two video frames and a revisable caption over the same encrypted circuit. These deterministic inputs exercise real delivery without a microphone, camera or paid provider. All sources deny recording.

| Output | Receipt | Revision | Graph effect |
| --- | ---: | ---: | --- |
| Preview no | 6 | 6 | None |
| Corrected preview yes | 7 | 7 | None |
| Final yes after all four watermarks | 11 | 8 | One hold on `timing_check` |

The [manager grant](../internal/swarm/hold_grant.go) binds the operator and task version before media arrives. The [host](../internal/conversation/timing/hold.go) checks the answer channel, producer, epoch, policy and grant before `VoiceSession.Deliver` signs the edit. The manager rechecks under the task lock. A successful hold generates one opaque TurnLoop evidence reference and one verified checkpoint. The report reads back the board entry, task status and committed observation. A failed checkpoint after a committed edit is reported separately. The host never retries the command to recover a missing observation.

`make check-fari` includes both answered-call tests. The [integration checks](../internal/conversation/timing/hold_test.go) exercise stale grants, cancellation, changed streams, concurrent final delivery, manager restart and observation replay. They require Go race support and cached dependencies. Ordinary builds use the generated Go policies and the public `github.com/WillBeebe/fari/wire` module (`v0.5.0`) pinned in [go.mod](../go.mod).

The [build driver](../internal/faribuild/conversation.go) runs the compiler from a trusted sibling `../fari/wire` checkout. Set `FARI_WIRE` to select another checkout. The driver compares runtime sources and generated code with the reviewed [caption](../internal/conversation/caption/pins.sha256) and [timing](../internal/conversation/timing/pins.sha256) manifests. The source parity check runs under `make check-fari5-source`. To build the standalone demo from the production packages, run `go build -o /tmp/faritiming ./internal/conversation/timing/cmd/demo`.

### Qualify the Fari 5 release

For the pinned release (`v5.5.0`, `wire/v0.4.0`), use a clean Git checkout at the [reviewed Fari commit](../internal/faribuild/testdata/fari5.commit). From Nectere, point `FARI_WIRE` at the checkout’s `wire` directory.

```sh
make qualify-fari5 FARI_WIRE=/path/to/clean/fari/wire
```

The target checks the revision and working tree before and after the run, including untracked and ignored files. Keep caches and build outputs outside the checkout. With module downloads and workspace overrides disabled, it builds the compiler from that checkout, runs `make check-fari` and the four-track demo, then compares the regenerated [aggregate fixture](SPECULUM_REPRODUCTION.md) byte for byte and tests its readers. Nectere keeps its published Comlink dependency for this check.

## Aurora and Classic

Standalone dashboards start in Aurora. Hosted sidecars start in Classic so their palette can follow the host. Choose **More swarm actions (…) → Theme** to change either one. The [theme picker](../internal/server/surfaces/themepicker/theme_picker.fari) updates the current page immediately. The host saves the choice under `nectere.dashboard.theme` in local storage for this browser origin. When storage is unavailable the choice lasts for the page session.

Aurora keeps the interactive graph background. [Fari tokens](../internal/server/themes/backdrop.fari) set the six element palettes. The grid renderer reads them when resolving a palette and runs the existing canvas animation. Graph texture, brightness, reduced motion and Off still work. The [inspector](../internal/server/surfaces/tasklinks/task_links.fari) shows upstream and downstream tasks on both themes. Follow **Depends on** or **Unlocks** to move the graph, progress strip and inspector to that task.

### Edit a stylesheet

Run `faric css internal/server/themes/aurora.fari` to preview one file or `faric explain -json internal/server/themes/aurora.fari` to inspect its size and digest. A declaration like `token stripe_active = "#ab98ff"` emits the CSS custom property `--stripe-active`. A declaration like `background_color = "var(--stripe-active)"` reads that property.

Use `make generate-fari-ui` after changes. The [build tool](../internal/faribuild/cmd/faricss) compiles [base styles](../internal/server/styles) into [styles.css](../internal/server/assets/styles.css), [plan styles](../internal/server/styles/plan) into [plan.css](../internal/server/assets/plan.css), and the [theme modules](../internal/server/themes) into [aurora.css](../internal/server/assets/aurora.css) in filename order, writing each asset atomically. It also compiles the MCP card styles from [internal/mcp/styles](../internal/mcp/styles) (with `-minify` to stay within the inline bundle limit), the public site styles ([site/style.fari](../site/style.fari), [site/fides/style.fari](../site/fides/style.fari), and [site/player/player.fari](../site/player/player.fari)), and the Cogito experiment styles ([live](../experiments/latent-coordination/cogito/live/style.fari) and [preview](../experiments/latent-coordination/cogito/preview/style.fari)). Zero hand-written CSS files remain in the repository. Commit the generated assets alongside the sources. Both live and embedded dashboards load `/aurora.css` after `/styles.css`. Ordinary builds use the checked-in files. `make check-fari-ui` verifies all generated CSS and the surface packages without changing them.

## Animate the graph backdrop

The [motion programs](../internal/server/motion) run for both Aurora and Classic. Each file exports one function with the same name as the file. Use `faric animation internal/server/motion/mercury.fari` to inspect a frame update, or `faric canvas internal/server/motion/field.fari` to inspect the drawing loop.

- `activity`, `pointer`, `impulse` and `pulse` translate graph activity and interactions into numeric state. `mercury` advances the spring, fluid drift, pulse, wind, brightness and color interpolation on a shared frame object.
- `cadence` sets the frame interval, clamps elapsed time and decides when to settle. `governor` reduces the backing resolution or pauses animation after expensive frames.
- `tiles` computes the WebGL grid. The GPU runs the [original field shader](../internal/server/motion/flow.glsl) at cell resolution when two passes are available. The Canvas2D fallback runs `field` with a limit of 4096 cells per draw.

The [browser adapter](../internal/server/assets/js/04_graph_backdrop.js) owns visibility, reduced motion, scheduling, sensor permissions, WebGL resources and context recovery. The [atlas](../internal/server/assets/js/04_graph_atlas.js) batches lines and stamps. The application ships compiled JavaScript and GLSL in the lazy backdrop bundle. It never parses Fari in the browser.

Run `make generate-fari-ui` to compile changes through [farimotion](../internal/faribuild/cmd/farimotion). Commit the [generated asset](../internal/server/assets/js/04_graph_motion_gen.js) with its inputs. Run `make check-fari-ui` and `go test ./internal/server -run Backdrop` to check generation, classic frame geometry, interaction and lifecycle behavior.

## Render task progress with Fari 4

Open a swarm with tasks in a rebuilt Nectere daemon. Click a segment to select and focus its task. Select another to switch tasks. Click the current task again or dismiss the inspector with Escape to clear selection. The default mode is `steps` for all six styles.

### What runs where

- Each [surface package](../internal/server/surfaces) includes its Fari source, manifest, generated Go and tests. The Fari `decision` defines the state transition. The view chooses labels, classes, pressed states and typed intents. The progress strip calls `use segment(s)` inside its keyed loop. The compiler checks and expands the component before emitting the plan.
- The [control adapter](../internal/server/assets/js/05_fari_controls.js) reads the existing store so a change made elsewhere appears in the controls. It translates domain values into plan fields and commits transitions to the shared store. The [application runtime](../internal/server/assets/js/03_fari_application.js) validates effect names against the machine's intent type. A style selection takes effect locally before its preference save. While a save runs, only the most recent pending save is kept. Scope changes and teardown invalidate queued work.
- The [renderer](../internal/server/assets/js/03_fari_surface.js) validates inputs, coalesces frames, skips unchanged models and reuses keyed rows whose inputs are unchanged. CSS supplies the visual styles. The shared store, API calls, graph, navigation, other panels and browser runtime still use JavaScript.

The three controls load as part of `/app-fari.js` at dashboard startup. Their generated plans are linked into both live and embedded bundles. Use `window.__nectere.fariControls.status()` to see mounted controls. Set `NECTERE_FARI_UI=off` to restore the previous progress strip. The three controls remain active in every mode.

### How selection works

The [Fari source](../internal/server/surfaces/tasksteps/task_steps.fari) defines both the selection rule and the view. The clause `using update from Empty` connects them.

```fari
decision update(state: Selection, event: Intent) -> Selection ! {}
    return match state | event
        _             | ClearSelection    -> Empty
        Empty         | ToggleTask(id, _) -> Selected(id)
        Selected(old) | ToggleTask(id, _) -> if old == id then Empty else Selected(id)
    end
end
```

The compiler produces [a Go package](../internal/server/surfaces/tasksteps/task_steps_gen.go) with typed `InitialState` and `Update` functions alongside `Render`, `Present` and `PlanJSON`. The same decision becomes a table indexed by state and event tags in the `fari.html/2` plan. Task IDs travel as payloads, so adding tasks never enlarges the table. View-only plans still use `fari.html/1`.

1. The dashboard uses the SHA-256 value from health to verify `/assets/fari/task-steps.v2.json`. The plan contains no private task data.
2. The [adapter](../internal/server/assets/js/05_task_steps.js) maps at most 64 segments to local handles. It verifies swarm identity, binding key and task generation before delivering a click. Summary segments have no actions.
3. The [browser runtime](../internal/server/assets/js/03_fari_surface.js) evaluates `machine.update(previous, event)` locally. The adapter reads the current selection from the shared store at event time, so a graph selection or a remount cannot leave a second copy out of sync.
4. The dashboard applies the result to the inspector and graph. The Fari view updates the pressed state and classes on keyed buttons. Rendering produces no events.

Use `NECTERE_FARI_UI=compare` to check statuses, bindings and hypothetical transitions while the original renderer owns the strip. Inspect `window.__nectere._swarmInternals.fariSteps?.status()` for applied transitions, comparisons, mismatches, mount and fallback state. Plan verification requires Web Crypto. A missing, incompatible or invalid plan leaves the original strip usable.

See the [browser benchmark](../benchmarks/ui-memory/fari-steps.md) for memory, DOM reuse and timing measurements.

### Change the decision or view

The generated Go package is sufficient for ordinary builds. Regeneration uses the Fari checkout at `../fari/wire`, configurable with `FARI_WIRE`, or an explicit `FARIC` executable with canvas, animation, CSS, component and state machine support. The manifest pins the expected ABI. From the Nectere root run these targets after editing the surface.

```sh
make generate-fari-ui
make check-fari-ui
go test ./internal/faribuild/... ./internal/server/...
```

Rebuild the daemon to pick up a new plan, even when serving live JavaScript. For the full browser test, point `NECTERE_TEST_CHROME` at a Chrome or Chromium executable and run `go test -count=1 ./internal/server -run '^Test(Aurora|TaskSteps|FariReference)Dashboard$'`. The tests use isolated servers and temporary swarms to check both embedded and live bundles.

The [original design](plans/fari-ui.md) and [view fixture](plans/fari-ui/contract.json) document the first layout. The [transition test](../internal/server/task_steps_test.go) checks independently generated Go and browser results against the same rendered bindings. The compiler accepts one terminal surface and one bounded loop. A machine requires distinct state and event choices, a starting variant without fields and an exhaustive pure decision. The limits are 256 state/event pairs and eight nested comparisons. The host owns storage, authorization and effects.

## Coordination over Comlink

Nectere sends a command as a Fari operation. The first 16-bit token identifies the verb, such as `task_dispatch`, `work_report` or `witness_review`. The remaining tokens spell typed fields. The [vocabulary](../internal/coordination/vocabulary.go) and [grammar](../internal/coordination/grammar.go) preserve the full content, integer precision and exact spelling of signed data. Both endpoints use the same vocabulary digest. The receiving endpoint verifies the signed stream before applying the command. Nexum still checks membership, leases, decision rights and proofs.

- **On one host**, the swarm reuses a private in-memory Comlink circuit. Board posts, blackboard writes, task creation, assignment, claims, changes, reports, reviews, settlement and member actions on Accords use the enrolled author’s key. For a sealed vote, Fari carries the public intent to vote. Nexum handles the private ballot. The receiver is the assigned member or the swarm's controller. A verification failure stops the action. Related board entries can include `fari_op`, `fari_id`, `fari_root` and `fari_sender`. Chat posts keep only the root alongside the author and action. These fields identify a delivery without storing the signed packet.
- **Between hosts**, both daemons advertise `nectere/fari-coordination/v1` in their signed Comlink hello challenges. `CircuitInfo(peer).FariActive` confirms negotiation. A discovery capability alone cannot enable it. Each operation has its own Fari stream bound to both challenges, the participant keys, call, direction and sequence. Striped deliveries can arrive out of order. Replays and unsigned commands are rejected. Durable retries retain their logical message IDs and use fresh signatures.
- **Large messages** use signed segments when the encoded operation exceeds a Comlink text frame. Incomplete segments never reach a handler. Private read pages stay on the verified circuit and never spill into shared artifact storage. Heartbeats, call setup, packet transfer and artifact bytes retain their existing carriers. Human-facing Comlink calls still take ordinary text.
- **Older peers** can continue to exchange existing federation commands. Remote private conversations require negotiated Fari support on both hosts. Upgrade both daemons and reconnect to enable it. The standard build includes the local handset. The `google3` build omits the in-process handset and retains direct local command handling.

## Who can talk

An enrolled local member can address another active member by name. A remote member who joined the swarm uses their own authenticated attachment and the attached swarm ID. The host checks the peer, conversation, enrollment key and live session on each turn. The generic remote tool relay cannot forward arbitrary Fari calls.

When Nectere dispatches a task or an independent review, it also grants the receiving conversation access to `nex_fari` for that assignment. The worker can ask the coordinator a question without joining the parent swarm as an operator. The daemon still submits the final work report or review. Revoking the assignment, changing generation, closing the conversation or losing the verified circuit ends that access. A new assignment cannot read private messages from an earlier assignment.

The swarm host holds the enrolled member keys in its vault and stores active local non-draft conversation history on disk unless [durable threads](#tokens-and-lifetime) are turned off. Remote daemons sign the operations between hosts. The swarm host verifies the participant's authority and signs each conversation turn under the corresponding enrollment key. Both participating hosts can see the content. A wake tells the recipient to check their inbox without including the message body.

### Join from another machine

For a member joining independently, first configure the host’s [Comlink operator allowlist](RELAY.md). From an authorized peer, call `nex_swarm_join` with the host’s saved contact name and swarm ID.

```json
{"action":"join","peer":"studio","swarm_id":"S","name":"units","role":"worker"}
```

In the same conversation, call `nex_fari` with the swarm ID and the recipient’s member name. The peer field here addresses a person or agent inside the swarm.

```json
{"swarm_id":"S","action":"send","peer":"coordinator","kind":"say","text":"Which retry budget should I use?"}
```

To detach, call `nex_swarm_join` with `{"action":"leave","swarm_id":"S"}`. Leaving removes local access immediately. If the host is offline, its grant can remain until expiry. Dispatched workers and reviewers skip the join step and use the assignment supplied in their prompt.

## Ask for clarification

Each call below uses `nex_fari`. Substitute the current swarm ID for `S`. The sender and recipient must be different active members. Each caller speaks under their own verified member identity. The examples use the names `budget` and `units`.

First, `units` sends a statement to `budget`.

```json
{"swarm_id":"S","action":"send","peer":"budget","kind":"say","text":"Use a quarter-second retry interval."}
```

The result includes the verified frame in `frames[0]`. Its `id` identifies this exact signed turn. The thread's `root` commits to its history. On receipt, `budget` can discover the thread and read it.

```json
{"swarm_id":"S","action":"inbox"}
{"swarm_id":"S","action":"read","peer":"units","after_seq":0,"limit":16}
```

A read returns up to `limit` frames and at most 4 MiB of encoded response data. When `next_after_seq` is present, pass it as `after_seq` on the next read. Stop when the cursor is absent. Each page describes one snapshot of the published conversation.

With the original frame ID in place of `F1`, `budget` asks a question.

```json
{"swarm_id":"S","action":"send","peer":"units","kind":"which","reply_to":"F1","text":"Do you mean 250 ms per attempt or for all attempts?"}
```

After reading the question, `units` substitutes its ID for `F2`.

```json
{"swarm_id":"S","action":"send","peer":"budget","kind":"clarify","reply_to":"F2","text":"250 ms per attempt."}
```

Use `after_seq` to page from the last frame you received. The limit defaults to 256 and can be at most 1,024. A completed message can wake the recipient through the usual peer rate limiter. The wake carries no message text. Check the inbox even if a notification did not arrive.

## Talk about a proposal

When the participants are both writers on an open Scriptum task, supply the same `task_name` and optional `decision` on every send and read. Each combination opens a separate conversation tied to the current draft. For a contested round, use an ID from `draft.conflicts`. Both replicas must already know the decision.

```json
{"swarm_id":"S","action":"send","peer":"budget","task_name":"delay","decision":"D","kind":"say","text":"Keep the subsecond unit and use 250."}
```

For a [Codex-backed Scriptum round](scriptum.md#edit-with-codex), send the message with the task name and leave `decision` unset. Each writer works against the same opening revision.

A participant can cite a complete frame using `fari_id` on `scriptum_edit` or `scriptum_resolve`. Resolving requires a conversation about a currently withheld proposal when a citation is supplied. The edit still needs a reason and an exact splice. A message never approves, merges or publishes code.

The citation shares a signed commitment with reviewers, including the signer, dependency links, scope and call identifier. The private tokens and salt stay in the conversation. Replay checks the writer pins, draft, proposal, ledger and signature. Understanding the message requires a separate disclosure from the participants.

## Tokens and lifetime

- Supply `text` or `tokens`. Text uses one token per UTF-8 byte in the range `0xfd00` through `0xfdff`. A sequence of those tokens decodes to text when the bytes form valid UTF-8. Other vocabularies remain arrays of unsigned 16-bit integers.
- Under the default `fari/stream/v1` protocol (`nex_fari` and `fari.NewV1`), a frame carries up to 4,096 tokens (4,096 UTF-8 bytes when supplying `text`), with a 32 KiB canonical envelope limit per frame. For longer messages use `part`, successive `part` frames referencing the last part and a final `end`. The assembled multipart stream limit is 65,536 tokens (65,536 UTF-8 bytes). Legacy `fari/stream/v0` (`fari.New`) remains supported at the original 256 tokens per frame (2 KiB canonical envelope) and 4,096 tokens per multipart stream (and is cryptographically domain-separated from v1). Use `cancel` to abandon a stream. The [protocol guide](../fari/README.md#conversation-rules) covers `echo`, `refer` and `teach` too.
- The normal daemon runs two independent endpoints on a private, encrypted Comlink circuit in RAM. Independent conversations run concurrently on a bounded `fari.Pool` (8 workers) off the swarm lock, while turns within one conversation stay strictly FIFO in their own keyed lane. The daemon and participating hosts handle plaintext. Other members cannot read the conversation through this tool. No board post is created. Host transcripts can still contain tool arguments or replies.
- Each swarm holds up to 2,048 threads and 65,536 frames in memory. Draft conversations close on apply or discard. Others end with the swarm. Shutdown loses remote and draft history, and loses local history only when durable threads are off. Queue rejection and cancellation before work starts preserve published history. Publication and wakeups follow turn order. An uncertain delivery after signing closes the affected pair’s call. A new conversation gets a fresh ledger.
- Durable threads are on by default. Unset or `NECTERE_FARI_DURABLE=1` keeps threads between two local members across a restart. Set `NECTERE_FARI_DURABLE=0` to turn them off and keep every thread in memory. Any other value stops startup. Threads that involve a remote attachment or an assignment, and draft conversations, always stay in memory.
- A durable thread has one append-only file under `fari-threads/` in its swarm's data directory (directory mode `0700`, files `0600`). The file holds the pinned call, both member names and key IDs, and every signed packet with its private tokens. The daemon writes and syncs a packet before it publishes or acknowledges the turn. A failed write fails the turn and closes the call. Each record is sealed with AES-256-GCM under a per-swarm key derived with HKDF-SHA256 from the daemon's vault key, and bound to its swarm, thread, file and position. No key is stored beside the data. The files are as private as the daemon's `vault.key`.
- The first `nex_fari` call to a swarm after a start restores its stored threads. The daemon opens every packet in order on two fresh replicas. The root, count, frame IDs and an unfinished multipart message return, and both members continue on the same ledger. A thread whose records fail a check does not load at all. If a record fails decryption or signature verification, or a member is no longer the same active local enrollment, the daemon logs the reason, renames the file to `*.rejected` and loads the other threads. A file that ends inside a record was cut by a crash during a write. That turn was never acknowledged, so the daemon drops the partial record, logs it and loads the thread at its last whole record. A file cut exactly between two records cannot be told from an earlier stop. That thread returns at the earlier turn.
- A durable thread's file is deleted when its call closes. The directory is deleted when the swarm ends. To turn durable threads off, restart with `NECTERE_FARI_DURABLE=0`. The next `nex_fari` call to each swarm deletes that swarm's stored threads and logs it.
- `after_seq` also acknowledges. A `read` with `after_seq` N records that the caller holds frames 1 through N of that thread, capped at its count. The cursor only moves forward and each participant has their own. `inbox` reports it as `acked`. It lives in memory, and in a sealed file beside the thread when durable threads are on. The stored cursor is not synced, so a power loss can move it back, never forward.
- After a restart, call `inbox`, then `read` each thread with `after_seq` set to its `acked`. Frame IDs are stable, so a frame you handled before the restart is recognizable. Read the thread before resending anything. A turn whose reply you never received may already be in it.
- The public API supports caller-owned Comlink connections. The MCP path uses the authenticated local caller, a remote attachment or an active assignment.
- By default the daemon retains active local non-draft private turns across shutdown for the two participants; set `NECTERE_FARI_DURABLE=0` to disable it. Separately, an operator can explicitly enable [encrypted recording](#record-exact-fari-deliveries) for future local turns in one swarm. Neither grants other members inbox access.

Before a demo that stops or kills the daemon, run `make restart-drill`. It runs the restart, recovery and replay tests for Fari, the swarm engine and the Comlink bridge. The [Fari drill](../internal/swarm/fari_restart_test.go) puts a private thread through a clean shutdown and a `SIGKILL`, with durable threads off and on.

## Inspect a model pin

A member’s dashboard details can show the [enrollment policy](../internal/swarm/member_pin_policy.fari) that selected its pin. The saved decision holds the source SHA-256, seven Boolean facts, the matched rule, ruling and reason. It omits prompts, raw model names and quota text. Older members and members that bypassed the policy may have no record.

The dashboard requests `GET /api/swarms/{id}/members/{name}/pin-replay` on demand. [Replay](../internal/swarm/member_pin_policy.go) reruns the saved facts against the compiled rule without changing the swarm. A `match` confirms consistency with that rule. `different_source` reports a policy revision, `changed` reports a result mismatch, and `unavailable` indicates a missing record. Replay cannot authenticate the saved facts.

## Listen to a swarm and replay a run

Select a swarm in the browser dashboard and turn on **Listen**. Each new
task milestone plays a short cue while the tab is visible. You can hear a
start, completion or failure without watching the board. In Classic, public Fari
deliveries play the operation's first token in stereo. The browser uses
only the operation code on the board. Private conversations stay out of
the activity timeline. Sound starts off and enabling it skips the backlog.
For every token, use **Replay → Fari recording** on the local dashboard.
For a standalone Ada agent receiver, choose **Ada agents** beside Listen
or in the Replay source list. [Set up private Ada recording](fari-gateway.md#listen-to-ada-agents)
before starting the call. No existing swarm is needed. A single dashboard
can also [listen to dedicated remote receivers](fari-gateway.md#forward-the-full-gateway-exchange).
Choose **Conversation** for one question and answer per call or **All
frames** for the full exchange. [Original timing](fari-gateway.md#replay-a-conversation-at-its-original-speed)
keeps the pauses between deliveries and lets overlapping turns sound together.

Open **Replay** and choose the selected swarm or a saved pipeline run.
The playhead follows recorded events across task lanes. Drag the slider
to seek, click a dot to jump to it, or use **Previous** and **Next** to
inspect simultaneous events one at a time. **Fit** plays a run in up to
24 seconds. Choose **1×** for real time. Turn on **Sound** to hear the
same cues during playback. For a running selection, **Go live** jumps to
the latest state and follows new events. Replay never schedules work.

Pipeline bars span scheduler start to finish, including time waiting for
a worker slot. The scheduler keeps earlier intervals when a run resumes.
Swarm replay uses retained task milestones and the loaded board history.
**Partial history** means some timing or events are missing. On older
tasks the last update can be the only record of the current phase.

### Flight recorder

In a local swarm, open **Replay → Flight recorder**. Opening it pauses playback
and reads one local snapshot. Pick a failed or slow trial, then choose **Trial
start** or **First stall during trial**. The latter appears only for a recorded
stall within that trial's time range. A stall applies to the whole swarm.
A wake request records an attempt. The next observed claim, report, review or
settlement shows when work continued. Cancellation ends the interval. Missing
progress stays unknown.

The routing lane shows recorded model choices, roles and reason codes. The
trial panel separates worker and verifier weighted tokens, recorded cost,
quota remaining at claim, dissent, rework and the [allocation stage](experiments.md#allocation-stages-and-weighted-usage).
These measurements describe recorded outcomes. They do not control spending.

The operator-only endpoint `GET /api/swarms/{id}/flight-recorder` returns up to
1,000 matching events, 1,000 routing decisions and 1,000 trials. It omits board
text, trial notes, audio and transcripts. Remote runs have no recorder panel.
The diagnostics stay out of [shared run history](shared-history.md). Reopen the
panel to refresh or choose **Go live** to resume following the run.

### Choose a sound style

Use **⋯ → Sound style** on the swarm board or **Replay → Sound**.
Both pickers remember the same style in this browser. Choosing a style
never starts listening or recording.

- **Classic** is the default. In a Fari recording it plays the original
  stereo encoding with the cursor on the current symbol.
- **Symphony** turns the symbols into a chamber score. Strings and cello
  carry the harmony. Ada plays flute, the gateway horn, the reader strings
  and the calculator harp. Short replies get extra time to ring out.
  Different inputs can sound alike. Use Classic to hear the exact encoding.
- **Spoken (experimental)** describes handoffs in plain English as they
  arrive or during replay. It uses a voice the browser marks as local
  and highlights words when the voice provides timing. Without a local
  English voice you get paced captions. Busy public boards condense bursts.
  Private playback follows each narrated turn in order, so speech can
  trail live activity. Use **Listen live** to jump back to the latest turn.

Spoken starts with role and action descriptions. On an unlocked recording,
**Read message text aloud** also permits private excerpts in speech and
captions. Only selected fields are read, including task purposes, reports
and completed Fari text. Numeric replies are read as symbol numbers.
Long messages are shortened. Some structured or sensitive-looking text
is skipped, but ordinary sentences can still contain secrets. Use headphones
and a private screen. Locking, leaving the player, hiding the tab or changing
style clears this permission. It is never saved.

## Record exact Fari deliveries

Recording starts off. The operator chooses a swarm and scopes on the
daemon host. **Obtain permission from the participants first.** The
daemon relies on this operator decision. It does not collect consent from
individual agents. Audio carries recoverable data. Use headphones and keep
screen sharing and system audio capture off around private material.

1. Open **Replay → Fari recording** in the standalone local dashboard.
   It shows a command for the selected swarm. For example, substitute
   the actual ID for `SWARM_ID` and choose a new key file outside the workspace.

   ```sh
   dag-ctl recording --swarm SWARM_ID --instructions --key-out "$HOME/nectere-SWARM_ID.key"
   ```

   Add `--private` for new private turns between two local members.
   Omit `--instructions` to record only those turns. The CLI creates a
   0600 key file and a separate 0600 copy of the [Fari decision](../internal/recordpolicy/recording.fari)
   in the OS user configuration directory under `nectere/recordings/`.
   Keep the key separate from the recording and out of source control.
   Losing it makes existing recordings unreadable.
2. Click **Refresh**, review the scopes, **Choose key file**, then
   **Record & listen**. A red **Recording** indicator appears on the board.
   Only new deliveries are captured. In Classic the on-screen cursor follows the
   exact 16-bit symbols. At **1×**, Fari uses two stereo cells per symbol,
   125 symbols per second. Bursts queue in delivery order. Playback skips
   silence between messages. Empty control turns and state records are silent.
3. **Stop recording** closes the writer and drains accepted frames.
   Closing the dialog or hiding the tab locks playback and leaves active
   recording running. To revoke the policy, run
   `dag-ctl recording --swarm SWARM_ID --off`. The host checks every
   half second and grants expire after two seconds without renewal.
   Editing the policy during a run stops capture. Review and restart it
   explicitly. Only the `enabled`, `instructions` and `private_exchanges`
   defaults are editable. Other changes fail closed.
4. To replay, select the swarm and key again. Use **Play** for recorded
   speech or **Listen live** to skip to new turns. **Reveal tokens, payload
   and receipt** shows the selected frame. **Include state changes** also
   shows the policy, state checkpoints and stop time. To erase the log,
   stop recording and use **Delete recording** with the key.

Instruction scope covers verified local coordination commands, including
reports, reviews and posts. It also covers successfully sent signed peer
dispatches, review requests, cancellations and taper instructions. Mixed
swarm batches, private remote pages and legacy traffic are excluded.
Private scope includes the local `nex_fari` turns delivered through the
[Ada gateway](fari-gateway.md). It does not capture the upstream model
stream or conversations with remote members. Recorded tokens show what a
host sent or accepted. A delivery alone cannot establish that an action
executed. Inspect the following state changes and receipts for that.

The local daemon sees plaintext and holds the recording cipher while
active. The browser sends the key to the authenticated loopback daemon and
keeps the unlocked transcript in memory. Processes with the operator's OS
access are inside this trust boundary. Recordings use AES-256-GCM in
`fari-recordings/` under the daemon data directory. Each swarm has a
single resumable log capped at 32 MiB or 32,768 records. Queue overflow,
write failure or interruption marks the log incomplete. Capture ends on
swarm teardown or daemon shutdown.

## Check what changed

In **Fari recording**, click **Verify history**, expand the verified
checkpoints and choose **Save checkpoint**. Keep this receipt separately,
ideally on a system the operator cannot rewrite. Later, **Compare file**
checks the saved prefix locally and reports the first difference or a
missing suffix. The export includes identifiers, times, build versions
and digests. It omits keys, message contents and raw configuration.

Each recording session begins with the exact Fari file, its SHA-256 digest
and the daemon version. The encrypted log chains the swarm binding, record
sequence, previous digest and frame contents with SHA-256. Instruction
recordings include an initial state and deltas for task and member changes,
model pins, policy settings and taper changes. Private-only recordings
retain just the swarm status, pause flag and board sequence for state.

For pipeline runs, open the checkpoint summary in **Replay**. Move the
slider to inspect scheduler checkpoints, including configuration changes.
The daemon authenticates the pipeline, inputs, workspace selection,
resolved models, node state and receipt commitments with HMAC-SHA256 using
a domain-separated key derived from its local vault. Earlier snapshots can
lack evidence. Long histories retain the first 2,047 checkpoints and a
folded tip. These records cover observed transitions. They do not attest
to every external side effect or provide a trusted wall clock. A holder of
the relevant key can rewrite local evidence, which is why the independent
checkpoint matters.

## Step through a Fari program

Run `go run ./tools/fari-player` from the Nectere checkout and open
`http://127.0.0.1:8765/player/`. The player builds its own Go compiler from
`../fari/wire`. Set `FARI_WIRE` to use another trusted checkout with
[`-trace` support](https://github.com/WillBeebe/fari/blob/main/docs/source.md#trace-a-go-program).

In **Run**, paste a file or try `echo_loop.fari`. Press Play to run it or
use the right arrow to advance one instruction. The trace shows each
comparison result and loop pass. Change `answer != call` to `answer == call`
to see `break` stop the loop after the first echo. Editing stops a run.
Select a decision when a file defines several. Inputs use their source defaults.

The runner compiles and executes the program locally in a temporary directory.
Streams use `-plan`, so routes stay offline and proposed writes are discarded.
Actors run without a durable mailbox and their events play back independently
of their deadlines. **Source** plays the entire text without executing it.
That mode is also available by opening `site/player/index.html` directly.

## Hear a storage decision

[state_dirty_projection.fari](../internal/swarm/state_dirty_projection.fari)
chooses which records to copy when a swarm saves changes. Its three input
notes say whether the store implements selective writes, opts in to them,
and needs a complete replacement. Each yes raises that note by one octave.
The program compares the request with the eligible pattern and returns
`rows` or `full` at `/snapshot`.

With `faric` on PATH (built from `wire/cmd/faric` in [`WillBeebe/fari`](https://github.com/WillBeebe/fari); experimental and not yet independently audited), play the two branches from the repository root.

```sh
out=$(mktemp -d)
program=internal/swarm/state_dirty_projection.fari
faric check -wav "$out/source.wav" "$program"
faric check -o "$out/recovered.fari" "$out/source.wav"
cmp "$program" "$out/recovered.fari"
faric run "$program" -plan -input '<08><10><05>' -wav "$out/rows.wav"
faric run "$program" -plan -input '<08><10><12>' -wav "$out/full.wav"
```

The first recording spells the code without executing it. Run recordings also carry execution events and sustained notes. Keep them private. The [sound guide](https://github.com/WillBeebe/fari/blob/main/docs/fari3.md) covers the 64-symbol Fari 3 source alphabet and the separate spelling of all 65,536 wire token values.

On each save, [the persistence code](../internal/swarm/projection_persistence.go)
passes those notes to [`DirtySnapshotChoice`](../internal/swarm/state_dirty_projection_gen.go).
The compiled function evaluates the comparison in the caller's process.
Only a successful `rows` response selects individual records. Any other
response or error falls back to a full snapshot. Saving stays silent.

### Declaring a Fari port

A package declares each compiled Fari port in `fari.gen.json` or
`<name>.fari.gen.json`, using named manifests so multiple ports in one package
do not collide. Each manifest sets an optional `package` name and a `programs`
list whose entries give `source` (the `.fari` file), `func` (the exported Go
function, defaulting to `Run`), optional `route`, and `output` (the committed
`*_gen.go` file carrying its `Source SHA256` header). For example,
[projectiongen/fari.gen.json](../internal/swarm/projectiongen/fari.gen.json)
declares `state_dirty_projection.fari`, function `DirtySnapshotChoice`,
route `/snapshot`, and committed output `state_dirty_projection_gen.go`:

```sh
faric go -package swarm -func DirtySnapshotChoice -route /snapshot \
  internal/swarm/state_dirty_projection.fari
```

The shared runner in [internal/faribuild](../internal/faribuild/library.go)
discovers every `fari.gen.json` and `<name>.fari.gen.json` manifest under the
repository (runnable via `go run ./internal/faribuild/cmd/farigen`, or
`go generate -run projectiongen ./internal/swarm` for the snapshot policy alone). Keep each committed `*_gen.go` file alongside
its source so plain `go build` works without `faric`. When `faric` is absent
from `PATH` (and `FARIC` is unset), `make generate-fari` runs
[schedgen](../internal/mcp/schedgen/main.go) for the MCP schema overlay and
verifies the `Source SHA256` header in every declared `*_gen.go` file, failing
if any source digest is stale or missing.

### Compiler and runtime synchronization

The [Fari wire module](https://github.com/WillBeebe/fari/tree/main/wire) owns the compiler and runtime. Place the checkout beside Nectere or pass `FARI_WIRE=/path/to/fari/wire` to either target. Both build a temporary compiler from that tree, bypassing any installed `faric`.

```sh
make sync-fari
make check-fari
```

The first command updates the [runtime snapshot](../internal/faricore/NOTICE) and all manifest outputs. The second byte-checks both without rewriting them. The snapshot includes the shared scheduler and public Comlink handset adapter. Each generated file records a source digest. Review and commit the generated changes with their policy or runtime changes. Ordinary Nectere builds use those checked-in files. `make generate-fari` also maintains the separate MCP schema overlay.

Use a named `decision` for each independent rule in a shared file. The manifest’s `func` becomes a prefix and each decision receives its own typed inputs and result. Omit `route` for these programs. Use a direct `route` for a single scalar predicate. For substring policies preserve overlaps across `limits.V1.InputTextBytes` (65,536 bytes) with [faritext](../internal/faritext). Source literals remain limited to 2,048 bytes.

## Bounded hedges

`RunFariHedge` and `Manager.RunFariHedge` in [fari_hedge.go](../internal/swarm/fari_hedge.go) run a bounded tree of hedged voice rounds over signed `fari/stream/v1` exchanges (`fari.NewV1`), governed by the compiled policy in [fari_hedge_policy.fari](../internal/swarm/fari_hedge_policy.fari) (`HedgePolicyScreen` and `HedgePolicyTriage` in [fari_hedge_policy_gen.go](../internal/swarm/fari_hedge_policy_gen.go)).

- **Signed frames and commitments**: Each voice and judge turn exchanges `say` and `refer` frames encoded as `0xfd00..0xfdff` UTF-8 bytes up to `fari.MaxTokensV1` (4,096 bytes). Payloads larger than 4,096 bytes carry a signed `sha256:<hex>` commitment while keeping full payloads in memory. Child rounds bind their stream bundle to the parent take or round receipt SHA-256, and `TreeRoot` commits to every executed round including pruned branches.
- **Budget cap and ladder escalation**: Worst-case ticket reservation `(1 + keep * (depth - 1)) * (arms + 1)` is checked against the 65,536-ticket cap before the first send. Optional `EscalateModel` (or `Ladder` / `MaxTier`) advances `tier > 0` when triage widens.
- **Judge scoring and failure posture**: `Manager.EvaluateHedgeRound` scores rounds via `BuildHedgeRoundPrompt` (`hedge_round`, `1..63` takes, `16,384`-byte default compact input), `Manager.EvaluateDecision` (local-first with `decisions_api` peer fallback and traffic isolation), and `ParseHedgeRoundResponse`. Callers can also evaluate `hook: "hedge_round"` directly through `nex_decision_eval`. Individual voice errors or timeouts are non-fatal, while judge failures, safety blocks, ladder exhaustion, and wire or signature errors fail closed.
