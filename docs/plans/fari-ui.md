# Fari surfaces for HTML

**Design proposal · 18 December 2026** · Nectere `04c1a8e` · Fari `bb336c0`

**Implementation update.** The [dashboard](../fari.md#render-task-progress-with-fari-4) now uses six `fari.html/2` state machines, a `fari.html/1` task links surface, [compiled Aurora CSS](../fari.md#aurora-and-classic), a typed task component, host-managed preference saves and incremental keyed rendering. The task strip defaults to `steps` across six styles. The five controls remain active when the strip is set to `off`. The original proposal and offline design fixture below record the view-only starting point. Use the [dashboard source](../../internal/server/surfaces/tasksteps/task_steps.fari) and `make check-fari-ui` for current behavior.

An author should be able to change a task from a passive indicator to an interactive button in one Fari file, compile it, and see the same accessible HTML in a Go test and a live dashboard. Selecting the button should focus the right task even after the list changes.

[Try the offline example](fari-ui/index.html) · [Read the proposed Fari](fari-ui/task_steps.fari.txt) · [Inspect the compiler and renderer contract](fari-ui/contract.json) · [Split up the build](#implementation-order)

The design fixture starts with a hand-written example of the compiler's output. At the baseline revisions, `faric` accepted the types and two pure functions above `export surface`. The declaration, HTML target, plan format and dashboard integration below describe the proposed contract.

## The decision

Add **`go_html`**, a Fari 4 target that generates an importable Go package. One checked tree has two consumers. Go renders complete HTML for previews, reports and initial pages. A small browser module applies the same tree to local data for live updates. The tree describes a finite set of elements, values and event bindings. It contains no executable JavaScript.

```text
task_steps.fari
    │  faric go -html -package tasksteps
    ▼
checked surface ──► task_steps_gen.go
                       ├─ Render(model) ──► HTML fragment + typed bindings
                       └─ PlanJSON() ─────► static description of the same tree
                                                     │
existing dashboard store ──► bounded model ───────────┤
                                                     ▼
                                        browser host ──► live HTML
                                              ▲             │
                      updated state ◄── host action ◄── typed intent
```

The browser can respond to selection, preferences and server updates without another network request. The daemon can render the same fragment with no browser or JavaScript. Nectere's first live surface uses the browser path because the dashboard already has an authenticated store and an initially empty public shell. A Go-rendered preview is the first required deliverable. Server-side pre-rendering of private data in that shell would put it in the wrong cache.

**Ownership.** Fari chooses elements, hierarchy, text, accessible labels, variants, conditions, repetition, keys and which intents are possible. CSS supplies layout, colors and focus treatment. The host supplies authorized facts, schedules updates, owns navigation and input state, and decides whether to honor an intent. The browser module knows how to create and update a button. It has no concept of swarms, permission grants or task priority.

## Authoring a surface

The [complete example](fari-ui/task_steps.fari.txt) uses ordinary Fari 4 records, choices and pure `refrain` functions. The proposed declaration adds one presentation entry point to the module.

```fari
export surface task_steps(m: Steps) emits Intent
    when nonempty(m.segments)
        progress(class="sr-only", label="Swarm task progress",
                 value=m.percent, max=100)
        group(class=classes("board-step-bar", theme(m.style)),
              label="Plan steps")
            each s in m.segments key s.key
                match s.target
                    Task(id, g) ->
                        button(class=classes("board-step-seg", tone(s.bucket),
                                             flag(s.selected, "is-selected")),
                               label=s.label, title=s.label,
                               pressed=s.selected, activate=ToggleTask(id, g))
                    Passive ->
                        image(class=classes("board-step-seg", tone(s.bucket)),
                              label=s.label, title=s.label)
                end
            end
        end
    end
end
```

For the second segment of the fixture, Go returns this element inside a named group. Whitespace here is for reading.

```html
<button type="button" class="board-step-seg is-work"
        aria-label="Run tests · running" title="Run tests · running"
        aria-pressed="false" data-fari-slot="1"></button>
```

The binding at slot 1 is `ToggleTask("test", "2")` for key `t2`. A slot is local to the rendered frame. The ID and attempt travel in a typed side table. The button cannot supply a URL or call an arbitrary function. The label for `Review <API>` appears as `Review &lt;API&gt;` in HTML and as literal text in the browser.

### Small grammar for the first target

Use the existing lexer, expression spans, declaration names and `end` delimiters. Treat the new words as contextual. The first target accepts one exported surface, one closed data input and one closed intent choice. Ordinary Fari 1–3 files and pure Fari 4 modules keep their current behavior.

```text
surface  = "export" "surface" name "(" name ":" type ")" "emits" type nl nodes "end"
nodes    = (node nl)+
node     = leaf "(" props ")"
         | container "(" props ")" nl nodes "end"
         | "when" condition nl nodes "end"
         | "each" name "in" path "key" path nl nodes "end"
         | "match" path nl (pattern "->" nl nodes)+ "end"
props    = [name "=" value ("," name "=" value)*]
```

| Construct | Accepted meaning in version 1 |
| --- | --- |
| `group` | Named `div role="group"` with child nodes. |
| `progress` | Native `progress` with a label, bounded value and positive constant maximum. |
| `button` | Native `button type="button"`. Requires a label and one `activate` constructor. Optional visible text, title, pressed and disabled state. |
| `image` | Noninteractive `span role="img"` with a label. A status glyph drawn by CSS. No external image source. |
| `text` | `span` containing a single text node. Required `value`, optional class. |
| `when`, `match` | Boolean or `nonempty(window)` guard, exhaustive choice match with typed payload bindings. |
| `each` | Ordered expansion of a bounded `Window`. Exactly one keyed element per item on every path. The host rejects duplicate or empty sibling keys before mounting. |
| Values | Literals, checked field paths, `classes`, conditional literal `flag` and pure unary enum-to-literal functions folded into finite tables. Only an intent constructor is legal in `activate`. |

Reject unknown properties, duplicate props, invalid child content, missing accessible names, unchecked strings in classes, open effect rows and calls outside that subset. Add more constructs only with a checked cost and equivalent Go and browser behavior. Reusable components can later expand to these same nodes at compile time. There is no second general Fari interpreter in the page.

## What `present` means

**Building a frame is pure. Making it visible spends permission to present.** Elaborate the declaration to a pure projection and one host entry with effect `present<S>`. The host supplies the scope-bound permit. A surface cannot acquire it, keep it in a record, pick another mount or send a command during evaluation. `emits Intent` describes possible future user input. It authorizes no mutation.

| Target | Admission |
| --- | --- |
| `check` and `explain` | Check the surface and report inferred effects, schema, bounds, intent constructors and unsupported operations. |
| `go_html` | Permit `present<S>` only on the compiler-created entry for the declared surface. All projection paths and helpers must be pure. Reject any other live effect, including a hidden effect in a branch. |
| `go_library`, `go_exec` | Preserve today's rejection of `present`. A caller requesting a surface through either gets `F4-TARGET` with a suggestion to use `go -html -package …`. |
| Other targets | Reject unsupported surface entry points explicitly. Never claim a render occurred by discarding an effect. |

This preserves the [Fari 4 distinction between effects and authority](https://github.com/WillBeebe/fari/blob/bb336c036a27a1791631fbb1663de865177ef310/docs/fari4/04-resources.md). The current [Go emitter](https://github.com/WillBeebe/fari/blob/bb336c036a27a1791631fbb1663de865177ef310/wire/fari4/codegen/target.go) and [core target check](https://github.com/WillBeebe/fari/blob/bb336c036a27a1791631fbb1663de865177ef310/wire/fari4/core/callgraph.go) both matter. Deleting `present` from a rejection table would leave it without runtime semantics.

### Compiler and output

1. In `fari/wire/fari4/{syntax,spec}` add surface syntax, spans, `TargetGoHTML` and an explicit surface tree on `ModuleIR`. Keep tag names as enums. Resolve paths to fields and match bindings before lowering.
2. In `core` check both arms, field labels and control flow, unique lexical names, bounded iteration, property types, effects and intent payloads. Check the audience of text, presence, keys, classes and actions. Reject data outside the mount's audience even when it only controls a branch. Reject a table if any result is outside its finite literal set.
3. Derive the work and activation graph from the tree and the host's declared input and event edges. Recheck it independently in `core.Recheck`, including lowered tables and intent slots. The current [causal graph checker](https://github.com/WillBeebe/fari/blob/bb336c036a27a1791631fbb1663de865177ef310/wire/fari4/cost/causal.go) consumes a supplied graph. The [reference surface](https://github.com/WillBeebe/fari/blob/bb336c036a27a1791631fbb1663de865177ef310/wire/fari4/cost/projection.go) models updates of strings. Neither builds HTML.
4. Add `fari4.CompileGoHTML` beside `CompileGoLibrary`. Set the profile before `CheckWithProfile`, then emit from rechecked IR. Wire `compiler/fari4_gate.go` and `cmd/faric`. Enforce `-html` with an importable `-package` and no route, function override or execution trace. Include the presentation ABI, normalized tree, schemas, tables and profile in the contract digest. Preserve the separate exact source digest.
5. Generate stdlib-only Go including checked types, a deterministic writer and the static plan. Limit target-specific code to serialization and host operations. Test both against an independent tree evaluator. Keep generated helpers private to the module package.

```go
// Proposed generated API, with ordinary generated Steps and Intent types.
type Binding struct { Slot uint16; Key string; Intent Intent }
type Frame struct { HTML string; Bindings []Binding }
type Stamp struct { Scope string; Mount, Revision uint64 }
type Sink interface { Commit(Stamp, Frame) error }
func Render(m Steps) (Frame, error)
func Present(dst Sink, at Stamp, m Steps) error
func PlanJSON() string
```

`Render` validates the complete input and builds a bounded frame in memory. On error it returns the zero frame. `Present` renders and calls `Commit` at most once. The host creates a sink for one mount, checks the stamp again at commit, and can refuse it. A Go interface by itself cannot enforce authority. A detached HTML export has no action handler. Disable its controls or supply a read-only model. Attaching live behavior requires a fresh authorized model and a matching plan.

## The shared contract

[`contract.json`](fari-ui/contract.json) is the handoff between compiler, browser and Go teams. It contains one public `plan`, a synthetic private `input` and expected `html` and `bindings`. Only `plan` is shipped as a static asset. Compare plan **structures** after JSON decoding and Go HTML **bytes** against the fixture. Compare browser DOM semantics, including accessible names, button types, order, selection and bindings. Browsers may serialize equivalent markup differently.

| Plan data | Version 1 interpretation |
| --- | --- |
| `abi`, `profile`, `entry`, `input`, `intent`, `types` | Require exact supported ABI, entry and compatible model and handler contracts before mount. Records have closed fields. An enum is one case name. A payload choice is `{tag, …fields}`. A window is an ordered array. |
| `["el", tag, attrs, children, action?]` | Emit an allowlisted element. Traverse children in source order. Allocate action slots from zero in preorder. Keep the keyed identity and typed payload outside the HTML. |
| `nonempty`, `each`, `match` | Enter a block conditionally, bind an item and its key, or choose an exhaustive tagged arm. Paths are static field references with lexical roots. Reject unknown paths and inherited fields. |
| `get`, `lookup`, `classes`, `flag` | Read a typed scalar, select a checked table entry, join nonempty class tokens with one space, or include a literal token on true. For visible text use `["text", value]` as a child. No dynamic property names or code. |

Normalize the root input to `m` regardless of its source name. Lower payload names to fields only within the matching arm. For example, `g` resolves to `s.target.generation` inside `Task`. A Boolean guard becomes `["when", path, nodes]`. Version 1 permits one non-nested loop per surface. Use the loop key for its single action, or a reserved `@N` static node ordinal outside the loop. Disabled buttons get `disabled=""` and no slot. Match or guard changes must retire old bindings.

Use a fixed attribute order per element as shown in the fixture. Emit type or role first, then class, accessible label, title, numeric attributes, state and slot. Use explicit closing tags, double quotes and no formatting text between siblings. Serialize booleans for ARIA as `true` or `false`. Omit false HTML boolean attributes. Escape text and attribute values once with Go `html.EscapeString`. Reject malformed Unicode, NUL and carriage returns at the boundary. Count UTF-8 bytes, including in browser validation. Only bounded integers representable exactly in both hosts may use JSON numbers.

The browser builds nodes with `createElement`, `createTextNode` and typed property or attribute setters. Reject raw markup, arbitrary styles, scripts, handlers, URL attributes, unknown opcodes and out-of-range slots. Apply only the declared element/property combinations. Ordinary labels, class choice, element presence and intent payloads all require validation. Never execute input as a plan. If a plan fails validation, do not install its event handlers.

### Work and lifetime

The proposed `-html` option selects `dashboard-v1`, a built-in profile based on Fari's reference limits. Its adapter contract allows attach, changed input, restored visibility, lost surface and explicit user activation as roots. One input may queue one tick. A tick may produce one commit. Only user activation can produce an intent. The host must supply data already scoped to the current viewer and enforce that a commit cannot dispatch another input. The compiler checks these declared edges. Browser tests must establish that actual host code honors them. Proofs are rechecked at compile time. The browser enforces the shipped schema and local limits independently. Initial limits below are design choices. Enforce them during checking and again when decoding and rendering.

| Limit | Task strip rationale |
| --- | --- |
| 64 segments, 64 bindings | Existing maximum. A passive segment earns no slot. |
| 80 mounted elements, depth 8 | Two fixed elements plus at most 64 segment elements. Host mount excluded. Charge text nodes separately if added. |
| 256 bytes per label, 256 KiB emitted HTML | Two escaped copies of each label cost at most `64 × 2 × 256 × 6 = 196,608` bytes. Charge fixed markup, table maxima, attributes and slot digits too. |
| 256 KiB model, 32 KiB plan, 96 KiB bindings | Measure encoded UTF-8 separately. Reject oversized frames atomically. Include temporary trees and old plus new bindings in peak accounting. |
| One pending frame per visible mount | No autonomous timers, animation, network calls, layout measurement or user-intent generation inside a projection. |

For siblings sum the bounds, for exclusive arms take their maximum, and multiply a loop body by its declared upper bound. Use saturating arithmetic. Charge every mounted occurrence even when a calculation is shared. Preserve Fari's existing work limits and add costs for every new primitive. Check escaped bytes, node count and binding storage in their own units alongside the existing step budget. Reject missing cost entries. Prove no internal path from a commit back to an input producer. `F4-CAUSE` covers feedback, `F4-BUDGET` covers overflow, `F4-FLOW` covers an audience violation. A target diagnostic includes the offending span and operation.

```text
attach(scope, plan)    → fresh mount generation, subscribe, stage current snapshot
stage(model, revision) → validate and retain newest complete model, queue at most one tick
tick                   → recheck scope and visibility, project, compare, commit once or skip
activate(node)         → check current binding and scope, pass typed intent to host
hide / show            → cancel tick and mark dirty / read latest store snapshot once
detach                 → invalidate generation, cancel, unsubscribe, drop bindings and DOM
```

A scope includes the active swarm, origin, audience and host mount. On scope or authority change detach immediately, including when hidden. Allocate a monotonic revision for accepted projected inputs within the mount. Include preferences, task generation and local selection. `board_seq` alone misses these changes. Apply server deltas through the existing store first. Never coalesce raw patches, commands or event history as if they were complete models.

Stage and validate the entire next frame before touching the DOM. Compare element types, keys, properties, text, order and bindings. Reuse keyed nodes on a move, update only changed values and remove stale nodes. A → B → A within a tick does no DOM work. When only a binding changes, replace its table entry and stamp without forcing a repaint. An identical frame still advances the accepted revision. If an update fails midway, detach and remount from the retained good model or switch to the existing renderer. Do not leave a half-bound tree active.

Keep focus on the same key when possible. If the focused element disappears, move focus to the nearest surviving action or the board heading. Never move focus on an unrelated update. Use a named progress element alongside the group so that progress semantics do not hide the buttons. Preserve keyboard activation, a visible focus ring, status text independent of color, and reduced-motion behavior.

## First integration in Nectere

1. Keep the [dashboard boot and refresh path](../../internal/server/assets/js/05_swarm.js#L1574). Continue using the current store, `?view=ui`, ETags, delta fallback and subscriptions. Do not add a per-update render endpoint or put private HTML in the public index, plan or shared snapshot cache.
2. Extract a data-only `buildTaskSteps` from [`renderSwarmStepBar`](../../internal/server/assets/js/05_swarm_overview.js#L558). Feed it [`computeEffectiveProgress`](../../internal/server/assets/js/05_swarm.js#L634), selection and the six existing style values. Preserve effective order, ghost exclusions, attention overrides and percent. Never synthesize task identity from a status bucket. Stage before legacy DOM memoization. Subscribe independently to the active snapshot, effective stats, origin, permissions, selection and style. The [current header selector](../../internal/server/assets/js/00_store_selectors.js#L442) can miss generation-only changes. Detach on a null active swarm even if the header renderer exits early.
3. Make [`#sw-step-bar`](../../internal/server/assets/index.html#L249) a neutral mount when enabled. Remove its old progressbar role and reset old inline geometry. The Fari group uses CSS grid with equal automatic columns. Empty input hides the mount. Route [preference changes](../../internal/server/assets/js/05_swarm_events.js#L934) through the same staging function. The switcher's miniature strip still uses the old decoration helper.
4. Extract a shared `toggleTask` from the [existing event handler](../../internal/server/assets/js/05_swarm_events.js#L743). On a valid toggle, select or clear via `itemSelected`, update graph selection, and focus the selected node. Preserve the current non-store fallback. This action is local even on read-only or remote views. Never bind both handlers to the same element.

| Input | Projection contract |
| --- | --- |
| 1–64 effective tasks | One segment per task. Keep the human title, original task name, assignee if present and current status in the label. Truncate display text on a Unicode boundary, retaining status. Never truncate identity. |
| More than 64 | For group `i` use the half-open interval `[floor(i*n/64), floor((i+1)*n/64))`. Dominant bucket is the first present of failed, blocked, running, waiting, pending, ok. A selected task in that group wins as the target, otherwise use the first task of the dominant bucket. Retain counts and representative in the label. |
| Buckets only | Downsample to at most 64 in the same order. Use `Passive`, a named glyph and zero actions. |
| No tasks or buckets | Empty fragment, no bindings, hidden mount. |

At the adapter boundary enforce `[A-Za-z0-9_-]{1,96}` for task IDs and keys. Assign short handles stable within a mount. Map task IDs reversibly to exact names in the current authorized model. Group keys identify a grouping position, separately from its representative. Do not reuse a task handle for a different task. Encode the task's `uint64` generation as canonical decimal text. If the existing JSON decoder has already lost precision, fall back instead of rounding. Omitted generation follows the existing task default only where the host can establish it. Validate nonempty labels, unique keys and at most one selected task. Bound retained handles to the current and pending frames.

For the fixture, a click on the second button looks up the live node in a host-owned binding map. Check that its mount, scope, accepted revision and current task generation still match. If the action payload changes between pointer down and activation, decline the click even if the same DOM node survived. If a newer model is pending, revalidate against that model before acting or decline the stale click. Dispatch `ToggleTask("test", "2")` once. The store's next snapshot sets `selected=true`. Only the button's selected class and pressed state change. A second click clears selection. Selection requires no render request or workflow mutation. The [inspector](../../internal/server/assets/js/05_swarm_panels.js#L199) may fetch task details independently.

### First write after the read-only pilot

Move just the permission card inside [`renderSwarmBlockers`](../../internal/server/assets/js/05_swarm_chrome.js#L1614) next. A second, unrelated view tests that the renderer is generic. Fari declares the prompt and `Allow` or `Deny` controls. Remote, read-only, missing-revision, submitting and replay states have no live decision bindings. Preserve the existing window, partial attention count, question form, drafts and input composition outside this mount.

The host rechecks the pending event and routes the intent through [`resolveAttention`](../../internal/server/assets/js/05_swarm_chrome.js#L1741) and the existing [human-authorized handler](../../internal/server/attention.go#L12). Keep the existing POST path, `expected_revision` and `request_id`. Retain request identity by scope, event, revision and exact answer across DOM replacement. Disable repeats while submitting. Reconcile an ambiguous response before offering a retry. Refresh on 409 and never replay a decision automatically. No generic “execute Fari action” endpoint.

## Build and rollout

Create `internal/server/surfaces/tasksteps/` with one source, one generated package and a manifest. Extend [`internal/faribuild`](../../internal/faribuild/library.go#L35) to accept an explicit target. Default behavior stays unchanged. Reject conflicting `route` or `func` overrides for this target.

```json
{"package":"tasksteps","programs":[
  {"source":"task_steps.fari","target":"go_html","output":"task_steps_gen.go"}
]}
```

Run the proposed command in the surface directory. Run the maintenance targets from the Nectere root.

```sh
faric go -html -package tasksteps -o task_steps_gen.go task_steps.fari
# From the Nectere repository root, with the matching Fari checkout
make sync-fari
make check-fari
```

Keep the two-line generated banner and source SHA-256, then `package`. Add target, profile, ABI and contract constants below it. Extend the compilerless digest check to verify target and ABI too. Pin a matching Fari revision for full regeneration and byte comparison in CI. Commit the generated Go. A normal Nectere build needs neither the compiler nor a sibling checkout.

Expose the public, data-free `PlanJSON()` at one allowlisted static path, `/assets/fari/task-steps.v1.json`, with the existing static ETag behavior. Validate ABI, schema, expected entry, handlers and budget profile before use. Fetch once on opt-in, shared across mounts. A late result may populate the static cache but cannot revive a detached mount. Add `03_fari_surface.js` to both [asset manifests](../../internal/server/assets.go#L32) in the core UI family. Exercise live assets and the embedded minified bundle. Rebuild Go after changing a surface.

Start behind a proposed `NECTERE_FARI_UI=off|compare|steps` setting, default `off`. Expose the mode and SHA-256 of the exact generated plan bytes in dashboard configuration. Check the bytes against that value to detect mixed asset versions before parsing the plan. In `compare` the old renderer owns the visible mount and event handlers. Compare normalized output and bindings offscreen with no actions or telemetry containing task data. In `steps` transfer ownership once the plan validates. A missing plan, unknown ABI, over-budget model or host error returns ownership to the old path after teardown. Clear `domKeyCache` for the mount on both handovers. Restore the original role, ARIA attributes, classes and layout on fallback and force a fresh legacy draw even for identical data. Resetting to `off` is the rollback.

For the pilot set `NECTERE_FARI_UI=steps` and choose **Hatch** in the dashboard. Restrict the new renderer to Hatch initially. Disable its [infinite stripe animation](../../internal/server/assets/styles.css#L1821) inside the mount. The other styles, including the default Breakout, depend on child spans. Keep the old rendering path for unsupported styles until equivalent CSS or explicitly budgeted decorations pass review. Do not count an infinite CSS animation as an idle surface. Track only aggregate durations, commits, skipped frames, peak nodes and fallback reason codes.

## Implementation order

Use the [fixture](fari-ui/contract.json) as a common input while the parser is under construction. Changes to the contract require updating all three consumers together.

| Work package | Files and deliverable | Acceptance check |
| --- | --- | --- |
| A · Compiler front end | Fari `wire/fari4/{spec,syntax,core,cost}`. Add the declaration, checked tree, profile and diagnostics. | Parse the whole example, recheck proofs, reproduce `plan`. Reject bad paths, unhandled choices, invalid intent arguments, effectful helpers, forbidden labels, expansion overflow and cycles. |
| B · HTML output | Fari `wire/fari4/codegen`, façade, compiler gate and CLI. Can start from the plan fixture. | Generate a package twice, compile it in isolation, compare exact HTML and typed bindings. Inject a refusing sink. Verify zero commits on validation error, one on success and continued refusal on unsupported targets. |
| C · Browser host | Nectere `internal/server/assets/js/03_fari_surface.js` and generic browser tests. Can start from the plan fixture. | Reproduce the semantic tree and bindings without view-specific branches. Test order, focus, coalescing, hidden state, scope change, stale actions and teardown. |
| D · Dashboard adapter | Nectere `05_swarm_overview.js`, `05_swarm_events.js`, shell, styles and store fixtures. Can start with input projection only. | Match effective progress, exact grouping, target selection, fallback and all supported styles. Switching swarms must never focus an old task. |
| E · Integration | Nectere `faribuild`, generated package, static plan route, asset manifests, opt-in and CI. Depends on A–D. | Build without Fari present, verify generated bytes with the pinned compiler, compare real dashboard traces, exercise fallback and remove the old primary strip only after parity. |

### Run the design checks today

Open [the preview](fari-ui/index.html) directly from disk. It contains the full example and uses a fixed four-task order. It demonstrates the proposed plan, selection and stale-event behavior. It does not parse Fari or implement general keyed reconciliation. The following checks run without a daemon.

```sh
python3 docs/plans/fari-ui/check.py
# Compile the model and check all 13 table entries with today's Fari 4 compiler
python3 docs/plans/fari-ui/check.py --wire ../fari/wire
# Also verify rendering and clicks in an installed Chrome or Chromium
python3 docs/plans/fari-ui/check.py --chrome "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
go test -count=1 -run '^(TestPanelsScale_SwitcherStepBarAndBlockers_JSRuntime|TestHandleResolveAttentionDenialAndRevision|TestAppJSChunkManifest_PartitionsAppJSModulesAndBuildsStaticAssets)$' ./internal/server
```

After changing the source or JSON fixture, use `check.py --sync` to refresh the copies embedded in the standalone HTML. The Go tests exercise today's dashboard baseline. The following release gates apply to the future implementation.

### Release gates

- **Compiler and rendering.** Run the fixture, every bucket and style, empty input, 64 items, 65 rejected at the model boundary, duplicate keys, invalid choices, unpaired surrogates, quotes, ampersands, angle brackets and maximum escaped labels. Unknown plan instructions and altered proof data must fail before mount.
- **Live behavior.** Feed 0, 1, 64, 65 and 801 raw tasks, summary-only buckets, changed assignee, regrouping with the same dominant status, generation-only updates, selection and deselection. Preserve node identity and focus for a surviving key. Check a stale click after switching origins. Hidden and idle mounts must produce zero commits. A burst of changes produces at most one per tick.
- **Regression.** Extend [the 801-task test](../../internal/server/panels_scale_test.go#L617) with a DOM mutation counter, since checking only `innerHTML` assignments misses DOM API writes. Keep [asset partition and parse tests](../../internal/server/assets_test.go#L415). Run a real browser in live and embedded modes with keyboard navigation, narrow layouts and reduced motion. Compare input latency, allocation, listener counts and retained nodes against the same baseline. Investigate any regression before default enablement.
- **Exit criterion.** Change one label, one status style and one interaction in Fari. Regenerate. Both Go output and browser behavior must change without editing a JavaScript renderer. Adding a new intent still requires an explicit host handler. Repeat with the permission card before claiming the design generalizes to writes.

The graph canvas, audio engine, streaming transports and question editor remain host components. Later surfaces can surround them with typed controls. A new rendering backend should consume the same checked surface contract and declare its own limits.
