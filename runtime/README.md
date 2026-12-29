# Nectere runtime

The module `github.com/WillBeebe/nectere/runtime` contains reusable parts of the Ada background worker. It uses the Go 1.27 standard library and `github.com/WillBeebe/mater`. A host can integrate it without importing the orchestration daemon, its transport versions or its database driver. From the repository root run `make test-runtime` or `GOWORK=off go -C runtime test -race ./...`.

| Package | Runtime responsibilities | Host responsibilities |
| --- | --- | --- |
| [activity](activity/loop.go) | Run a startup pass, coalesce concurrent notifications, serialize passes and reconcile periodically | Store evidence before signaling, bound work, set timeouts and choose the fallback interval |
| [decision](decision/cache.go) | Bind a decision to a version, remember delivered effects after reasoning expires, reuse an attempt ID and advance it on a permanent retirement | Scope each request, serialize a scope, implement the store, select an inference backend, validate proposals and audit effects |
| [dispatchtrack](dispatchtrack/advance.go) | Track work and receipts, observe recovery, bound retries, escalate unresolved work and group repeated failures | Authenticate receipts, validate destinations, persist the resulting state and planned effects together, then authorize and deliver each effect |
| [taskpoll](taskpoll/poll.go) | Track stream activity and enforce silence and total deadlines | Set bounds, own the polling cadence, handle cancellation and report progress |

## Connecting a stream

1. Verify the incoming message and its destination in the host. Ignore incomplete or canceled observations. Persist a unique event and its media position in the appropriate inbox before calling `Signal`.
2. A single `activity.Loop` per consumer reads the durable backlog. Signals carry no data. Ten signals during a busy pass can become one follow-up. If a batch limit leaves work pending, signal again. The timer covers missed notifications.
3. Derive the version from the evidence, policy and any relevant model configuration. Use a stable scope and call `decision.Cached`. A recorded effect survives expiry of the reasoning cache. The caller must still handle uncertain delivery and persistent deduplication.
4. Validate proposed actions locally. A verified reply is evidence of what was said. Delivery alone confers no authority. Keep signing keys, model selection, billing, storage and external effects in the host.

The loop creates no background services and does not choose an interval. The host controls shutdown through the context. Its periodic callback should be cheap on an empty inbox. High-rate video and audio belong in their own media streams. Wake a reasoning pass on accepted changes or a completed observation window.
