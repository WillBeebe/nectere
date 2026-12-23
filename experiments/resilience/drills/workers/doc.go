// Package workers implements Pkg 09 Worker Live Isolation Drills for
// ephemeral Go worker subprocesses under experiments/resilience.
//
// Isolation & Safety Invariants:
//   - Subprocesses are launched exclusively via exec.CommandContext(ctx, os.Executable(), ...)
//     with a mandatory GO_WANT_* environment guard and helper test filter.
//   - No external binary paths or external/daemon PIDs are ever accepted, targeted,
//     or signaled. Process management kills and reaps ONLY child *exec.Cmd handles
//     directly spawned by the harness ProcessRegistry.
//   - Control turns and Memoria recall reuse experiments/resilience/fari
//     ("nectere/resilience/ctrl/v1"), experiments/resilience/modeldir, and
//     experiments/resilience/bridge over framed stdin/stdout pipes or 127.0.0.1
//     loopback sockets.
//
// Covered Drills:
//   - Drill 1: Ephemeral worker hard crash (SIGKILL and non-zero exit).
//   - Drill 2: Silent hang beyond attempt deadline with bounded fail-fast abort
//     and guaranteed child reap.
//   - Drill 3: Crash-during-reply (truncated wire frame, truncated signed Fari
//     envelope, and incomplete multipart continuation rejection).
//   - Drill 4: Slow survivor outlived and fenced by faster successor via
//     fari.GenerationFence and monotonic attempt fencing.
//   - Drill 5: Hash-chained SHA-256 AttemptLedger tracking attempts, failure
//     modes, latency/token/byte budget bounds, and zero zombie processes.
package workers
