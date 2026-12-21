// Package replay provides an independent, bounded offline conformance,
// baseline replay, saturation stress, and failure-recovery audit harness for the
// accepted Catena Revision 5 native reasoning loop and Fabrica Commons modules.
//
// Scope and evidence boundary:
//   - Exercises real accepted package APIs across contract, cogito, collective,
//     revision, elastic, commons, supervisor, evidence, runtime, and admission.
//   - Uses deterministic fake drivers (contract.FakeClock,
//     supervisor.TestDoubleBackend, FakeStateProvider, and cogito normalized raw
//     driver events) with zero live daemon edits, zero production traffic, and
//     zero commits.
//   - Produces pre-integration verification evidence (§§8.5–8.6); host
//     integration wiring (swarm manager, dag-runner, buildbroker, leaseworker,
//     and live systemd/bwrap cgroup v2 controls) remains outside this package's
//     execution boundary until downstream integration lands.
package replay
