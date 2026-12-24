// Package partitions implements Pkg 09 Partition and Coordinator Outage Drills
// using strictly in-process virtual fault injection over
// experiments/resilience/fari and experiments/resilience/bridge.
//
// All drills run with deterministic injected clocks and in-memory virtual
// transports (fari.NewVirtualPair / fari.WithVirtualHook); they never target
// live daemons or external sockets.
package partitions
