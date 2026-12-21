package harness

import (
	"context"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// ContextCapabilitiesProvider is an optional Driver capability interface
// exposing independent, session-specific, revocable, default-false Context
// Elasticity capabilities. Drivers that do not implement this interface are
// treated conservatively with all capabilities defaulting to false.
type ContextCapabilitiesProvider interface {
	ContextCapabilities(sessionID string) contextelastic.HostCapabilities
}

// ContextCapabilityFlags returns the canonical nine independent Context
// Elasticity capability flags.
func ContextCapabilityFlags() []contextelastic.CapabilityFlag {
	return contextelastic.AllCapabilityFlags()
}

// SurfaceForHost maps a canonical or alias harness host name onto the closed
// contextelastic.HostSurface vocabulary, falling back to HostFake for unknown
// custom host drivers.
func SurfaceForHost(hostName string) contextelastic.HostSurface {
	switch NormalizeHost(hostName) {
	case HostVertexMaaS:
		return contextelastic.HostDirectBuilder
	case HostAntigravity:
		return contextelastic.HostAntigravity
	case HostClaude:
		return contextelastic.HostClaude
	case HostCodex:
		return contextelastic.HostCodex
	case HostCursor:
		return contextelastic.HostCursor
	case HostOpenCode:
		return contextelastic.HostOpenCode
	default:
		return contextelastic.HostFake
	}
}

// ContextCapabilities inspects driver (unwrapping RuntimeFromLSClient and
// LSClientFromRuntime adapters when present) and returns its session-specific,
// revocable, default-false HostCapabilities.
//
//   - Drivers implementing ContextCapabilitiesProvider supply their own live
//     session-scoped flags (validated fail-closed).
//   - Connected Antigravity drivers report honest legacy capabilities
//     (observe_usage, native_compact when SupportsContextCompact holds, with
//     observe_turn and verify_effect marked unknown and history surgery false).
//   - All other non-declaring drivers (and nil or offline drivers) return
//     conservative default-false capabilities across all nine flags.
func ContextCapabilities(driver any, sessionID string) contextelastic.HostCapabilities {
	trimmedSess := strings.TrimSpace(sessionID)
	opaqueSess := ""
	if trimmedSess != "" {
		opaqueSess = contextelastic.OpaqueToken("sess", trimmedSess, true)
	}

	cur := unwrapContextDriver(driver)
	if cur == nil {
		caps := contextelastic.NewHostCapabilities(contextelastic.HostFake, "worker")
		caps.SessionID = opaqueSess
		caps.LimitationNote = "nil driver: all context elasticity capabilities default false"
		return caps
	}

	if provider, ok := cur.(ContextCapabilitiesProvider); ok {
		caps := provider.ContextCapabilities(trimmedSess)
		if caps.SessionID == "" && opaqueSess != "" {
			caps.SessionID = opaqueSess
		} else if caps.SessionID != "" {
			caps.SessionID = contextelastic.OpaqueToken("sess", caps.SessionID, true)
		}
		if caps.CapabilityRev == 0 {
			caps.CapabilityRev = 1
		}
		if caps.Validate() == nil {
			return caps
		}
		// Fail closed if a provider returned an invalid capability struct.
		fallback := contextelastic.NewHostCapabilities(SurfaceForHost(driverHostName(cur)), "worker")
		fallback.SessionID = opaqueSess
		fallback.LimitationNote = "driver declared invalid context capabilities; failed closed to default-false"
		return fallback
	}

	meta := Meta{}
	if mp, ok := cur.(interface{ DriverMeta() Meta }); ok {
		meta = mp.DriverMeta()
	}
	surface := SurfaceForHost(meta.Name)
	caps := contextelastic.NewHostCapabilities(surface, "worker")
	caps.SessionID = opaqueSess

	if surface == contextelastic.HostAntigravity && meta.Connected {
		if _, ok := cur.(lsclient.TokenUsageProvider); ok {
			caps.ObserveUsage = true
		}
		if compactProvider, ok := cur.(interface{ SupportsContextCompact(string) bool }); ok {
			probeID := trimmedSess
			if probeID == "" {
				probeID = "probe"
			}
			if compactProvider.SupportsContextCompact(probeID) {
				caps.NativeCompact = true
			}
		}
		_ = caps.MarkUnknown(contextelastic.CapObserveTurn)
		_ = caps.MarkUnknown(contextelastic.CapVerifyEffect)
		// MarkUnknown increments CapabilityRev; reset to 1 for initial baseline.
		caps.CapabilityRev = 1
		caps.LimitationNote = "supports legacy native compact command without verified effect or mid-turn failure stream; no surgical host-history edits"
		return caps
	}

	if surface == contextelastic.HostAntigravity && !meta.Connected {
		caps.LimitationNote = "antigravity driver offline or closed: all context elasticity capabilities default false"
		return caps
	}

	caps.LimitationNote = "non-declaring driver: conservative default-false context elasticity capabilities applied"
	return caps
}

func unwrapContextDriver(driver any) any {
	cur := driver
	for range 8 {
		if cur == nil {
			return nil
		}
		if _, ok := cur.(ContextCapabilitiesProvider); ok {
			return cur
		}
		if u, ok := cur.(interface{ UnwrapLSClient() lsclient.API }); ok {
			next := u.UnwrapLSClient()
			if next == nil || next == cur {
				break
			}
			cur = next
			continue
		}
		if u, ok := cur.(interface{ UnwrapRuntimeAPI() RuntimeAPI }); ok {
			next := u.UnwrapRuntimeAPI()
			if next == nil || next == cur {
				break
			}
			cur = next
			continue
		}
		break
	}
	return cur
}

func driverHostName(driver any) string {
	if mp, ok := driver.(interface{ DriverMeta() Meta }); ok {
		return mp.DriverMeta().Name
	}
	return ""
}

// CheckDriverContextAction checks whether driver supports action on sessionID
// under its declared or conservative ContextCapabilities.
func CheckDriverContextAction(ctx context.Context, driver any, sessionID string, action contextelastic.ActionKind) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return ContextCapabilities(driver, sessionID).CheckAction(action)
}
