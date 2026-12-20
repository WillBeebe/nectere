package contextelastic

import (
	"fmt"
	"maps"
	"slices"
)

// HostSurface identifies an execution host or role surface whose capabilities
// are declared independently and verified per session.
type HostSurface string

const (
	HostDirectBuilder HostSurface = "direct_builder"
	HostAntigravity   HostSurface = "antigravity"
	HostClaude        HostSurface = "claude"
	HostCodex         HostSurface = "codex"
	HostCursor        HostSurface = "cursor"
	HostOpenCode      HostSurface = "opencode"
	HostComlinkRemote HostSurface = "comlink_remote"
	HostCoordinator   HostSurface = "coordinator"
	HostVerifier      HostSurface = "verifier"
	HostExecHelper    HostSurface = "exec_helper"
	HostFake          HostSurface = "fake"
)

// AllHostSurfaces returns all closed HostSurface values in canonical order.
func AllHostSurfaces() []HostSurface {
	return []HostSurface{
		HostDirectBuilder,
		HostAntigravity,
		HostClaude,
		HostCodex,
		HostCursor,
		HostOpenCode,
		HostComlinkRemote,
		HostCoordinator,
		HostVerifier,
		HostExecHelper,
		HostFake,
	}
}

// Valid reports whether s is in the Fari-compiled HostSurface vocabulary.
func (s HostSurface) Valid() bool {
	res, err := ContextElasticPolicyHostValid(ContextElasticPolicyHostValidInput{
		Host: exactASCII(string(s)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// CapabilityFlag names one of the nine independent, revocable, default-false
// per-session capabilities required before admitting, projecting, compacting,
// rotating, restoring, or confirming effects.
type CapabilityFlag string

const (
	CapObserveTurn     CapabilityFlag = "observe_turn"
	CapObserveUsage    CapabilityFlag = "observe_usage"
	CapAdmitOwned      CapabilityFlag = "admit_owned"
	CapProjectMessages CapabilityFlag = "project_messages"
	CapRestoreRef      CapabilityFlag = "restore_ref"
	CapNativeCompact   CapabilityFlag = "native_compact"
	CapFreshSession    CapabilityFlag = "fresh_session"
	CapAtomicRebind    CapabilityFlag = "atomic_rebind"
	CapVerifyEffect    CapabilityFlag = "verify_effect"
)

// AllCapabilityFlags returns all nine independent HostCapabilities flags.
func AllCapabilityFlags() []CapabilityFlag {
	return []CapabilityFlag{
		CapObserveTurn,
		CapObserveUsage,
		CapAdmitOwned,
		CapProjectMessages,
		CapRestoreRef,
		CapNativeCompact,
		CapFreshSession,
		CapAtomicRebind,
		CapVerifyEffect,
	}
}

// Valid reports whether f is one of the nine Fari-compiled capability flags.
func (f CapabilityFlag) Valid() bool {
	res, err := ContextElasticPolicyCapabilityValid(ContextElasticPolicyCapabilityValidInput{
		Capability: exactASCII(string(f)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// HostCapabilities holds the nine independent, session-specific, revocable,
// default-false capability flags for one host surface and role. Unknown flags
// never count as true support or zero cost.
type HostCapabilities struct {
	Surface         HostSurface               `json:"surface"`
	Role            string                    `json:"role"`
	SessionID       string                    `json:"session_id,omitempty"`
	CapabilityRev   uint64                    `json:"capability_rev"`
	ObserveTurn     bool                      `json:"observe_turn"`
	ObserveUsage    bool                      `json:"observe_usage"`
	AdmitOwned      bool                      `json:"admit_owned"`
	ProjectMessages bool                      `json:"project_messages"`
	RestoreRef      bool                      `json:"restore_ref"`
	NativeCompact   bool                      `json:"native_compact"`
	FreshSession    bool                      `json:"fresh_session"`
	AtomicRebind    bool                      `json:"atomic_rebind"`
	VerifyEffect    bool                      `json:"verify_effect"`
	Revoked         map[CapabilityFlag]string `json:"revoked,omitempty"`
	Unknown         []CapabilityFlag          `json:"unknown,omitempty"`
	LimitationNote  string                    `json:"limitation_note,omitempty"`
}

// NewHostCapabilities constructs a default-false capability record for surface and role.
func NewHostCapabilities(surface HostSurface, role string) HostCapabilities {
	return HostCapabilities{
		Surface:       surface,
		Role:          role,
		CapabilityRev: 1,
	}
}

// Has reports whether flag is currently enabled, not revoked, and not unknown.
func (c HostCapabilities) Has(flag CapabilityFlag) bool {
	if !flag.Valid() || c.IsUnknown(flag) {
		return false
	}
	if _, revoked := c.Revoked[flag]; revoked {
		return false
	}
	return c.rawFlag(flag)
}

// IsUnknown reports whether flag is explicitly recorded as unproven/unknown.
func (c HostCapabilities) IsUnknown(flag CapabilityFlag) bool {
	return slices.Contains(c.Unknown, flag)
}

// Revoke disables flag immediately, records a public-safe reason, and bumps CapabilityRev.
func (c *HostCapabilities) Revoke(flag CapabilityFlag, reason string) error {
	if c == nil || !flag.Valid() {
		return fmt.Errorf("%w: cannot revoke unknown flag %q", ErrInvalidCapability, flag)
	}
	cleanReason := RedactSummary(reason, 256)
	if err := ValidateRedactedText("capability.revoke_reason", cleanReason); err != nil {
		return err
	}
	c.setFlag(flag, false)
	if c.Revoked == nil {
		c.Revoked = make(map[CapabilityFlag]string, 1)
	}
	c.Revoked[flag] = cleanReason
	c.CapabilityRev++
	return nil
}

// MarkUnknown marks flag as false and records it in Unknown so callers treat
// missing signals as unverified rather than supported or zero-cost.
func (c *HostCapabilities) MarkUnknown(flag CapabilityFlag) error {
	if c == nil || !flag.Valid() {
		return fmt.Errorf("%w: cannot mark unknown flag %q", ErrInvalidCapability, flag)
	}
	c.setFlag(flag, false)
	if !slices.Contains(c.Unknown, flag) {
		c.Unknown = append(c.Unknown, flag)
		slices.Sort(c.Unknown)
	}
	c.CapabilityRev++
	return nil
}

// RequiredCapabilitiesForAction returns the capability flags required to perform action.
func RequiredCapabilitiesForAction(action ActionKind) []CapabilityFlag {
	switch action {
	case ActionKeep, ActionDefer, ActionBlock, ActionEscalate:
		return nil
	case ActionAdmit:
		return []CapabilityFlag{CapAdmitOwned, CapRestoreRef}
	case ActionDemote:
		return []CapabilityFlag{CapProjectMessages, CapRestoreRef}
	case ActionProject:
		return []CapabilityFlag{CapProjectMessages, CapVerifyEffect, CapRestoreRef}
	case ActionRestore:
		return []CapabilityFlag{CapRestoreRef}
	case ActionCompact:
		return []CapabilityFlag{CapNativeCompact}
	case ActionRotate:
		return []CapabilityFlag{CapFreshSession, CapAtomicRebind}
	case ActionChangeEffort, ActionChangeModel:
		return []CapabilityFlag{CapObserveTurn}
	case ActionJointTransition:
		return []CapabilityFlag{CapObserveTurn, CapProjectMessages, CapVerifyEffect}
	default:
		return []CapabilityFlag{CapVerifyEffect}
	}
}

// SupportsAction reports whether c satisfies all capability flags required by action.
func (c HostCapabilities) SupportsAction(action ActionKind) bool {
	return c.CheckAction(action) == nil
}

// CheckAction returns nil if c grants every capability required by action, or an
// error wrapping ErrInvalidCapability / ErrUnsupportedAction otherwise.
func (c HostCapabilities) CheckAction(action ActionKind) error {
	if !action.Valid() {
		return fmt.Errorf("%w: unknown action %q", ErrUnsupportedAction, action)
	}
	for _, req := range RequiredCapabilitiesForAction(action) {
		if !c.Has(req) {
			if c.IsUnknown(req) {
				return fmt.Errorf("%w: surface %q capability %q is unknown", ErrInvalidCapability, c.Surface, req)
			}
			if why, rev := c.Revoked[req]; rev {
				return fmt.Errorf("%w: surface %q capability %q revoked (%s)", ErrInvalidCapability, c.Surface, req, why)
			}
			return fmt.Errorf("%w: surface %q lacks capability %q for action %q", ErrInvalidCapability, c.Surface, req, action)
		}
	}
	return nil
}

// Validate checks surface, role, optional session token, flag consistency against
// Revoked/Unknown, and public-safe limitation notes.
func (c HostCapabilities) Validate() error {
	if !c.Surface.Valid() {
		return fmt.Errorf("%w: invalid host surface %q", ErrInvalidCapability, c.Surface)
	}
	if !checkRoleValid(c.Role) {
		return fmt.Errorf("%w: invalid host role %q", ErrInvalidCapability, c.Role)
	}
	if c.SessionID != "" {
		if err := ValidateOpaqueToken("capabilities.session_id", c.SessionID, true); err != nil {
			return err
		}
	}
	for flag, reason := range c.Revoked {
		if !flag.Valid() {
			return fmt.Errorf("%w: unknown revoked capability %q", ErrInvalidCapability, flag)
		}
		if c.rawFlag(flag) {
			return fmt.Errorf("%w: revoked capability %q cannot remain true", ErrInvalidCapability, flag)
		}
		if err := ValidateRedactedText("capabilities.revoked_reason", reason); err != nil {
			return err
		}
	}
	for _, flag := range c.Unknown {
		if !flag.Valid() {
			return fmt.Errorf("%w: unknown flag %q in unknown list", ErrInvalidCapability, flag)
		}
		if c.rawFlag(flag) {
			return fmt.Errorf("%w: unknown capability %q cannot be true", ErrInvalidCapability, flag)
		}
	}
	if c.LimitationNote != "" {
		if err := ValidatePublicText("capabilities.limitation_note", c.LimitationNote); err != nil {
			return err
		}
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of c.
func (c HostCapabilities) CanonicalDigest() (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(c)
}

// Clone returns a deep copy of c.
func (c HostCapabilities) Clone() HostCapabilities {
	out := c
	if c.Revoked != nil {
		out.Revoked = maps.Clone(c.Revoked)
	}
	out.Unknown = slices.Clone(c.Unknown)
	return out
}

func (c HostCapabilities) rawFlag(flag CapabilityFlag) bool {
	switch flag {
	case CapObserveTurn:
		return c.ObserveTurn
	case CapObserveUsage:
		return c.ObserveUsage
	case CapAdmitOwned:
		return c.AdmitOwned
	case CapProjectMessages:
		return c.ProjectMessages
	case CapRestoreRef:
		return c.RestoreRef
	case CapNativeCompact:
		return c.NativeCompact
	case CapFreshSession:
		return c.FreshSession
	case CapAtomicRebind:
		return c.AtomicRebind
	case CapVerifyEffect:
		return c.VerifyEffect
	default:
		return false
	}
}

func (c *HostCapabilities) setFlag(flag CapabilityFlag, val bool) {
	switch flag {
	case CapObserveTurn:
		c.ObserveTurn = val
	case CapObserveUsage:
		c.ObserveUsage = val
	case CapAdmitOwned:
		c.AdmitOwned = val
	case CapProjectMessages:
		c.ProjectMessages = val
	case CapRestoreRef:
		c.RestoreRef = val
	case CapNativeCompact:
		c.NativeCompact = val
	case CapFreshSession:
		c.FreshSession = val
	case CapAtomicRebind:
		c.AtomicRebind = val
	case CapVerifyEffect:
		c.VerifyEffect = val
	}
}

// BaselineCapabilityMatrix captures the honest P0 baseline capabilities for
// every host surface and role inventoried at baseline revision 0ff542c2.
// No optimistic projection or native-compact assumptions are fabricated.
func BaselineCapabilityMatrix() map[HostSurface]HostCapabilities {
	direct := NewHostCapabilities(HostDirectBuilder, "worker")
	direct.ObserveTurn = true
	direct.ObserveUsage = true
	direct.LimitationNote = "direct request builder observes turns and usage; pre-inclusion admission, projection, and restore await P1/P4 wiring"

	agy := NewHostCapabilities(HostAntigravity, "worker")
	agy.ObserveUsage = true
	agy.NativeCompact = true
	agy.Unknown = []CapabilityFlag{CapObserveTurn, CapVerifyEffect}
	agy.LimitationNote = "supports legacy native compact command without verified effect or mid-turn failure stream; no surgical host-history edits"

	claude := NewHostCapabilities(HostClaude, "worker")
	claude.ObserveTurn = true
	claude.Unknown = []CapabilityFlag{CapObserveUsage}
	claude.LimitationNote = "driver observes turns; interactive/bearer-bypass hooks have coverage gaps and no history surgery"

	codex := NewHostCapabilities(HostCodex, "worker")
	codex.ObserveTurn = true
	codex.Unknown = []CapabilityFlag{CapObserveUsage}
	codex.LimitationNote = "driver observes turns; resumed/forked threads can inherit old prefixes and lack history surgery"

	cursor := NewHostCapabilities(HostCursor, "worker")
	cursor.ObserveTurn = true
	cursor.Unknown = []CapabilityFlag{CapObserveUsage}
	cursor.LimitationNote = "driver observes turns; no host-owned history surgery"

	opencode := NewHostCapabilities(HostOpenCode, "worker")
	opencode.ObserveTurn = true
	opencode.Unknown = []CapabilityFlag{CapObserveUsage}
	opencode.LimitationNote = "driver observes turns; spawned bearer-bypass mode relies on driver stream without history surgery"

	remote := NewHostCapabilities(HostComlinkRemote, "worker")
	remote.LimitationNote = "metadata-only advisory peer when negotiated; no working-set transfer or authority grant across hosts"

	coord := NewHostCapabilities(HostCoordinator, "coordinator")
	coord.ObserveTurn = true
	coord.LimitationNote = "coordinator observes only at baseline; mutations disabled until separately qualified"

	verifier := NewHostCapabilities(HostVerifier, "verifier")
	verifier.ObserveTurn = true
	verifier.LimitationNote = "independent verifier receives original evidence; context mutations permanently disallowed"

	helper := NewHostCapabilities(HostExecHelper, "exec_helper")
	helper.ObserveTurn = true
	helper.LimitationNote = "executable helper may emit typed results without fabricated model turns"

	fake := NewHostCapabilities(HostFake, "worker")
	fake.LimitationNote = "deterministic test double starts default-false; tests opt into explicit capabilities"

	return map[HostSurface]HostCapabilities{
		HostDirectBuilder: direct,
		HostAntigravity:   agy,
		HostClaude:        claude,
		HostCodex:         codex,
		HostCursor:        cursor,
		HostOpenCode:      opencode,
		HostComlinkRemote: remote,
		HostCoordinator:   coord,
		HostVerifier:      verifier,
		HostExecHelper:    helper,
		HostFake:          fake,
	}
}

// BaselineCapabilityList returns BaselineCapabilityMatrix sorted by canonical HostSurface order.
func BaselineCapabilityList() []HostCapabilities {
	m := BaselineCapabilityMatrix()
	surfaces := AllHostSurfaces()
	out := make([]HostCapabilities, 0, len(surfaces))
	for _, s := range surfaces {
		if capEntry, ok := m[s]; ok {
			out = append(out, capEntry)
		}
	}
	return out
}
