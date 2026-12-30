package comlinkbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/schema"
)

const (
	// EnvPeerPolicies names an optional private (0600 regular non-symlink) JSON
	// policy file configuring per-peer inbound quotas, owner headroom, repo/policy
	// caps, and cross-owner classification. When unset, inbound behavior is unchanged.
	EnvPeerPolicies = "NECTERE_COMLINK_PEER_POLICIES"

	// EnvAllowCrossOwnerDispatch must be set to "1" to permit inbound task, review,
	// or child swarm dispatches from peers marked cross_owner=true.
	EnvAllowCrossOwnerDispatch = "NECTERE_ALLOW_CROSS_OWNER_DISPATCH"

	// PeerPolicySchema is the versioned schema identifier for NECTERE_COMLINK_PEER_POLICIES.
	PeerPolicySchema = "nectere/peer-policies/v1"

	maxPeerPolicyFileBytes = 256 << 10 // 256 KiB
	maxPeerPolicyJSONDepth = 32
	maxPeerPolicyLabelLen  = 128
	maxPeerPolicyRepoLen   = 256
	peerPolicyFloatEps     = 1e-12
)

var (
	// ErrCrossOwnerDispatchDisabled indicates an inbound dispatch from a CrossOwner
	// peer was rejected because NECTERE_ALLOW_CROSS_OWNER_DISPATCH=1 is not enabled.
	ErrCrossOwnerDispatchDisabled = errors.New("comlinkbridge: cross-owner inbound dispatch requires NECTERE_ALLOW_CROSS_OWNER_DISPATCH=1")

	// ErrPeerQuotaExceeded indicates an inbound peer reached its per-peer slot cap
	// or exhausted the host's non-reserved cross-owner headroom.
	ErrPeerQuotaExceeded = errors.New("comlinkbridge: inbound peer slot quota exceeded")

	// ErrPeerRepoNotAllowed indicates an inbound task, review, or child swarm
	// targeted a repository outside the peer's AllowedRepos allowlist.
	ErrPeerRepoNotAllowed = errors.New("comlinkbridge: repository not allowed by peer inbound policy")

	// ErrPeerChildSwarmsDisabled indicates child_swarm_dispatch is disabled by
	// the peer's inbound policy (allow_child_swarms=false).
	ErrPeerChildSwarmsDisabled = errors.New("comlinkbridge: child swarm dispatch disabled by peer inbound policy")

	// ErrInvalidPeerPolicy indicates a malformed, insecure, or out-of-range
	// peer policy file or configuration.
	ErrInvalidPeerPolicy = errors.New("comlinkbridge: invalid peer policy configuration")

	repoFingerprintTokenRegex = regexp.MustCompile(`^nectere-repo-fp/v1:[0-9a-f]{8,128}$`)
)

// PeerPolicySet configures per-peer inbound authorization, resource caps, and
// local-owner slot reservation for shared Comlink hosts.
type PeerPolicySet struct {
	Schema                string                       `json:"schema"`
	LocalReservedFraction float64                      `json:"local_reserved_fraction,omitempty"`
	LocalReservedSlots    int                          `json:"local_reserved_slots,omitempty"`
	Peers                 map[string]PeerInboundPolicy `json:"peers"`
}

// PeerInboundPolicy restricts what a specific 128-char Comlink peer may execute
// on this host.
type PeerInboundPolicy struct {
	Label            string   `json:"label,omitempty"`
	CrossOwner       bool     `json:"cross_owner,omitempty"`
	MaxSlotFraction  float64  `json:"max_slot_fraction,omitempty"`
	MaxSlots         int      `json:"max_slots,omitempty"`
	MaxPolicy        string   `json:"max_policy,omitempty"`
	AllowedRepos     []string `json:"allowed_repos,omitempty"`
	AllowChildSwarms *bool    `json:"allow_child_swarms,omitempty"`
}

// ChildSwarmsAllowed reports whether child_swarm_dispatch is permitted (defaults to true when nil).
func (p PeerInboundPolicy) ChildSwarmsAllowed() bool {
	return p.AllowChildSwarms == nil || *p.AllowChildSwarms
}

// Clone returns a deep copy of p.
func (p PeerInboundPolicy) Clone() PeerInboundPolicy {
	out := p
	if len(p.AllowedRepos) > 0 {
		out.AllowedRepos = append([]string(nil), p.AllowedRepos...)
	}
	if p.AllowChildSwarms != nil {
		v := *p.AllowChildSwarms
		out.AllowChildSwarms = &v
	}
	return out
}

// Clone returns a deep copy of s (or nil when s is nil).
func (s *PeerPolicySet) Clone() *PeerPolicySet {
	if s == nil {
		return nil
	}
	out := &PeerPolicySet{
		Schema:                s.Schema,
		LocalReservedFraction: s.LocalReservedFraction,
		LocalReservedSlots:    s.LocalReservedSlots,
	}
	if s.Peers != nil {
		out.Peers = make(map[string]PeerInboundPolicy, len(s.Peers))
		for k, v := range s.Peers {
			out.Peers[k] = v.Clone()
		}
	}
	return out
}

// Validate checks schema, numeric ranges, peer numbers, policy ceilings, and repo entries.
func (p PeerInboundPolicy) Validate() error {
	if p.Label != "" {
		if len(p.Label) > maxPeerPolicyLabelLen || !utf8.ValidString(p.Label) || hasControlRunes(p.Label) {
			return fmt.Errorf("%w: invalid peer label", ErrInvalidPeerPolicy)
		}
	}
	if math.IsNaN(p.MaxSlotFraction) || math.IsInf(p.MaxSlotFraction, 0) || p.MaxSlotFraction < 0 || p.MaxSlotFraction > 1 {
		return fmt.Errorf("%w: max_slot_fraction %v must be in [0, 1]", ErrInvalidPeerPolicy, p.MaxSlotFraction)
	}
	if p.MaxSlots < 0 {
		return fmt.Errorf("%w: max_slots %d must be >= 0", ErrInvalidPeerPolicy, p.MaxSlots)
	}
	switch p.MaxPolicy {
	case "", schema.PermissionPolicyStrict, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyYOLO:
	default:
		return fmt.Errorf("%w: invalid max_policy %q (want empty, strict, bounded_research, or yolo)", ErrInvalidPeerPolicy, p.MaxPolicy)
	}
	seenRepos := make(map[string]struct{}, len(p.AllowedRepos))
	for _, rawRepo := range p.AllowedRepos {
		if err := validateAllowedRepoEntry(rawRepo); err != nil {
			return err
		}
		if _, dup := seenRepos[rawRepo]; dup {
			return fmt.Errorf("%w: duplicate allowed_repos entry %q", ErrInvalidPeerPolicy, rawRepo)
		}
		seenRepos[rawRepo] = struct{}{}
	}
	return nil
}

// Validate validates the entire PeerPolicySet fail-closed.
func (s *PeerPolicySet) Validate() error {
	if s == nil {
		return fmt.Errorf("%w: nil policy set", ErrInvalidPeerPolicy)
	}
	if s.Schema != PeerPolicySchema {
		return fmt.Errorf("%w: unsupported schema %q (want %q)", ErrInvalidPeerPolicy, s.Schema, PeerPolicySchema)
	}
	if math.IsNaN(s.LocalReservedFraction) || math.IsInf(s.LocalReservedFraction, 0) || s.LocalReservedFraction < 0 || s.LocalReservedFraction > 1 {
		return fmt.Errorf("%w: local_reserved_fraction %v must be in [0, 1]", ErrInvalidPeerPolicy, s.LocalReservedFraction)
	}
	if s.LocalReservedSlots < 0 {
		return fmt.Errorf("%w: local_reserved_slots %d must be >= 0", ErrInvalidPeerPolicy, s.LocalReservedSlots)
	}
	for peerNum, pol := range s.Peers {
		if !numberBase36Regex.MatchString(peerNum) {
			return fmt.Errorf("%w: invalid peer number %q (want 128-char base36)", ErrInvalidPeerPolicy, peerNum)
		}
		if err := pol.Validate(); err != nil {
			return fmt.Errorf("peer %.16s: %w", peerNum, err)
		}
	}
	return nil
}

// LocalReservedForTotal computes max(LocalReservedSlots, ceil(LocalReservedFraction * totalCap))
// clamped into [0, totalCap] when totalCap > 0.
func (s *PeerPolicySet) LocalReservedForTotal(totalCap int) int {
	if s == nil {
		return 0
	}
	reserved := s.LocalReservedSlots
	if s.LocalReservedFraction > 0 && totalCap > 0 {
		raw := s.LocalReservedFraction * float64(totalCap)
		ceilVal := int(math.Ceil(raw - peerPolicyFloatEps))
		if ceilVal < 0 {
			ceilVal = 0
		}
		if ceilVal > reserved {
			reserved = ceilVal
		}
	}
	if reserved < 0 {
		reserved = 0
	}
	if totalCap > 0 && reserved > totalCap {
		reserved = totalCap
	}
	return reserved
}

// EffectiveMaxSlots computes min of non-zero(MaxSlots, max(1, floor(MaxSlotFraction * totalCap)))
// or totalCap when neither is set.
func (p PeerInboundPolicy) EffectiveMaxSlots(totalCap int) int {
	if totalCap <= 0 {
		return 0
	}
	hasAbs := p.MaxSlots > 0
	hasFrac := p.MaxSlotFraction > 0
	if !hasAbs && !hasFrac {
		return totalCap
	}
	capSlots := 0
	if hasAbs {
		capSlots = p.MaxSlots
	}
	if hasFrac {
		fracSlots := int(math.Floor(p.MaxSlotFraction*float64(totalCap) + peerPolicyFloatEps))
		if fracSlots < 1 {
			fracSlots = 1
		}
		if !hasAbs || fracSlots < capSlots {
			capSlots = fracSlots
		}
	}
	if capSlots > totalCap {
		capSlots = totalCap
	}
	if capSlots < 0 {
		return 0
	}
	return capSlots
}

func hasControlRunes(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func validateAllowedRepoEntry(entry string) error {
	if entry == "" || strings.TrimSpace(entry) != entry || len(entry) > maxPeerPolicyRepoLen || !utf8.ValidString(entry) || hasControlRunes(entry) {
		return fmt.Errorf("%w: invalid allowed_repos entry %q", ErrInvalidPeerPolicy, entry)
	}
	if repoFingerprintTokenRegex.MatchString(entry) {
		return nil
	}
	if entry == "." || entry == ".." || strings.ContainsAny(entry, `/\`) {
		return fmt.Errorf("%w: allowed_repos entry %q must be a repo fingerprint or clean basename", ErrInvalidPeerPolicy, entry)
	}
	return nil
}

// LoadPeerPoliciesFromEnv loads and validates NECTERE_COMLINK_PEER_POLICIES if set.
// When unset or empty, it returns (nil, nil) so existing single-owner behavior is unchanged.
func LoadPeerPoliciesFromEnv() (*PeerPolicySet, error) {
	rawPath := strings.TrimSpace(os.Getenv(EnvPeerPolicies))
	if rawPath == "" {
		return nil, nil
	}
	return LoadPeerPolicies(rawPath)
}

// LoadPeerPolicies loads and strictly validates a private (0600, regular, non-symlink,
// <=256 KiB) JSON PeerPolicySet file.
func LoadPeerPolicies(path string) (*PeerPolicySet, error) {
	path = strings.TrimSpace(path)
	if path == "" || strings.IndexByte(path, 0) >= 0 {
		return nil, fmt.Errorf("%w: empty or invalid policy path", ErrInvalidPeerPolicy)
	}
	linfo, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("%w: stat %q: %v", ErrInvalidPeerPolicy, path, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 || !linfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q must be a regular non-symlink file", ErrInvalidPeerPolicy, path)
	}
	if linfo.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: %q permissions %#o must be private (0600)", ErrInvalidPeerPolicy, path, linfo.Mode().Perm())
	}
	if linfo.Size() > maxPeerPolicyFileBytes {
		return nil, fmt.Errorf("%w: %q exceeds %d bytes", ErrInvalidPeerPolicy, path, maxPeerPolicyFileBytes)
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w: open %q: %v", ErrInvalidPeerPolicy, path, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%w: fstat %q: %v", ErrInvalidPeerPolicy, path, err)
	}
	if !os.SameFile(linfo, finfo) || !finfo.Mode().IsRegular() || finfo.Mode().Perm()&0o077 != 0 || finfo.Size() > maxPeerPolicyFileBytes {
		return nil, fmt.Errorf("%w: %q failed regular/private file verification", ErrInvalidPeerPolicy, path)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxPeerPolicyFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read %q: %v", ErrInvalidPeerPolicy, path, err)
	}
	if len(data) > maxPeerPolicyFileBytes {
		return nil, fmt.Errorf("%w: %q exceeds %d bytes", ErrInvalidPeerPolicy, path, maxPeerPolicyFileBytes)
	}
	return ParsePeerPolicySet(data)
}

// ParsePeerPolicySet decodes and strictly validates JSON bytes into a PeerPolicySet,
// rejecting duplicate keys, unknown fields, trailing JSON, and out-of-range fields.
func ParsePeerPolicySet(data []byte) (*PeerPolicySet, error) {
	if len(data) > maxPeerPolicyFileBytes {
		return nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrInvalidPeerPolicy, maxPeerPolicyFileBytes)
	}
	if err := checkPeerPolicyJSON(data); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var set PeerPolicySet
	if err := dec.Decode(&set); err != nil {
		return nil, fmt.Errorf("%w: decode JSON: %v", ErrInvalidPeerPolicy, err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("%w: trailing JSON content", ErrInvalidPeerPolicy)
	}
	if err := set.Validate(); err != nil {
		return nil, err
	}
	return &set, nil
}

func checkPeerPolicyJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := checkPeerPolicyJSONValue(dec, 0, false); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("%w: trailing JSON content", ErrInvalidPeerPolicy)
	}
	return nil
}

func checkPeerPolicyJSONValue(dec *json.Decoder, depth int, insidePeersMap bool) error {
	if depth > maxPeerPolicyJSONDepth {
		return fmt.Errorf("%w: JSON nesting too deep", ErrInvalidPeerPolicy)
	}
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("%w: invalid JSON: %v", ErrInvalidPeerPolicy, err)
	}
	switch tok {
	case json.Delim('{'):
		seenExact := make(map[string]bool)
		seenFold := make(map[string]bool)
		for dec.More() {
			kTok, kErr := dec.Token()
			key, ok := kTok.(string)
			if kErr != nil || !ok || key == "" || !utf8.ValidString(key) || strings.ContainsRune(key, '\uFFFD') {
				return fmt.Errorf("%w: invalid JSON object key", ErrInvalidPeerPolicy)
			}
			folded := strings.ToLower(key)
			if seenExact[key] || seenFold[folded] {
				return fmt.Errorf("%w: duplicate JSON key %q", ErrInvalidPeerPolicy, key)
			}
			seenExact[key] = true
			seenFold[folded] = true
			isPeersEntry := depth == 0 && folded == "peers"
			if err := checkPeerPolicyJSONValue(dec, depth+1, isPeersEntry); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("%w: invalid JSON object end: %v", ErrInvalidPeerPolicy, err)
		}
		return nil
	case json.Delim('['):
		for dec.More() {
			if err := checkPeerPolicyJSONValue(dec, depth+1, false); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("%w: invalid JSON array end: %v", ErrInvalidPeerPolicy, err)
		}
		return nil
	case nil:
		if depth == 0 || insidePeersMap {
			return fmt.Errorf("%w: unexpected null value", ErrInvalidPeerPolicy)
		}
		return nil
	default:
		if depth == 0 {
			return fmt.Errorf("%w: top-level JSON must be an object", ErrInvalidPeerPolicy)
		}
		if s, ok := tok.(string); ok {
			if !utf8.ValidString(s) || strings.ContainsRune(s, '\uFFFD') {
				return fmt.Errorf("%w: invalid UTF-8 string", ErrInvalidPeerPolicy)
			}
		}
		return nil
	}
}

func allowCrossOwnerDispatchFromEnv() bool {
	return strings.TrimSpace(os.Getenv(EnvAllowCrossOwnerDispatch)) == "1"
}

// clampInboundPermissionPolicyWithPeer enforces min(requested, hostCeiling, peerMaxPolicy)
// across "strict" < "bounded_research" < "yolo", preserving read-only/verifier ceilings.
func clampInboundPermissionPolicyWithPeer(requested, hostPolicy, peerMaxPolicy string, readOnly, isVerifier bool) string {
	effectivePolicy := clampInboundPermissionPolicy(requested, hostPolicy, readOnly, isVerifier)
	peerMax := strings.TrimSpace(peerMaxPolicy)
	if peerMax == "" {
		return effectivePolicy
	}
	effRank := permissionPolicyRank(effectivePolicy, 0)
	peerRank := permissionPolicyRank(peerMax, 0)
	if peerRank < effRank {
		effRank = peerRank
	}
	if (readOnly || isVerifier) && effRank > 1 {
		effRank = 1
	}
	return permissionPolicyFromRank(effRank)
}

// ApplyPeerPolicyToCapacity projects baseCap for a specific peer according to policySet,
// live per-peer and cross-owner active counts, and cross-owner opt-in state.
func ApplyPeerPolicyToCapacity(
	policySet *PeerPolicySet,
	peerNum string,
	allowCrossOwner bool,
	totalCap int,
	peerActive int,
	crossOwnerActive int,
	baseCap HostCapacity,
) HostCapacity {
	out := cloneHostCapacity(baseCap)
	if policySet == nil {
		return out
	}
	pol, ok := policySet.Peers[strings.TrimSpace(peerNum)]
	if !ok {
		return out
	}
	if totalCap <= 0 {
		totalCap = out.InboundMax
		if out.MaxLocalWorkers > totalCap {
			totalCap = out.MaxLocalWorkers
		}
	}
	if peerActive < 0 {
		peerActive = 0
	}
	if crossOwnerActive < 0 {
		crossOwnerActive = 0
	}

	peerCap := pol.EffectiveMaxSlots(totalCap)
	localReserved := policySet.LocalReservedForTotal(totalCap)

	effectiveCap := peerCap
	if pol.CrossOwner {
		crossCap := totalCap - localReserved
		if crossCap < 0 {
			crossCap = 0
		}
		if crossCap < effectiveCap {
			effectiveCap = crossCap
		}
	}

	if out.MaxLocalWorkers <= 0 || effectiveCap < out.MaxLocalWorkers {
		out.MaxLocalWorkers = effectiveCap
	}
	if out.InboundMax <= 0 || effectiveCap < out.InboundMax {
		out.InboundMax = effectiveCap
	}
	out.InboundActive = peerActive

	if pol.CrossOwner && !allowCrossOwner {
		out.FreeSlots = 0
		out.AcceptsSelf = false
		out.SupportsColdRepoBootstrap = false
		return out
	}

	free := out.FreeSlots
	peerAvail := peerCap - peerActive
	if peerAvail < 0 {
		peerAvail = 0
	}
	if peerAvail < free {
		free = peerAvail
	}
	if pol.CrossOwner {
		headroom := totalCap - localReserved - crossOwnerActive
		if headroom < 0 {
			headroom = 0
		}
		if headroom < free {
			free = headroom
		}
	}
	if free < 0 {
		free = 0
	}
	out.FreeSlots = free
	return out
}

func (h *InboundDaemonHandler) crossOwnerDispatchAllowed() bool {
	if h != nil && h.allowCrossOwner != nil {
		return *h.allowCrossOwner
	}
	return allowCrossOwnerDispatchFromEnv()
}

// PeerPolicy returns the configured PeerInboundPolicy for peerNum, if any.
func (h *InboundDaemonHandler) PeerPolicy(peerNum string) (PeerInboundPolicy, bool) {
	if h == nil || h.peerPolicies == nil {
		return PeerInboundPolicy{}, false
	}
	pol, ok := h.peerPolicies.Peers[strings.TrimSpace(peerNum)]
	if !ok {
		return PeerInboundPolicy{}, false
	}
	return pol.Clone(), true
}

// PeerActiveCount returns the current number of active inbound executions for peerNum.
func (h *InboundDaemonHandler) PeerActiveCount(peerNum string) int {
	if h == nil {
		return 0
	}
	h.peerSlotMu.Lock()
	n := h.peerActive[strings.TrimSpace(peerNum)]
	h.peerSlotMu.Unlock()
	return n
}

// CrossOwnerActiveCount returns the total number of active cross-owner inbound executions.
func (h *InboundDaemonHandler) CrossOwnerActiveCount() int {
	if h == nil {
		return 0
	}
	h.peerSlotMu.Lock()
	n := h.crossOwnerActive
	h.peerSlotMu.Unlock()
	return n
}

func (h *InboundDaemonHandler) totalPeerActive() int {
	if h == nil {
		return 0
	}
	h.peerSlotMu.Lock()
	total := 0
	for _, n := range h.peerActive {
		total += n
	}
	h.peerSlotMu.Unlock()
	return total
}

func (h *InboundDaemonHandler) peerMaxPolicy(peerNum string) string {
	pol, ok := h.PeerPolicy(peerNum)
	if !ok {
		return ""
	}
	return pol.MaxPolicy
}

// CapacityForPeer returns baseCap projected for peerNum under this handler's
// PeerPolicySet and live per-peer / cross-owner active execution counts.
func (h *InboundDaemonHandler) CapacityForPeer(peerNum string, baseCap HostCapacity) HostCapacity {
	if h == nil || h.peerPolicies == nil {
		return cloneHostCapacity(baseCap)
	}
	peerNum = strings.TrimSpace(peerNum)
	allowCross := h.crossOwnerDispatchAllowed()
	totalCap := cap(h.execSem)
	h.peerSlotMu.Lock()
	peerAct := h.peerActive[peerNum]
	crossAct := h.crossOwnerActive
	h.peerSlotMu.Unlock()
	return ApplyPeerPolicyToCapacity(h.peerPolicies, peerNum, allowCross, totalCap, peerAct, crossAct, baseCap)
}

func (h *InboundDaemonHandler) checkInboundPolicyPreflight(
	ctx context.Context,
	peerNum, swarmID, taskName, opRepoFP string,
	codeSync *CodeSyncSpec,
	codeSyncs []CodeSyncSpec,
	workspaceURIs []string,
	explicitRepoDir string,
	isChildSwarm bool,
) error {
	pol, ok := h.PeerPolicy(peerNum)
	if !ok {
		return nil
	}
	if pol.CrossOwner && !h.crossOwnerDispatchAllowed() {
		return fmt.Errorf("%w: peer %.16s", ErrCrossOwnerDispatchDisabled, peerNum)
	}
	if isChildSwarm && !pol.ChildSwarmsAllowed() {
		return fmt.Errorf("%w: peer %.16s", ErrPeerChildSwarmsDisabled, peerNum)
	}
	if len(pol.AllowedRepos) > 0 {
		if err := h.checkPeerAllowedRepos(ctx, peerNum, pol.AllowedRepos, swarmID, taskName, opRepoFP, codeSync, codeSyncs, workspaceURIs, explicitRepoDir); err != nil {
			return err
		}
	}
	return nil
}

// checkColdBootstrapAllowed validates peer policy before advertising repo_missing
// or initializing a new managed repository cache entry for repoFP. Unlike local
// checkouts, cold bootstrap never authorizes a new store from a sender-supplied
// URI basename or mount name: when allowed_repos is populated (or the peer is
// cross_owner), an exact canonical fingerprint match is required.
func (h *InboundDaemonHandler) checkColdBootstrapAllowed(peerNum, repoFP string) error {
	if err := ValidateRepoFingerprint(repoFP); err != nil {
		return err
	}
	pol, ok := h.PeerPolicy(peerNum)
	if !ok {
		return nil
	}
	if pol.CrossOwner && !h.crossOwnerDispatchAllowed() {
		return fmt.Errorf("%w: peer %.16s", ErrCrossOwnerDispatchDisabled, peerNum)
	}
	if pol.CrossOwner && len(pol.AllowedRepos) == 0 {
		return fmt.Errorf("%w: cross-owner peer %.16s requires explicit allowed_repos fingerprint for cold bootstrap", ErrPeerRepoNotAllowed, peerNum)
	}
	if len(pol.AllowedRepos) > 0 {
		prefixed := "nectere-repo-fp/v1:" + repoFP
		for _, entry := range pol.AllowedRepos {
			if entry == repoFP || entry == prefixed {
				return nil
			}
		}
		return fmt.Errorf("%w: peer %.16s repo fingerprint %s not in allowed_repos for cold bootstrap", ErrPeerRepoNotAllowed, peerNum, repoFP)
	}
	return nil
}

func (h *InboundDaemonHandler) checkPeerAllowedRepos(
	ctx context.Context,
	peerNum string,
	allowedRepos []string,
	swarmID, taskName, opRepoFP string,
	codeSync *CodeSyncSpec,
	codeSyncs []CodeSyncSpec,
	workspaceURIs []string,
	explicitRepoDir string,
) error {
	allowedSet := make(map[string]struct{}, len(allowedRepos))
	for _, entry := range allowedRepos {
		allowedSet[entry] = struct{}{}
	}
	matchToken := func(fp, dirOrURI string) bool {
		fp = strings.TrimSpace(fp)
		if fp != "" {
			if _, ok := allowedSet[fp]; ok {
				return true
			}
		}
		if base := safeURIPathBasename(dirOrURI); base != "" {
			if _, ok := allowedSet[base]; ok {
				return true
			}
		}
		return false
	}

	if ctx == nil {
		ctx = context.Background()
	}
	matchedSignal := false

	opRepoFP = strings.TrimSpace(opRepoFP)
	if opRepoFP != "" {
		dir, fp := h.resolveInboundRepoForSpec(ctx, swarmID, taskName, &CodeSyncSpec{RepoFingerprint: opRepoFP}, workspaceURIs, false)
		if dir != "" {
			if !matchToken(fp, dir) {
				return fmt.Errorf("%w: peer %.16s repo %q (%s) not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(dir), fp)
			}
		} else if !matchToken(opRepoFP, "") {
			return fmt.Errorf("%w: peer %.16s repo fingerprint %s not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, opRepoFP)
		}
		matchedSignal = true
	}

	specs := collectInboundTaskCodeSyncSpecs(remoteOpMessage{CodeSync: codeSync, CodeSyncs: codeSyncs})
	for i := range specs {
		spec := specs[i]
		specFP := strings.TrimSpace(spec.RepoFingerprint)
		if (spec.Mode == "" || spec.Mode == CodeSyncModeNone) && specFP == "" {
			continue
		}
		dir, fp := h.resolveInboundRepoForSpec(ctx, swarmID, taskName, &spec, workspaceURIs, false)
		if dir != "" {
			if specFP != "" && fp != "" && specFP != fp {
				return fmt.Errorf("%w: peer %.16s repo fingerprint mismatch (%s != %s)", ErrPeerRepoNotAllowed, peerNum, fp, specFP)
			}
			if !matchToken(fp, dir) {
				return fmt.Errorf("%w: peer %.16s repo %q (%s) not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(dir), fp)
			}
			matchedSignal = true
			continue
		}
		if specFP != "" {
			if matchToken(specFP, "") {
				matchedSignal = true
				continue
			}
			// If the repo isn't locally resolvable (e.g. unit test without .git on disk),
			// require every provided workspace URI basename to match allowed_repos.
			if len(workspaceURIs) == 0 {
				return fmt.Errorf("%w: peer %.16s repo fingerprint %s not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, specFP)
			}
			for _, u := range workspaceURIs {
				if !matchToken("", u) {
					return fmt.Errorf("%w: peer %.16s repo %q (%s) not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(u), specFP)
				}
			}
			matchedSignal = true
		}
	}

	if explicitRepoDir = strings.TrimSpace(explicitRepoDir); explicitRepoDir != "" {
		dir, fp := resolveLocalGitRepoDir(ctx, explicitRepoDir)
		if dir != "" {
			if !matchToken(fp, dir) {
				return fmt.Errorf("%w: peer %.16s repo %q (%s) not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(dir), fp)
			}
		} else if !matchToken("", explicitRepoDir) {
			return fmt.Errorf("%w: peer %.16s repo %q not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(explicitRepoDir))
		}
		matchedSignal = true
	}

	for _, u := range workspaceURIs {
		dir, fp := resolveLocalGitRepoDir(ctx, u)
		if dir != "" {
			if !matchToken(fp, dir) {
				return fmt.Errorf("%w: peer %.16s workspace repo %q (%s) not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(dir), fp)
			}
			continue
		}
		if !matchedSignal {
			if !matchToken("", u) {
				return fmt.Errorf("%w: peer %.16s workspace repo %q not in allowed_repos", ErrPeerRepoNotAllowed, peerNum, safeURIPathBasename(u))
			}
		}
	}
	if !matchedSignal && len(workspaceURIs) > 0 {
		matchedSignal = true
	}
	if !matchedSignal {
		return fmt.Errorf("%w: peer %.16s dispatch missing allowed repository identifier", ErrPeerRepoNotAllowed, peerNum)
	}
	return nil
}

func (h *InboundDaemonHandler) acquirePeerExecutionSlot(peerNum string) (func(), error) {
	if h == nil {
		return func() {}, nil
	}
	peerNum = strings.TrimSpace(peerNum)
	pol, hasPolicy := h.PeerPolicy(peerNum)
	totalCap := cap(h.execSem)
	allowCross := h.crossOwnerDispatchAllowed()

	if hasPolicy && pol.CrossOwner && !allowCross {
		return nil, fmt.Errorf("%w: peer %.16s", ErrCrossOwnerDispatchDisabled, peerNum)
	}

	h.peerSlotMu.Lock()
	if hasPolicy {
		peerCap := pol.EffectiveMaxSlots(totalCap)
		curPeer := h.peerActive[peerNum]
		if curPeer >= peerCap {
			h.peerSlotMu.Unlock()
			h.emitPeerBackpressureAsync(peerNum, curPeer)
			return nil, fmt.Errorf("%w: peer %.16s active=%d cap=%d", ErrPeerQuotaExceeded, peerNum, curPeer, peerCap)
		}
		if pol.CrossOwner {
			localReserved := h.peerPolicies.LocalReservedForTotal(totalCap)
			crossMax := totalCap - localReserved
			if crossMax < 0 {
				crossMax = 0
			}
			if h.crossOwnerActive >= crossMax {
				curCross := h.crossOwnerActive
				h.peerSlotMu.Unlock()
				h.emitPeerBackpressureAsync(peerNum, curPeer)
				return nil, fmt.Errorf("%w: cross-owner active=%d cap=%d (local_reserved=%d total=%d)", ErrPeerQuotaExceeded, curCross, crossMax, localReserved, totalCap)
			}
		}
	}
	if h.peerActive == nil {
		h.peerActive = make(map[string]int)
	}
	h.peerActive[peerNum]++
	isCross := hasPolicy && pol.CrossOwner
	if isCross {
		h.crossOwnerActive++
	}
	h.peerSlotMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			h.peerSlotMu.Lock()
			if h.peerActive[peerNum] <= 1 {
				delete(h.peerActive, peerNum)
			} else {
				h.peerActive[peerNum]--
			}
			if isCross && h.crossOwnerActive > 0 {
				h.crossOwnerActive--
			}
			h.peerSlotMu.Unlock()
		})
	}, nil
}

func (h *InboundDaemonHandler) emitPeerBackpressureAsync(peerNum string, queueDepth int) {
	if h == nil || h.fed == nil || strings.TrimSpace(peerNum) == "" {
		return
	}
	snap, ok := h.fed.CircuitInfo(peerNum)
	if !ok || snap.State != CircuitOnline || snap.CallID == "" {
		return
	}
	protoVer := snap.ProtoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	h.launchAsync(func(parentCtx context.Context) {
		ctx, cancel := context.WithTimeout(parentCtx, 500*time.Millisecond)
		defer cancel()
		if err := h.fed.SendRawOp(ctx, peerNum, remoteOpMessage{
			NectereOp:    OpBackpressure,
			ProtoVersion: protoVer,
			MsgID:        newMsgID(),
			QueueDepth:   queueDepth,
			Dropped:      1,
		}); err != nil && !h.isClosing() {
			log.Printf("[comlinkbridge/peer_policy] backpressure send to %.16s failed: %v", peerNum, err)
		}
	})
}
