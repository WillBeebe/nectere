package experience

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	protocolFileSuffix = ".protocol.json"
	// emptyCatalogSHA256 is SHA-256("[]"); an empty catalog is never a valid frozen cohort.
	emptyCatalogSHA256 = "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
)

// StarterBlendSpec freezes every Starter Memoria blending parameter that
// influences ForecastWithStarterAt so both arms of an experiment evaluate the
// exact same forecast inputs even if live daemon configuration changes.
type StarterBlendSpec struct {
	PriorWeight             float64 `json:"prior_weight"`
	MaxAgeSeconds           int64   `json:"max_age_seconds"`
	ShiftTVThreshold        float64 `json:"shift_tv_threshold"`
	ShiftKLThreshold        float64 `json:"shift_kl_threshold"`
	ShiftDecayRate          float64 `json:"shift_decay_rate"`
	ShiftConfidenceHalfLife float64 `json:"shift_confidence_half_life"`
	TieEpsilon              float64 `json:"tie_epsilon"`
	DisableShiftDecay       bool    `json:"disable_shift_decay,omitempty"`
}

func finitePositive(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

// DefaultStarterBlendSpec returns the normalized default StarterBlendSpec.
func DefaultStarterBlendSpec() StarterBlendSpec {
	return NormalizeStarterBlend(startermemoria.DefaultBlendConfig(), false)
}

// NormalizeStarterBlend resolves zero/invalid blend parameters to the exact
// defaults applied by startermemoria's Fari normalization, clamping MaxAge so
// an experiment can never weaken startermemoria.DefaultMaxAge.
func NormalizeStarterBlend(in startermemoria.BlendConfig, disableShiftDecay bool) StarterBlendSpec {
	def := startermemoria.DefaultBlendConfig()
	maxDefaultSec := int64(startermemoria.DefaultMaxAge / time.Second)
	maxAgeSec := maxDefaultSec
	if in.MaxAge > 0 {
		if sec := int64(in.MaxAge / time.Second); sec > 0 && in.MaxAge <= startermemoria.DefaultMaxAge {
			maxAgeSec = sec
		}
	}
	pick := func(v, fallback float64) float64 {
		if finitePositive(v) {
			return v
		}
		return fallback
	}
	return StarterBlendSpec{
		PriorWeight:             startermemoria.ClampPriorWeight(in.PriorWeight),
		MaxAgeSeconds:           maxAgeSec,
		ShiftTVThreshold:        pick(in.ShiftTVThreshold, def.ShiftTVThreshold),
		ShiftKLThreshold:        pick(in.ShiftKLThreshold, def.ShiftKLThreshold),
		ShiftDecayRate:          pick(in.ShiftDecayRate, def.ShiftDecayRate),
		ShiftConfidenceHalfLife: pick(in.ShiftConfidenceHalfLife, def.ShiftConfidenceHalfLife),
		TieEpsilon:              pick(in.TieEpsilon, def.TieEpsilon),
		DisableShiftDecay:       disableShiftDecay,
	}
}

// Validate checks that every frozen blend parameter is finite and within bounds.
func (b StarterBlendSpec) Validate() error {
	maxDefaultSec := int64(startermemoria.DefaultMaxAge / time.Second)
	if !finitePositive(b.PriorWeight) || b.PriorWeight < startermemoria.MinPriorWeight || b.PriorWeight > startermemoria.MaxPriorWeight {
		return errors.New("experience: invalid frozen starter prior weight")
	}
	if b.MaxAgeSeconds <= 0 || b.MaxAgeSeconds > maxDefaultSec {
		return errors.New("experience: invalid frozen starter max age")
	}
	if !finitePositive(b.ShiftTVThreshold) || !finitePositive(b.ShiftKLThreshold) ||
		!finitePositive(b.ShiftDecayRate) || !finitePositive(b.ShiftConfidenceHalfLife) ||
		!finitePositive(b.TieEpsilon) {
		return errors.New("experience: invalid frozen starter blend threshold")
	}
	return nil
}

// ToBlendConfig constructs a startermemoria.BlendConfig from the frozen spec,
// attaching only the caller-supplied trust anchor for verification.
func (b StarterBlendSpec) ToBlendConfig(trust startermemoria.TrustAnchor) startermemoria.BlendConfig {
	return startermemoria.BlendConfig{
		Trust:                   trust,
		PriorWeight:             b.PriorWeight,
		MaxAge:                  time.Duration(b.MaxAgeSeconds) * time.Second,
		ShiftTVThreshold:        b.ShiftTVThreshold,
		ShiftKLThreshold:        b.ShiftKLThreshold,
		ShiftDecayRate:          b.ShiftDecayRate,
		ShiftConfidenceHalfLife: b.ShiftConfidenceHalfLife,
		TieEpsilon:              b.TieEpsilon,
	}
}

// IsUnknownCohort reports whether a binary or host cohort identifier is empty
// or a placeholder that must not be frozen into an immutable protocol.
func IsUnknownCohort(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "unknown", "dev", "devel", "(devel)", "none":
		return true
	default:
		return false
	}
}

// ValidateDurationUpProtocolID verifies that id is a safe, explicit protocol
// revision identifier scoped under DurationUpTrialPrefix (never aliasing legacy
// TrialID or ledger files).
func ValidateDurationUpProtocolID(id string) error {
	if err := validTrialID(id); err != nil {
		return err
	}
	if id == TrialID {
		return errors.New("experience: protocol ledger cannot alias legacy trial")
	}
	if !strings.HasPrefix(id, DurationUpTrialPrefix) || len(id) == len(DurationUpTrialPrefix) {
		return fmt.Errorf("experience: protocol id %q must start with %q", id, DurationUpTrialPrefix)
	}
	return nil
}

// ProtocolSpec freezes every configuration parameter required before enrolling
// any root in an isolated duration-up trial revision.
type ProtocolSpec struct {
	ProtocolID           string            `json:"protocol_id"`
	PolicyDigest         string            `json:"policy_digest"`
	BinaryCohort         string            `json:"binary_cohort"`
	HostCohort           string            `json:"host_cohort"`
	ModelCatalogDigest   string            `json:"model_catalog_digest"`
	LocalRoomSHA256      string            `json:"local_room_sha256"`
	StarterMode          string            `json:"starter_mode"`
	StarterBundleSHA256  string            `json:"starter_bundle_sha256,omitempty"`
	StarterPayloadSHA256 string            `json:"starter_payload_sha256,omitempty"`
	StarterDisabled      bool              `json:"starter_disabled,omitempty"`
	StarterCreatedAtUnix int64             `json:"starter_created_at_unix,omitempty"`
	StarterExpiresAtUnix int64             `json:"starter_expires_at_unix,omitempty"`
	StarterBlend         *StarterBlendSpec `json:"starter_blend,omitempty"`
	ExperimentSeed       string            `json:"experiment_seed"`
	HorizonSeconds       int               `json:"horizon_seconds"`
	TargetSampleSize     int               `json:"target_sample_size"`
	RolloutScope         string            `json:"rollout_scope"`
	Digest               string            `json:"digest"`
}

// ProtocolState records the frozen ProtocolSpec and whether new root
// enrollments remain open or have stopped fail-closed.
type ProtocolState struct {
	Protocol      ProtocolSpec `json:"protocol"`
	FrozenAtUnix  int64        `json:"frozen_at_unix"`
	Stopped       bool         `json:"stopped,omitempty"`
	StoppedAtUnix int64        `json:"stopped_at_unix,omitempty"`
	StopReason    string       `json:"stop_reason,omitempty"`
}

func validStarterMode(mode string) bool {
	return mode == "active" || mode == "shadow" || mode == "off"
}

// Validate verifies required structural fields on ProtocolSpec.
func (p ProtocolSpec) Validate() error {
	if err := ValidateDurationUpProtocolID(p.ProtocolID); err != nil {
		return err
	}
	if IsUnknownCohort(p.BinaryCohort) {
		return errors.New("experience: binary cohort is required and cannot be unknown")
	}
	if IsUnknownCohort(p.HostCohort) {
		return errors.New("experience: host cohort is required and cannot be unknown")
	}
	if strings.TrimSpace(p.PolicyDigest) == "" ||
		strings.TrimSpace(p.ModelCatalogDigest) == "" ||
		strings.TrimSpace(p.ExperimentSeed) == "" ||
		strings.TrimSpace(p.RolloutScope) == "" {
		return errors.New("experience: incomplete protocol specification")
	}
	if strings.EqualFold(strings.TrimSpace(p.ModelCatalogDigest), emptyCatalogSHA256) {
		return errors.New("experience: empty model catalog digest is invalid")
	}
	if p.LocalRoomSHA256 != "" && !isLowerHex64(p.LocalRoomSHA256) {
		return errors.New("experience: invalid local room digest")
	}
	if !validStarterMode(p.StarterMode) {
		return errors.New("experience: invalid starter mode (expected active, shadow, or off)")
	}
	if p.StarterDisabled != (p.StarterMode == "off") {
		return errors.New("experience: starter_disabled disagrees with starter_mode")
	}
	if p.StarterDisabled {
		if p.StarterBundleSHA256 != "" || p.StarterPayloadSHA256 != "" {
			return errors.New("experience: starter digests must be empty when starter is off")
		}
		if p.StarterBlend != nil {
			if err := p.StarterBlend.Validate(); err != nil {
				return err
			}
		}
	} else {
		if p.StarterBundleSHA256 == "" {
			return errors.New("experience: starter bundle digest required when starter enabled")
		}
		if p.StarterBlend == nil {
			return errors.New("experience: starter blend parameters required when starter enabled")
		}
		if err := p.StarterBlend.Validate(); err != nil {
			return err
		}
	}
	if p.HorizonSeconds <= 0 || p.TargetSampleSize <= 0 {
		return errors.New("experience: invalid protocol horizon or sample size")
	}
	return nil
}

// CanonicalDigest returns the SHA-256 hex digest over all immutable fields of p.
func (p ProtocolSpec) CanonicalDigest() string {
	canon := p
	canon.Digest = ""
	raw, _ := json.Marshal(canon)
	return digest(raw)
}

func starterFreshnessReason(b *startermemoria.StarterBundle, nowUnix int64, maxAge time.Duration) string {
	if b == nil {
		return "starter_unavailable"
	}
	if nowUnix <= 0 {
		return "starter_stale"
	}
	if maxAge <= 0 || maxAge > startermemoria.DefaultMaxAge {
		maxAge = startermemoria.DefaultMaxAge
	}
	if b.IsFresh(nowUnix, maxAge) && b.IsFresh(nowUnix, startermemoria.DefaultMaxAge) {
		return ""
	}
	if b.CreatedAtUnix > 0 && b.ExpiresAtUnix > b.CreatedAtUnix && nowUnix >= b.ExpiresAtUnix {
		return "starter_expired"
	}
	return "starter_stale"
}

func (p ProtocolSpec) effectiveMaxAge() time.Duration {
	if p.StarterBlend != nil && p.StarterBlend.MaxAgeSeconds > 0 {
		d := time.Duration(p.StarterBlend.MaxAgeSeconds) * time.Second
		if d <= startermemoria.DefaultMaxAge {
			return d
		}
	}
	return startermemoria.DefaultMaxAge
}

// CurrentVersion returns the store's currently published local Memoria room digest
// (or empty string before the first publication batch).
func (s *Store) CurrentVersion() (string, error) {
	if s == nil || s.dir == "" {
		return "", errors.New("experience: missing store directory")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	l, err := s.load()
	if err != nil {
		return "", err
	}
	return l.Version, nil
}

func (s *Store) protocolPath(protocolID string) string {
	return filepath.Join(s.dir, protocolID+protocolFileSuffix)
}

func (s *Store) listProtocolIDsLocked() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), protocolFileSuffix) {
			continue
		}
		ids = append(ids, strings.TrimSuffix(ent.Name(), protocolFileSuffix))
	}
	sort.Strings(ids)
	return ids, nil
}

func (s *Store) readProtocolStateLocked(protocolID string) (*ProtocolState, error) {
	if err := validTrialID(protocolID); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(s.protocolPath(protocolID))
	if err != nil {
		return nil, err
	}
	var st ProtocolState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, errors.New("experience: invalid trial protocol state")
	}
	if st.Protocol.ProtocolID != protocolID || st.Protocol.Digest == "" || st.Protocol.Digest != st.Protocol.CanonicalDigest() {
		return nil, errors.New("experience: corrupted trial protocol digest")
	}
	if err := st.Protocol.Validate(); err != nil {
		return nil, fmt.Errorf("experience: invalid persisted trial protocol: %w", err)
	}
	return &st, nil
}

// ReadProtocol loads and verifies the persisted ProtocolState for protocolID.
func (s *Store) ReadProtocol(protocolID string) (ProtocolState, error) {
	if s == nil || s.dir == "" {
		return ProtocolState{}, errors.New("experience: missing store directory")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.readProtocolStateLocked(protocolID)
	if err != nil {
		return ProtocolState{}, err
	}
	return *st, nil
}

func (s *Store) saveProtocolStateLocked(st ProtocolState) error {
	if st.Protocol.Digest == "" {
		st.Protocol.Digest = st.Protocol.CanonicalDigest()
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return writeFile(s.protocolPath(st.Protocol.ProtocolID), raw)
}

func (s *Store) checkNoOverlappingActiveProtocolLocked(protocolID string) error {
	ids, err := s.listProtocolIDsLocked()
	if err != nil {
		return err
	}
	for _, otherID := range ids {
		if otherID == protocolID {
			continue
		}
		other, err := s.readProtocolStateLocked(otherID)
		if err != nil {
			return fmt.Errorf("experience: unreadable protocol %s blocks overlapping enrollment: %w", otherID, err)
		}
		if !other.Stopped {
			return fmt.Errorf("experience: overlapping active protocol %q already running", otherID)
		}
	}
	return nil
}

func (s *Store) lookupRootProtocolLocked(root string) (string, string, error) {
	if root == "" {
		return "", "", nil
	}
	ids, err := s.listProtocolIDsLocked()
	if err != nil {
		return "", "", err
	}
	id := digest([]byte(root))
	var foundID, foundArm string
	for _, pid := range ids {
		if pid == TrialID {
			continue
		}
		rows, rErr := s.trialRowsForTrial(pid)
		if rErr != nil {
			return "", "", fmt.Errorf("experience: cannot inspect protocol ledger %q: %w", pid, rErr)
		}
		for _, r := range rows {
			if r.Key != id {
				continue
			}
			if foundID != "" && foundID != pid {
				return "", "", fmt.Errorf("experience: root enrolled in multiple protocols (%q and %q)", foundID, pid)
			}
			foundID = pid
			foundArm = r.Arm
		}
	}
	return foundID, foundArm, nil
}

// LookupRootProtocol searches all protocol ledgers (never legacy TrialID) for
// an existing enrollment of root so restored roots and children rejoin and
// record against their original protocol revision even after an explicit stop
// and transition to a newer revision.
func (s *Store) LookupRootProtocol(root string) (protocolID, arm string, err error) {
	if s == nil || s.dir == "" {
		return "", "", errors.New("experience: missing store directory")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookupRootProtocolLocked(root)
}

func loadFrozenProtocolModelLocked(dir string, spec ProtocolSpec, opts StarterOptions, now time.Time) (*Model, DualPin, error) {
	frozenOpts := StarterOptions{
		Bundle:     opts.Bundle,
		BundleJSON: opts.BundleJSON,
		Env:        opts.Env,
		Now:        now,
	}
	if spec.StarterDisabled {
		frozenOpts.DisableStarter = true
	} else {
		frozenOpts.DisableStarter = false
		frozenOpts.ExpectedStarterDigest = spec.StarterBundleSHA256
		frozenOpts.expectedPayloadDigest = spec.StarterPayloadSHA256
		if spec.StarterBlend != nil {
			frozenOpts.Blend = spec.StarterBlend.ToBlendConfig(opts.Blend.Trust)
			frozenOpts.DisableShiftDecay = spec.StarterBlend.DisableShiftDecay
		} else {
			frozenOpts.Blend.Trust = opts.Blend.Trust
		}
	}
	m, err := LoadWithStarter(dir, spec.LocalRoomSHA256, frozenOpts)
	if err != nil {
		return nil, DualPin{}, err
	}
	dp := m.DualPin()
	if dp.LocalRoomSHA256 != spec.LocalRoomSHA256 {
		return nil, DualPin{}, errors.New("experience: frozen local pin mismatch")
	}
	if !spec.StarterDisabled {
		if !m.HasStarter() || m.starter == nil || dp.StarterPinnedAbstainReason != "" || dp.StarterBundleSHA256 != spec.StarterBundleSHA256 {
			reason := dp.StarterPinnedAbstainReason
			if reason == "" {
				reason = "starter_unavailable"
			}
			return nil, DualPin{}, fmt.Errorf("experience: frozen starter unavailable (%s)", reason)
		}
	}
	return m, dp, nil
}

// EnsureProtocol persists an immutable ProtocolSpec on first use and validates
// ongoing binary/host cohort, catalog, policy, starter mode/blend/freshness,
// and frozen model integrity. On any unavailability, staleness/expiration, or
// drift after initial freeze, enrollment stops permanently without silent
// repinning while preserving enrolled roots.
func (s *Store) EnsureProtocol(spec ProtocolSpec, starterOpts StarterOptions, now time.Time) (ProtocolState, *Model, DualPin, error) {
	if s == nil || s.dir == "" {
		return ProtocolState{}, nil, DualPin{}, errors.New("experience: missing store directory")
	}
	if err := spec.Validate(); err != nil {
		return ProtocolState{}, nil, DualPin{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.UTC().Unix()

	var liveBlend StarterBlendSpec
	if !spec.StarterDisabled {
		liveBlend = NormalizeStarterBlend(starterOpts.Blend, starterOpts.DisableShiftDecay)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkNoOverlappingActiveProtocolLocked(spec.ProtocolID); err != nil {
		return ProtocolState{}, nil, DualPin{}, err
	}

	existing, err := s.readProtocolStateLocked(spec.ProtocolID)
	if errors.Is(err, os.ErrNotExist) {
		if !spec.StarterDisabled {
			if starterOpts.DisableStarter {
				return ProtocolState{}, nil, DualPin{}, errors.New("experience: starter options disabled while protocol expects starter")
			}
			if *spec.StarterBlend != liveBlend {
				return ProtocolState{}, nil, DualPin{}, errors.New("experience: starter blend spec does not match starter options")
			}
		}
		m, dp, mErr := loadFrozenProtocolModelLocked(s.dir, spec, starterOpts, now)
		if mErr != nil {
			return ProtocolState{}, nil, DualPin{}, mErr
		}
		if !spec.StarterDisabled {
			if spec.StarterCreatedAtUnix > 0 && spec.StarterCreatedAtUnix != m.starter.CreatedAtUnix {
				return ProtocolState{}, nil, DualPin{}, errors.New("experience: starter created_at mismatch before enrollment")
			}
			if spec.StarterExpiresAtUnix > 0 && spec.StarterExpiresAtUnix != m.starter.ExpiresAtUnix {
				return ProtocolState{}, nil, DualPin{}, errors.New("experience: starter expires_at mismatch before enrollment")
			}
			if reason := starterFreshnessReason(m.starter, nowUnix, spec.effectiveMaxAge()); reason != "" {
				return ProtocolState{}, nil, DualPin{}, fmt.Errorf("experience: starter bundle %s before enrollment", reason)
			}
			spec.StarterCreatedAtUnix = m.starter.CreatedAtUnix
			spec.StarterExpiresAtUnix = m.starter.ExpiresAtUnix
			if spec.StarterPayloadSHA256 == "" {
				spec.StarterPayloadSHA256 = m.starter.BundleSHA256
			}
		}
		spec.Digest = spec.CanonicalDigest()
		st := ProtocolState{
			Protocol:     spec,
			FrozenAtUnix: nowUnix,
		}
		if err := s.saveProtocolStateLocked(st); err != nil {
			return ProtocolState{}, nil, DualPin{}, err
		}
		return st, m, dp, nil
	}
	if err != nil {
		return ProtocolState{Stopped: true, StopReason: "corrupt_protocol"}, nil, DualPin{}, err
	}

	st := *existing
	stopNow := func(reason string) (ProtocolState, *Model, DualPin, error) {
		if !st.Stopped {
			st.Stopped = true
			st.StoppedAtUnix = nowUnix
			st.StopReason = reason
			_ = s.saveProtocolStateLocked(st)
		}
		return st, nil, DualPin{}, nil
	}

	if st.Stopped {
		m, dp, _ := loadFrozenProtocolModelLocked(s.dir, st.Protocol, starterOpts, now)
		return st, m, dp, nil
	}

	// Drift checks against the frozen protocol. Ordinary local publications may
	// advance spec.LocalRoomSHA256; the frozen experiment keeps using
	// st.Protocol.LocalRoomSHA256 unless that snapshot becomes unavailable.
	switch {
	case spec.BinaryCohort != st.Protocol.BinaryCohort:
		return stopNow("binary_cohort_changed")
	case spec.HostCohort != st.Protocol.HostCohort:
		return stopNow("host_cohort_changed")
	case spec.ModelCatalogDigest != st.Protocol.ModelCatalogDigest:
		return stopNow("model_catalog_changed")
	case spec.StarterDisabled != st.Protocol.StarterDisabled ||
		spec.StarterBundleSHA256 != st.Protocol.StarterBundleSHA256 ||
		(spec.StarterPayloadSHA256 != "" && st.Protocol.StarterPayloadSHA256 != "" && spec.StarterPayloadSHA256 != st.Protocol.StarterPayloadSHA256):
		return stopNow("starter_changed")
	case spec.StarterMode != st.Protocol.StarterMode:
		return stopNow("starter_mode_changed")
	case !st.Protocol.StarterDisabled && (spec.StarterBlend == nil || st.Protocol.StarterBlend == nil || *spec.StarterBlend != *st.Protocol.StarterBlend || liveBlend != *st.Protocol.StarterBlend):
		return stopNow("starter_blend_changed")
	case spec.PolicyDigest != st.Protocol.PolicyDigest:
		return stopNow("policy_changed")
	case spec.ExperimentSeed != st.Protocol.ExperimentSeed ||
		spec.HorizonSeconds != st.Protocol.HorizonSeconds ||
		spec.TargetSampleSize != st.Protocol.TargetSampleSize ||
		spec.RolloutScope != st.Protocol.RolloutScope:
		return stopNow("protocol_scope_changed")
	}

	m, dp, mErr := loadFrozenProtocolModelLocked(s.dir, st.Protocol, starterOpts, now)
	if mErr != nil {
		return stopNow("frozen_model_unavailable")
	}
	if !st.Protocol.StarterDisabled {
		if reason := starterFreshnessReason(m.starter, nowUnix, st.Protocol.effectiveMaxAge()); reason != "" {
			return stopNow(reason)
		}
	}
	if rows, rErr := s.trialRowsForTrial(st.Protocol.ProtocolID); rErr == nil && st.Protocol.TargetSampleSize > 0 && len(rows) >= st.Protocol.TargetSampleSize {
		st.Stopped = true
		st.StoppedAtUnix = nowUnix
		st.StopReason = "target_sample_size_reached"
		_ = s.saveProtocolStateLocked(st)
		return st, m, dp, nil
	}
	return st, m, dp, nil
}

// LoadFrozenProtocol loads the frozen experiment-scoped forecast model for
// protocolID via LoadWithStarter + DualPin, strictly applying the persisted
// StarterBlend configuration rather than live blend knobs in opts.
func (s *Store) LoadFrozenProtocol(protocolID string, opts StarterOptions, now time.Time) (ProtocolState, *Model, DualPin, error) {
	if s == nil || s.dir == "" {
		return ProtocolState{}, nil, DualPin{}, errors.New("experience: missing store directory")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.readProtocolStateLocked(protocolID)
	if err != nil {
		return ProtocolState{}, nil, DualPin{}, err
	}
	m, dp, mErr := loadFrozenProtocolModelLocked(s.dir, st.Protocol, opts, now)
	if mErr != nil {
		return *st, nil, DualPin{}, mErr
	}
	return *st, m, dp, nil
}

// StopProtocol explicitly closes new enrollments for protocolID while keeping
// the ledger intact for terminal recording and analysis.
func (s *Store) StopProtocol(protocolID, reason string, now time.Time) error {
	if s == nil || s.dir == "" {
		return errors.New("experience: missing store directory")
	}
	if strings.TrimSpace(reason) == "" {
		reason = "stopped"
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.readProtocolStateLocked(protocolID)
	if err != nil {
		return err
	}
	if st.Stopped {
		return nil
	}
	st.Stopped = true
	st.StoppedAtUnix = now.UTC().Unix()
	st.StopReason = reason
	return s.saveProtocolStateLocked(*st)
}

// AssignForProtocol looks up existing root assignments (preserving restarts and
// child inheritance even after enrollment stops) or admits consecutive pairs
// only while protocolID exists, remains open, and its frozen starter is fresh.
func (s *Store) AssignForProtocol(protocolID, root string, start time.Time, samples int, firstAssist bool, now time.Time) (string, error) {
	if root == "" || s == nil || s.dir == "" || samples < 0 {
		return "", errors.New("memoria: invalid enrollment")
	}
	if err := validTrialID(protocolID); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.trialRowsForTrial(protocolID)
	if err != nil {
		return "", err
	}
	id := digest([]byte(root))
	for _, r := range rows {
		if r.Key == id {
			return r.Arm, nil
		}
	}
	if start.IsZero() {
		return "", nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.UTC().Unix()
	st, pErr := s.readProtocolStateLocked(protocolID)
	if pErr != nil {
		return "", pErr
	}
	if st.Stopped {
		return "", nil
	}
	if !st.Protocol.StarterDisabled && st.Protocol.StarterCreatedAtUnix > 0 && st.Protocol.StarterExpiresAtUnix > 0 {
		stub := &startermemoria.StarterBundle{
			StarterPayload: startermemoria.StarterPayload{
				CreatedAtUnix: st.Protocol.StarterCreatedAtUnix,
				ExpiresAtUnix: st.Protocol.StarterExpiresAtUnix,
			},
		}
		if reason := starterFreshnessReason(stub, nowUnix, st.Protocol.effectiveMaxAge()); reason != "" {
			st.Stopped = true
			st.StoppedAtUnix = nowUnix
			st.StopReason = reason
			_ = s.saveProtocolStateLocked(*st)
			return "", nil
		}
	}
	if otherID, _, lErr := s.lookupRootProtocolLocked(root); lErr != nil {
		return "", lErr
	} else if otherID != "" && otherID != protocolID {
		return "", fmt.Errorf("memoria: root already enrolled in protocol %q", otherID)
	}
	if st.Protocol.TargetSampleSize > 0 && len(rows) >= st.Protocol.TargetSampleSize {
		st.Stopped = true
		st.StoppedAtUnix = nowUnix
		st.StopReason = "target_sample_size_reached"
		_ = s.saveProtocolStateLocked(*st)
		return "", nil
	}
	return s.assignLocked(protocolID, root, start, samples, firstAssist)
}
