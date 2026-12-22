package experience

import (
	"bytes"
	"crypto/ed25519"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// shiftDisabledTVThreshold exceeds the maximum possible Total Variation distance
	// (1.0), cleanly disabling KL/TV shift-guard damping while keeping Fari gate checks
	// and local takeover decay w/(w+n_local) active.
	shiftDisabledTVThreshold = 2.0
	// shiftDisabledKLThreshold disables KL shift-guard damping when shift decay is off.
	shiftDisabledKLThreshold = 1e9
)

// StarterOptions configures optional per-specialist Starter Memoria loading,
// verification, blending, and root-swarm dual pinning. Zero values select safe
// defaults: the compile-time pinned embedded StarterBundle, DefaultCompatEnv,
// w=12 bounded prior weight, and KL/TV shift-guard decay enabled.
type StarterOptions struct {
	Bundle                *startermemoria.StarterBundle
	BundleJSON            []byte
	ExpectedStarterDigest string
	expectedPayloadDigest string
	Env                   startermemoria.CompatEnv
	Blend                 startermemoria.BlendConfig
	Now                   time.Time
	DisableStarter        bool
	DisableShiftDecay     bool
}

// DualPin records the immutable local Memoria room SHA-256 and starter bundle
// SHA-256 pinned for one root swarm at admission. It contains zero raw swarm IDs.
type DualPin struct {
	LocalRoomSHA256            string `json:"local_room_sha256"`
	StarterBundleSHA256        string `json:"starter_bundle_sha256"`
	StarterPayloadSHA256       string `json:"starter_payload_sha256,omitempty"`
	StarterSchemaVersion       string `json:"starter_schema_version,omitempty"`
	StarterSource              string `json:"starter_source,omitempty"`
	StarterBundleVersion       string `json:"starter_bundle_version,omitempty"`
	StarterPinnedAbstainReason string `json:"starter_pinned_abstain_reason,omitempty"`
	StarterSigned              bool   `json:"starter_signed,omitempty"`
}

// StarterForecast pairs a backward-compatible Forecast (whose Evidence and
// Samples strictly count real local observations only, NEVER starter pseudo-count
// weight) with Starter Memoria blending diagnostics and fail-closed Fari gate state.
type StarterForecast struct {
	StarterDigest        string                       `json:"starter_digest,omitempty"`
	StarterPayloadDigest string                       `json:"starter_payload_digest,omitempty"`
	StarterVersion       string                       `json:"starter_version,omitempty"`
	StarterSource        string                       `json:"starter_source,omitempty"`
	AdvisoryMode         startermemoria.AdvisoryMode  `json:"advisory_mode"`
	AbstainReason        startermemoria.AbstainReason `json:"abstain_reason,omitempty"`
	Forecast
	StarterProbabilities [3]float64 `json:"starter_probabilities,omitempty"`
	LocalProbabilities   [3]float64 `json:"local_probabilities"`
	RequestedPriorWeight float64    `json:"requested_prior_weight"`
	EffectivePriorWeight float64    `json:"effective_prior_weight"`
	LocalTakeoverDecay   float64    `json:"local_takeover_decay"`
	ShiftGuardFactor     float64    `json:"shift_guard_factor"`
	TotalVariation       float64    `json:"total_variation"`
	KLDivergence         float64    `json:"kl_divergence"`
	PredictionIndex      int        `json:"prediction_index"`
	UsedStarter          bool       `json:"used_starter"`
	Abstained            bool       `json:"abstained"`
	ShiftDecayEnabled    bool       `json:"shift_decay_enabled"`
}

// MeetsMinEvidence checks minLocal strictly against real local Evidence counts,
// completely independent of Starter Memoria PriorWeight or EffectivePriorWeight.
func (f StarterForecast) MeetsMinEvidence(minLocal int) bool {
	if minLocal <= 0 {
		return true
	}
	return f.Evidence >= minLocal
}

// LoadWithStarter opens the pinned local Memoria room snapshot (identical to Load)
// and attaches a verified Starter Memoria bundle according to opts.
//
// Local room errors fail closed immediately (matching Load). Starter verification
// failures (tampered digest, non-canonical JSON, untrusted provenance, schema
// mismatch, or pin digest mismatch) fail closed on the starter prior while keeping
// the local Model intact so pure local forecasts remain available.
func LoadWithStarter(dir, version string, opts StarterOptions) (*Model, error) {
	m, err := Load(dir, version)
	if err != nil {
		return nil, err
	}

	env := opts.Env
	if env == (startermemoria.CompatEnv{}) {
		env = startermemoria.DefaultCompatEnv()
	}
	cfg := normalizeStarterBlendConfig(opts.Blend, opts.DisableShiftDecay)

	m.starterEnv = env
	m.starterCfg = cfg
	m.starterNow = opts.Now
	m.starterShiftDecay = !opts.DisableShiftDecay

	if opts.DisableStarter {
		m.starterDisabled = true
		return m, nil
	}

	var candidate *startermemoria.StarterBundle
	switch {
	case opts.Bundle != nil:
		cp := *opts.Bundle
		candidate = &cp
	case len(opts.BundleJSON) > 0:
		b, parseErr := startermemoria.ParseStarterBundle(opts.BundleJSON, startermemoria.WithTrustAnchor(cfg.Trust))
		if parseErr != nil {
			reason := startermemoria.AbstainReasonOf(parseErr)
			if reason == startermemoria.AbstainNone {
				reason = startermemoria.AbstainDigestMismatch
			}
			m.starterReason = reason
			m.starterErr = parseErr
			return m, nil
		}
		candidate = b
	default:
		b, embErr := startermemoria.LoadEmbeddedStarterBundle()
		if embErr != nil {
			reason := startermemoria.AbstainReasonOf(embErr)
			if reason == startermemoria.AbstainNone {
				reason = startermemoria.AbstainDigestMismatch
			}
			m.starterReason = reason
			m.starterErr = embErr
			return m, nil
		}
		candidate = b
	}

	// Verify cryptographic integrity, schema, provenance, and explicit pin digest
	// in the exact fail-closed precedence of starter_advisory_gate.
	if !candidate.VerifyDigest() {
		m.starterReason = startermemoria.AbstainDigestMismatch
		m.starterErr = startermemoria.ErrDigestMismatch
		return m, nil
	}
	canonDigest, canonErr := candidate.CanonicalBundleSHA256()
	if canonErr != nil || !isLowerHex64(canonDigest) {
		m.starterReason = startermemoria.AbstainDigestMismatch
		if canonErr != nil {
			m.starterErr = canonErr
		} else {
			m.starterErr = startermemoria.ErrDigestMismatch
		}
		return m, nil
	}

	trusted, provReason, provErr := candidate.VerifyProvenance(cfg.Trust)
	if !trusted && provReason == startermemoria.AbstainDigestMismatch {
		m.starterReason = startermemoria.AbstainDigestMismatch
		m.starterErr = provErr
		return m, nil
	}
	if schemaErr := candidate.ValidateSchema(); schemaErr != nil {
		m.starterReason = startermemoria.AbstainSchemaMismatch
		m.starterErr = schemaErr
		return m, nil
	}
	if !trusted {
		if provReason == startermemoria.AbstainNone {
			provReason = startermemoria.AbstainUntrustedSource
		}
		m.starterReason = provReason
		m.starterErr = provErr
		return m, nil
	}

	if opts.ExpectedStarterDigest != "" {
		if !matchesPinnedStarterDigest(opts.ExpectedStarterDigest, canonDigest, candidate.BundleSHA256, candidate.Signature != "") {
			m.starterReason = startermemoria.AbstainDigestMismatch
			m.starterErr = fmt.Errorf("%w: starter bundle digest does not match pinned digest", startermemoria.ErrDigestMismatch)
			return m, nil
		}
	}
	if opts.expectedPayloadDigest != "" {
		if !isLowerHex64(opts.expectedPayloadDigest) ||
			subtle.ConstantTimeCompare([]byte(opts.expectedPayloadDigest), []byte(candidate.BundleSHA256)) != 1 {
			m.starterReason = startermemoria.AbstainDigestMismatch
			m.starterErr = fmt.Errorf("%w: starter payload digest does not match pinned digest", startermemoria.ErrDigestMismatch)
			return m, nil
		}
	}

	m.starter = candidate
	m.starterDigest = canonDigest
	m.starterPayloadDigest = candidate.BundleSHA256
	m.starterVersion = candidate.BundleVersion
	m.starterSource = candidate.Source
	m.starterSchemaVersion = candidate.SchemaVersion
	m.starterSigned = candidate.Signature != ""
	return m, nil
}

// LocalVersion returns the pinned local Memoria room SHA-256 (or "" on cold start).
func (m *Model) LocalVersion() string {
	if m == nil {
		return ""
	}
	return m.version
}

// HasStarter reports whether a verified StarterBundle is attached to m.
// Callers must still rely on ForecastWithStarter's Fari gate for runtime env,
// freshness, and tie checks.
func (m *Model) HasStarter() bool {
	return m != nil && m.starter != nil && m.starterReason == startermemoria.AbstainNone && !m.starterDisabled
}

// StarterErr returns any starter verification/loading error recorded by LoadWithStarter.
func (m *Model) StarterErr() error {
	if m == nil {
		return nil
	}
	return m.starterErr
}

// DualPin returns the local room SHA-256 and starter bundle SHA-256 pin record for m.
func (m *Model) DualPin() DualPin {
	if m == nil {
		return DualPin{}
	}
	dp := DualPin{
		LocalRoomSHA256:      m.version,
		StarterBundleSHA256:  m.starterDigest,
		StarterPayloadSHA256: m.starterPayloadDigest,
		StarterSchemaVersion: m.starterSchemaVersion,
		StarterSource:        m.starterSource,
		StarterBundleVersion: m.starterVersion,
		StarterSigned:        m.starterSigned,
	}
	if m.starterDisabled {
		dp.StarterPinnedAbstainReason = "disabled"
	} else if m.starterReason != startermemoria.AbstainNone {
		dp.StarterPinnedAbstainReason = string(m.starterReason)
	}
	return dp
}

// ForecastWithStarter blends real local cell counts with the verified Duration
// Starter prior using m's configured evaluation clock (or time.Now() if unset).
//
// Invariant: Forecast.Evidence and Forecast.Samples ALWAYS equal strictly REAL
// local observations. Starter prior weight NEVER counts toward Evidence >= 24.
func (m *Model) ForecastWithStarter(a, b int) StarterForecast {
	if m == nil {
		return invalidStarterForecast()
	}
	return m.ForecastWithStarterAt(a, b, m.starterNow)
}

// ForecastWithStarterAt blends real local cell counts with the verified Duration
// Starter prior evaluated at now (zero uses time.Now()).
func (m *Model) ForecastWithStarterAt(a, b int, now time.Time) StarterForecast {
	if m == nil || a < 0 || a > 2 || b < 0 || b > 2 {
		return invalidStarterForecast()
	}
	base := m.Forecast(a, b)
	ctxIdx := 3*a + b
	localCounts := []float64{
		float64(base.Counts[0]),
		float64(base.Counts[1]),
		float64(base.Counts[2]),
	}

	nowUnix := int64(0)
	if !now.IsZero() {
		nowUnix = now.Unix()
	}
	cfg := m.starterCfg
	if cfg.PriorWeight == 0 {
		cfg = normalizeStarterBlendConfig(cfg, !m.starterShiftDecay)
	}
	env := m.starterEnv
	if env == (startermemoria.CompatEnv{}) {
		env = startermemoria.DefaultCompatEnv()
	}

	var activeBundle *startermemoria.StarterBundle
	if m.HasStarter() {
		activeBundle = m.starter
	}
	blend := startermemoria.BlendPosterior(
		activeBundle,
		startermemoria.SpecialistDuration,
		ctxIdx,
		localCounts,
		env,
		nowUnix,
		cfg,
	)

	out := StarterForecast{
		StarterDigest:        m.starterDigest,
		StarterPayloadDigest: m.starterPayloadDigest,
		StarterVersion:       m.starterVersion,
		StarterSource:        m.starterSource,
		AdvisoryMode:         blend.AdvisoryMode,
		AbstainReason:        blend.AbstainReason,
		Forecast:             base,
		LocalProbabilities:   base.Probabilities,
		RequestedPriorWeight: blend.RequestedPriorWeight,
		EffectivePriorWeight: blend.EffectivePriorWeight,
		LocalTakeoverDecay:   blend.LocalTakeoverDecay,
		ShiftGuardFactor:     blend.ShiftGuardFactor,
		TotalVariation:       blend.TotalVariation,
		KLDivergence:         blend.KLDivergence,
		PredictionIndex:      blend.PredictionIndex,
		UsedStarter:          blend.UsedStarter,
		Abstained:            blend.Abstained,
		ShiftDecayEnabled:    m.starterShiftDecay,
	}

	// Preserve strict real-local Evidence invariant explicitly.
	out.Evidence = base.Evidence
	out.Samples = base.Samples
	out.Counts = base.Counts
	out.Version = base.Version
	out.Global = base.Global

	if m.starterDisabled {
		out.UsedStarter = false
		out.Abstained = true
		out.AbstainReason = startermemoria.AbstainNone
		out.AdvisoryMode = startermemoria.ModeAbstain
		out.EffectivePriorWeight = 0
		out.LocalTakeoverDecay = 0
		out.Probabilities = base.Probabilities
		return out
	}

	if m.starterReason != startermemoria.AbstainNone {
		out.UsedStarter = false
		out.Abstained = true
		out.AbstainReason = m.starterReason
		out.AdvisoryMode = startermemoria.ModeAbstain
		out.EffectivePriorWeight = 0
		out.LocalTakeoverDecay = 0
		out.Probabilities = base.Probabilities
		return out
	}

	if blend.UsedStarter && !blend.Abstained && len(blend.Probabilities) == 3 {
		out.Probabilities = [3]float64{
			blend.Probabilities[0],
			blend.Probabilities[1],
			blend.Probabilities[2],
		}
		if len(blend.StarterProbabilities) == 3 {
			out.StarterProbabilities = [3]float64{
				blend.StarterProbabilities[0],
				blend.StarterProbabilities[1],
				blend.StarterProbabilities[2],
			}
		}
		return out
	}

	// Fail closed on starter abstention: keep pure local Forecast probabilities.
	out.UsedStarter = false
	out.Abstained = true
	out.AdvisoryMode = startermemoria.ModeAbstain
	out.EffectivePriorWeight = 0
	out.LocalTakeoverDecay = 0
	out.Probabilities = base.Probabilities
	return out
}

// PinWithStarter atomically pins BOTH the local Memoria room SHA-256 and the
// starter bundle SHA-256 for root swarm id, preserving exact pins across
// daemon restarts even as subsequent local publications or starter replacements
// arrive.
//
// Visibility-point invariant:
//   - Before atomic os.Rename in writeFile(pins/<sha256(id)>): no pin exists on
//     disk; interruption leaves zero partial pin state so retry pins cleanly.
//   - After atomic os.Rename: both LocalRoomSHA256 and StarterBundleSHA256 are
//     atomically visible together; interruption before caller receives the return
//     value leaves one consistent dual pin recovered verbatim on retry/restart.
func (s *Store) PinWithStarter(id string, opts StarterOptions) (*Model, DualPin, error) {
	if id == "" || s.dir == "" {
		return nil, DualPin{}, errors.New("experience: missing swarm identity or directory")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	path := filepath.Join(s.dir, "pins", digest([]byte(id)))
	if raw, err := os.ReadFile(path); err == nil {
		dp, isLegacy, parseErr := parseSavedPin(raw)
		if parseErr != nil {
			return nil, DualPin{}, parseErr
		}
		return s.reloadDualPinLocked(dp, isLegacy, opts)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, DualPin{}, err
	}

	l, err := s.load()
	if err != nil {
		return nil, DualPin{}, err
	}
	m, err := LoadWithStarter(s.dir, l.Version, opts)
	if err != nil {
		return nil, DualPin{}, err
	}
	dp := m.DualPin()
	if err := dp.validate(); err != nil {
		return nil, DualPin{}, err
	}

	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, DualPin{}, err
	}
	raw, err := json.Marshal(dp)
	if err != nil {
		return nil, DualPin{}, err
	}

	if s.beforePinHook != nil {
		if err := s.beforePinHook(); err != nil {
			return nil, DualPin{}, err
		}
	}

	// === VISIBILITY POINT ===
	if err = writeFile(path, raw); err != nil {
		return nil, DualPin{}, err
	}

	if s.afterPinHook != nil {
		if err := s.afterPinHook(); err != nil {
			return nil, DualPin{}, err
		}
	}
	return m, dp, nil
}

// ReadPin inspects the persisted DualPin for root swarm id without creating one.
func (s *Store) ReadPin(id string) (DualPin, bool, error) {
	if id == "" || s.dir == "" {
		return DualPin{}, false, errors.New("experience: missing swarm identity or directory")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.dir, "pins", digest([]byte(id)))
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return DualPin{}, false, nil
	}
	if err != nil {
		return DualPin{}, false, err
	}
	dp, _, err := parseSavedPin(raw)
	if err != nil {
		return DualPin{}, false, err
	}
	return dp, true, nil
}

func (s *Store) reloadDualPinLocked(dp DualPin, isLegacy bool, opts StarterOptions) (*Model, DualPin, error) {
	if !isLegacy {
		if err := dp.validate(); err != nil {
			return nil, DualPin{}, err
		}
	}
	if isLegacy || dp.StarterBundleSHA256 == "" || dp.StarterPinnedAbstainReason != "" {
		noStarterOpts := StarterOptions{
			DisableStarter:    true,
			Env:               opts.Env,
			Blend:             opts.Blend,
			Now:               opts.Now,
			DisableShiftDecay: opts.DisableShiftDecay,
		}
		m, err := LoadWithStarter(s.dir, dp.LocalRoomSHA256, noStarterOpts)
		if err != nil {
			return nil, DualPin{}, err
		}
		if dp.StarterPinnedAbstainReason != "" && dp.StarterPinnedAbstainReason != "disabled" {
			m.starterDisabled = false
			m.starterReason = startermemoria.AbstainReason(dp.StarterPinnedAbstainReason)
		}
		return m, dp, nil
	}

	// Caller cannot override an already-pinned root's starter digest to a different bundle.
	if opts.ExpectedStarterDigest != "" &&
		!matchesPinnedStarterDigest(opts.ExpectedStarterDigest, dp.StarterBundleSHA256, dp.StarterPayloadSHA256, dp.StarterSigned) {
		m, err := Load(s.dir, dp.LocalRoomSHA256)
		if err != nil {
			return nil, DualPin{}, err
		}
		m.starterEnv = opts.Env
		if m.starterEnv == (startermemoria.CompatEnv{}) {
			m.starterEnv = startermemoria.DefaultCompatEnv()
		}
		m.starterCfg = normalizeStarterBlendConfig(opts.Blend, opts.DisableShiftDecay)
		m.starterNow = opts.Now
		m.starterShiftDecay = !opts.DisableShiftDecay
		m.starterReason = startermemoria.AbstainDigestMismatch
		m.starterErr = fmt.Errorf("%w: caller expected digest conflicts with saved root pin", startermemoria.ErrDigestMismatch)
		return m, dp, nil
	}

	reloadOpts := opts
	reloadOpts.DisableStarter = false
	reloadOpts.ExpectedStarterDigest = dp.StarterBundleSHA256
	reloadOpts.expectedPayloadDigest = dp.StarterPayloadSHA256
	m, err := LoadWithStarter(s.dir, dp.LocalRoomSHA256, reloadOpts)
	if err != nil {
		return nil, DualPin{}, err
	}
	return m, dp, nil
}

func (dp DualPin) validate() error {
	if dp.LocalRoomSHA256 != "" && !isLowerHex64(dp.LocalRoomSHA256) {
		return errors.New("experience: invalid saved pin")
	}
	if dp.StarterBundleSHA256 != "" {
		// Active starter pin: requires valid 64-hex digest and is mutually exclusive
		// with any pinned abstain/disabled reason.
		if !isLowerHex64(dp.StarterBundleSHA256) {
			return errors.New("experience: invalid saved pin")
		}
		if dp.StarterPinnedAbstainReason != "" {
			return errors.New("experience: invalid saved pin")
		}
		if dp.StarterPayloadSHA256 != "" && !isLowerHex64(dp.StarterPayloadSHA256) {
			return errors.New("experience: invalid saved pin")
		}
		return nil
	}
	// Abstained or disabled starter pin: empty starter digest MUST carry an explicit
	// non-empty abstain/disabled reason and MUST NOT carry active starter metadata.
	if dp.StarterPinnedAbstainReason == "" || !validPinnedAbstainReason(dp.StarterPinnedAbstainReason) {
		return errors.New("experience: invalid saved pin")
	}
	if dp.StarterPayloadSHA256 != "" || dp.StarterSchemaVersion != "" ||
		dp.StarterSource != "" || dp.StarterBundleVersion != "" || dp.StarterSigned {
		return errors.New("experience: invalid saved pin")
	}
	return nil
}

func parseSavedPin(raw []byte) (DualPin, bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return DualPin{}, false, errors.New("experience: invalid saved pin")
	}
	if trimmed[0] == '"' {
		var pin *string
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		if err := dec.Decode(&pin); err != nil || pin == nil {
			return DualPin{}, false, errors.New("experience: invalid saved pin")
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return DualPin{}, false, errors.New("experience: invalid saved pin")
		}
		if *pin != "" && !isLowerHex64(*pin) {
			return DualPin{}, false, errors.New("experience: invalid saved pin")
		}
		return DualPin{LocalRoomSHA256: *pin}, true, nil
	}
	if trimmed[0] != '{' {
		return DualPin{}, false, errors.New("experience: invalid saved pin")
	}
	dp, err := parseDualPinObject(trimmed)
	if err != nil {
		return DualPin{}, false, err
	}
	return dp, false, nil
}

var allowedDualPinJSONKeys = map[string]bool{
	"local_room_sha256":             true,
	"starter_bundle_sha256":         true,
	"starter_payload_sha256":        true,
	"starter_schema_version":        true,
	"starter_source":                true,
	"starter_bundle_version":        true,
	"starter_pinned_abstain_reason": true,
	"starter_signed":                true,
}

func parseDualPinObject(trimmed []byte) (DualPin, error) {
	// Require exact allowlisted JSON tag names (rejecting case aliases such as
	// LOCAL_ROOM_SHA256), reject null values and duplicate keys, and require both
	// "local_room_sha256" and "starter_bundle_sha256" as explicit non-null strings.
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return DualPin{}, errors.New("experience: invalid saved pin")
	}
	seen := make(map[string]bool, len(allowedDualPinJSONKeys))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return DualPin{}, errors.New("experience: invalid saved pin")
		}
		key, ok := keyTok.(string)
		if !ok || !allowedDualPinJSONKeys[key] || seen[key] {
			return DualPin{}, errors.New("experience: invalid saved pin")
		}
		seen[key] = true
		var rawVal json.RawMessage
		if err := dec.Decode(&rawVal); err != nil {
			return DualPin{}, errors.New("experience: invalid saved pin")
		}
		if bytes.Equal(bytes.TrimSpace(rawVal), []byte("null")) {
			return DualPin{}, errors.New("experience: invalid saved pin")
		}
	}
	endTok, err := dec.Token()
	if err != nil || endTok != json.Delim('}') {
		return DualPin{}, errors.New("experience: invalid saved pin")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return DualPin{}, errors.New("experience: invalid saved pin")
	}
	if !seen["local_room_sha256"] || !seen["starter_bundle_sha256"] {
		return DualPin{}, errors.New("experience: invalid saved pin")
	}

	var dp DualPin
	typed := json.NewDecoder(bytes.NewReader(trimmed))
	typed.DisallowUnknownFields()
	if err := typed.Decode(&dp); err != nil {
		return DualPin{}, errors.New("experience: invalid saved pin")
	}
	var trailing2 any
	if err := typed.Decode(&trailing2); !errors.Is(err, io.EOF) {
		return DualPin{}, errors.New("experience: invalid saved pin")
	}
	if err := dp.validate(); err != nil {
		return DualPin{}, err
	}
	return dp, nil
}

func validPinnedAbstainReason(r string) bool {
	switch r {
	case "", "disabled",
		string(startermemoria.AbstainDigestMismatch),
		string(startermemoria.AbstainSchemaMismatch),
		string(startermemoria.AbstainEnvMismatch),
		string(startermemoria.AbstainExpiredOrStale),
		string(startermemoria.AbstainTiedPosterior),
		string(startermemoria.AbstainUntrustedSource):
		return true
	default:
		return false
	}
}

func normalizeStarterBlendConfig(in startermemoria.BlendConfig, disableShiftDecay bool) startermemoria.BlendConfig {
	out := in
	out.Trust = cloneTrustAnchor(in.Trust)
	out.PriorWeight = startermemoria.ClampPriorWeight(in.PriorWeight)
	if disableShiftDecay {
		out.ShiftTVThreshold = shiftDisabledTVThreshold
		out.ShiftKLThreshold = shiftDisabledKLThreshold
	}
	return out
}

func cloneTrustAnchor(src startermemoria.TrustAnchor) startermemoria.TrustAnchor {
	var dst startermemoria.TrustAnchor
	if len(src.PinnedDigests) > 0 {
		dst.PinnedDigests = append([]string(nil), src.PinnedDigests...)
	}
	if len(src.TrustedKeys) > 0 {
		dst.TrustedKeys = make(map[string]ed25519.PublicKey, len(src.TrustedKeys))
		for id, pub := range src.TrustedKeys {
			cp := make(ed25519.PublicKey, len(pub))
			copy(cp, pub)
			dst.TrustedKeys[id] = cp
		}
	}
	if len(src.TrustedPublicKeys) > 0 {
		dst.TrustedPublicKeys = make([]ed25519.PublicKey, len(src.TrustedPublicKeys))
		for i, pub := range src.TrustedPublicKeys {
			cp := make(ed25519.PublicKey, len(pub))
			copy(cp, pub)
			dst.TrustedPublicKeys[i] = cp
		}
	}
	return dst
}

func matchesPinnedStarterDigest(expected, canonicalBundleHex, payloadHex string, signed bool) bool {
	if !isLowerHex64(expected) {
		return false
	}
	if len(canonicalBundleHex) == 64 && subtle.ConstantTimeCompare([]byte(expected), []byte(canonicalBundleHex)) == 1 {
		return true
	}
	if !signed && len(payloadHex) == 64 && subtle.ConstantTimeCompare([]byte(expected), []byte(payloadHex)) == 1 {
		return true
	}
	return false
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func invalidStarterForecast() StarterForecast {
	return StarterForecast{
		AdvisoryMode:    startermemoria.ModeAbstain,
		AbstainReason:   startermemoria.AbstainSchemaMismatch,
		PredictionIndex: -1,
		UsedStarter:     false,
		Abstained:       true,
	}
}
