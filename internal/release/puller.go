package release

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultPollInterval is the default release polling cadence (5 minutes, jittered).
	DefaultPollInterval = 5 * time.Minute

	// DefaultJitterRatio applies +/-10% jitter around PollInterval to avoid thundering herds.
	DefaultJitterRatio = 0.10
)

var (
	// ErrUnsupportedPlatform indicates the manifest has no bundle for the host os/arch.
	ErrUnsupportedPlatform = errors.New("release: manifest lacks bundle for host platform")
	// ErrChannelMismatch indicates an announcement or manifest targets a different channel.
	ErrChannelMismatch = errors.New("release: manifest channel mismatch")
	// ErrVersionMarkedBad indicates a candidate version is present in bad_versions.
	ErrVersionMarkedBad = errors.New("release: version marked bad")
)

// BadVersionSet maps version strings to failure reasons while supporting JSON
// unmarshaling from string maps ({"v1.2.4":"reason"}), supervisor BadVersionInfo
// object maps ({"v1.2.4":{"version":"v1.2.4","reason":"..."}}), or arrays (["v1.2.4"]).
type BadVersionSet map[string]string

// UnmarshalJSON accepts map[string]string, map[string]BadVersionInfo, or []string.
func (b *BadVersionSet) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*b = nil
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal(data, &list); err != nil {
			return err
		}
		out := make(BadVersionSet, len(list))
		for _, v := range list {
			if tv := strings.TrimSpace(v); tv != "" {
				out[tv] = "marked bad"
			}
		}
		*b = out
		return nil
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawMap); err != nil {
		return err
	}
	out := make(BadVersionSet, len(rawMap))
	for k, val := range rawMap {
		tk := strings.TrimSpace(k)
		if tk == "" {
			continue
		}
		var s string
		if err := json.Unmarshal(val, &s); err == nil {
			out[tk] = s
			continue
		}
		var info struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(val, &info); err == nil {
			reason := strings.TrimSpace(info.Reason)
			if reason == "" {
				reason = "quarantined"
			}
			out[tk] = reason
			continue
		}
		return fmt.Errorf("release: invalid bad_versions entry for %q", tk)
	}
	*b = out
	return nil
}

// ReleaseState represents persisted puller state under <releasesDir>/puller_state.json.
type ReleaseState struct {
	Current         string        `json:"current,omitempty"`
	LKG             string        `json:"lkg,omitempty"`
	Probation       string        `json:"probation,omitempty"`
	Staged          string        `json:"staged,omitempty"`
	NotifiedVersion string        `json:"notified_version,omitempty"`
	HighWater       string        `json:"high_water,omitempty"`
	LastETag        string        `json:"last_etag,omitempty"`
	BadVersions     BadVersionSet `json:"bad_versions,omitempty"`
	RollbackCount   int           `json:"rollback_count,omitempty"`
	LastCheckAt     time.Time     `json:"last_check_at,omitempty"`
	UpdatedAt       time.Time     `json:"updated_at"`
}

// Clone returns a deep copy of ReleaseState.
func (s ReleaseState) Clone() ReleaseState {
	out := s
	if len(s.BadVersions) > 0 {
		out.BadVersions = make(BadVersionSet, len(s.BadVersions))
		for k, v := range s.BadVersions {
			out.BadVersions[k] = v
		}
	} else {
		out.BadVersions = nil
	}
	return out
}

// StateStore coordinates atomic read-modify-write persistence for <releasesDir>/puller_state.json.
type StateStore struct {
	mu   sync.Mutex
	path string
}

// NewStateStore returns a StateStore backed by <releasesDir>/puller_state.json.
func NewStateStore(releasesDir string) *StateStore {
	return &StateStore{
		path: filepath.Join(filepath.Clean(releasesDir), PullerStateFilename),
	}
}

// Load reads state.json (returning zero ReleaseState if absent).
func (s *StateStore) Load() (ReleaseState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadUnlocked()
}

// Update atomically applies fn to the persisted ReleaseState and writes state.json.
func (s *StateStore) Update(now time.Time, fn func(*ReleaseState) error) (ReleaseState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, err := s.loadUnlocked()
	if err != nil {
		return ReleaseState{}, err
	}
	if err := fn(&st); err != nil {
		return ReleaseState{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	st.UpdatedAt = now.UTC()
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return ReleaseState{}, err
	}
	if err := writeFileAtomic(s.path, append(raw, '\n'), 0o644); err != nil {
		return ReleaseState{}, err
	}
	return st.Clone(), nil
}

func (s *StateStore) loadUnlocked() (ReleaseState, error) {
	raw, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return ReleaseState{}, nil
	}
	if err != nil {
		return ReleaseState{}, err
	}
	var st ReleaseState
	if err := json.Unmarshal(raw, &st); err != nil {
		return ReleaseState{}, fmt.Errorf("release: decode state %s: %w", s.path, err)
	}
	return st, nil
}

// StagedRelease describes a verified release staged under <releasesDir>/versions/<version>.
type StagedRelease struct {
	Manifest    Manifest       `json:"manifest"`
	Platform    string         `json:"platform"`
	Bundle      PlatformBundle `json:"bundle"`
	ArchivePath string         `json:"archive_path,omitempty"`
	VersionDir  string         `json:"version_dir"`
	StagedAt    time.Time      `json:"staged_at"`
	SourceName  string         `json:"source_name,omitempty"`
}

// PullerMetrics tracks atomic counters for puller activity.
type PullerMetrics struct {
	Polls           uint64 `json:"polls"`
	NotModified     uint64 `json:"not_modified"`
	PollErrors      uint64 `json:"poll_errors"`
	Wakes           uint64 `json:"wakes"`
	SkippedBad      uint64 `json:"skipped_bad"`
	SkippedCurrent  uint64 `json:"skipped_current"`
	RollbackRejects uint64 `json:"rollback_rejects"`
	StagedCount     uint64 `json:"staged_count"`
}

// PullerConfig configures the autonomous release Puller.
type PullerConfig struct {
	Source                    ReleaseSource
	TrustedKeys               []ed25519.PublicKey
	Channel                   string
	Platform                  string // Defaults to runtime.GOOS + "/" + runtime.GOARCH
	ReleasesDir               string
	CurrentVersion            string
	SupportedProtoV           int
	PollInterval              time.Duration // Defaults to 5m
	JitterRatio               float64       // Defaults to 0.10 unless DisableJitter is true
	DisableJitter             bool
	SkipInitialPoll           bool
	AllowSameVersion          bool
	AllowUnsignedAnnouncement bool
	BadVersions               map[string]string
	StateStore                *StateStore
	SupervisorStatePath       string // Optional read-only path to supervisor state.json (defaults to <ReleasesDir>/state.json)
	IsBadVersion              func(version string) bool
	OnVersionStaged           func(ctx context.Context, staged StagedRelease) error
	OnPollError               func(err error)
	Now                       func() time.Time
	RandFloat64               func() float64
}

// Puller polls a ReleaseSource with jitter, responds instantaneously to verified
// ReleaseAnnouncements via NotifyAnnouncement, enforces Ed25519 + anti-rollback
// + bad_versions + current guards, and stages verified bundles atomically.
type Puller struct {
	cfg      PullerConfig
	platform string
	store    *StateStore

	pollMu sync.Mutex // Serializes PollOnce executions.
	wakeCh chan struct{}

	polls           atomic.Uint64
	notModified     atomic.Uint64
	pollErrors      atomic.Uint64
	wakes           atomic.Uint64
	skippedBad      atomic.Uint64
	skippedCurrent  atomic.Uint64
	rollbackRejects atomic.Uint64
	stagedCount     atomic.Uint64
}

// NewPuller constructs and initializes a Puller, persisting any initial
// CurrentVersion and BadVersions into state.json.
func NewPuller(cfg PullerConfig) (*Puller, error) {
	if cfg.Source == nil {
		return nil, errors.New("release: Puller requires Source")
	}
	if len(cfg.TrustedKeys) == 0 {
		return nil, fmt.Errorf("%w: Puller requires at least one TrustedKey", ErrInvalidKey)
	}
	for _, k := range cfg.TrustedKeys {
		if len(k) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%w: invalid TrustedKey length %d", ErrInvalidKey, len(k))
		}
	}
	if strings.TrimSpace(cfg.ReleasesDir) == "" {
		return nil, errors.New("release: Puller requires ReleasesDir")
	}
	cfg.ReleasesDir = filepath.Clean(cfg.ReleasesDir)
	if strings.TrimSpace(cfg.Channel) == "" {
		cfg.Channel = DefaultChannel
	} else {
		cfg.Channel = strings.TrimSpace(cfg.Channel)
	}
	platform := strings.TrimSpace(cfg.Platform)
	if platform == "" {
		platform = runtime.GOOS + "/" + runtime.GOARCH
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.DisableJitter {
		cfg.JitterRatio = 0
	} else if cfg.JitterRatio <= 0 {
		cfg.JitterRatio = DefaultJitterRatio
	} else if cfg.JitterRatio > 0.5 {
		cfg.JitterRatio = 0.5
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	if cfg.RandFloat64 == nil {
		cfg.RandFloat64 = cryptoRandFloat64
	}

	store := cfg.StateStore
	if store == nil {
		store = NewStateStore(cfg.ReleasesDir)
	}
	if strings.TrimSpace(cfg.SupervisorStatePath) == "" {
		cfg.SupervisorStatePath = filepath.Join(cfg.ReleasesDir, StateFilename)
	}

	if _, err := store.Update(cfg.Now(), func(st *ReleaseState) error {
		if cv := strings.TrimSpace(cfg.CurrentVersion); cv != "" {
			if err := ValidateVersion(cv); err != nil {
				return err
			}
			if st.Current == "" {
				st.Current = cv
			}
			if st.HighWater == "" {
				st.HighWater = cv
			} else if cmp, err := CompareVersions(cv, st.HighWater); err == nil && cmp > 0 {
				st.HighWater = cv
			}
		}
		if len(cfg.BadVersions) > 0 {
			if st.BadVersions == nil {
				st.BadVersions = make(BadVersionSet, len(cfg.BadVersions))
			}
			for v, reason := range cfg.BadVersions {
				if tv := strings.TrimSpace(v); tv != "" {
					st.BadVersions[tv] = reason
				}
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	return &Puller{
		cfg:      cfg,
		platform: platform,
		store:    store,
		wakeCh:   make(chan struct{}, 1),
	}, nil
}

// Run executes the jittered polling loop until ctx is canceled.
func (p *Puller) Run(ctx context.Context) error {
	if !p.cfg.SkipInitialPoll {
		_, _ = p.PollOnce(ctx)
	}
	for {
		delay := p.nextPollDelay()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-p.wakeCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			_, _ = p.PollOnce(ctx)
		case <-timer.C:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			_, _ = p.PollOnce(ctx)
		}
	}
}

// TriggerPoll wakes the Run loop immediately without blocking.
func (p *Puller) TriggerPoll() {
	p.wakes.Add(1)
	select {
	case p.wakeCh <- struct{}{}:
	default:
	}
}

// NotifyAnnouncement validates and verifies a Comlink OpReleaseAnnounce payload
// and wakes the Puller immediately when a newer non-bad release is announced.
func (p *Puller) NotifyAnnouncement(ann ReleaseAnnouncement) error {
	norm := ann.Clone()
	if err := norm.Validate(); err != nil {
		return err
	}
	if !p.cfg.AllowUnsignedAnnouncement {
		if err := VerifyAnnouncement(norm, p.cfg.TrustedKeys...); err != nil {
			return err
		}
	} else if len(norm.Signature) > 0 {
		if err := VerifyAnnouncement(norm, p.cfg.TrustedKeys...); err != nil {
			return err
		}
	}
	if p.cfg.Channel != "" && norm.Channel != p.cfg.Channel {
		return fmt.Errorf("%w: announcement channel %q != %q", ErrChannelMismatch, norm.Channel, p.cfg.Channel)
	}
	if p.cfg.SupportedProtoV > 0 && norm.MinProtoV > p.cfg.SupportedProtoV {
		return fmt.Errorf("%w: announcement requires proto v%d > supported v%d", ErrUnsupportedProtocol, norm.MinProtoV, p.cfg.SupportedProtoV)
	}

	st, err := p.effectiveState()
	if err != nil {
		return err
	}
	if p.isVersionBad(st, norm.Version) {
		p.skippedBad.Add(1)
		return nil
	}
	if !p.cfg.AllowSameVersion && st.Current != "" && norm.Version == st.Current {
		p.skippedCurrent.Add(1)
		return nil
	}
	if st.NotifiedVersion == norm.Version && st.Staged == norm.Version {
		return nil
	}
	floor := effectiveVersionFloor(st)
	if floor != "" {
		if err := CheckMonotonicUpgrade(floor, norm.Version, p.cfg.AllowSameVersion); err != nil {
			p.rollbackRejects.Add(1)
			return err
		}
	}

	p.TriggerPoll()
	return nil
}

// PollOnce performs a single manifest fetch, signature + version + bad_versions
// check, bundle download, extraction, verification, and OnVersionStaged callback.
func (p *Puller) PollOnce(ctx context.Context) (*StagedRelease, error) {
	p.pollMu.Lock()
	defer p.pollMu.Unlock()

	p.polls.Add(1)
	now := p.cfg.Now().UTC()

	st, err := p.effectiveState()
	if err != nil {
		p.recordPollErr(err)
		return nil, err
	}

	res, err := p.cfg.Source.FetchManifest(ctx, p.cfg.Channel, st.LastETag)
	if errors.Is(err, ErrNotModified) {
		p.notModified.Add(1)
		_, _ = p.store.Update(now, func(s *ReleaseState) error {
			s.LastCheckAt = now
			return nil
		})
		return nil, nil
	}
	if err != nil {
		p.recordPollErr(err)
		return nil, err
	}

	if err := VerifyManifest(res.Manifest, p.cfg.TrustedKeys...); err != nil {
		p.recordPollErr(err)
		return nil, err
	}
	m := res.Manifest.Clone()
	m.ApplyDefaults()

	if p.cfg.Channel != "" && m.Channel != p.cfg.Channel {
		err := fmt.Errorf("%w: manifest channel %q != %q", ErrChannelMismatch, m.Channel, p.cfg.Channel)
		p.recordPollErr(err)
		return nil, err
	}
	if p.cfg.SupportedProtoV > 0 && m.MinProtoV > p.cfg.SupportedProtoV {
		err := fmt.Errorf("%w: manifest requires proto v%d > supported v%d", ErrUnsupportedProtocol, m.MinProtoV, p.cfg.SupportedProtoV)
		p.recordPollErr(err)
		return nil, err
	}

	// Skip versions marked bad (in puller state, supervisor state.json, or IsBadVersion hook).
	if p.isVersionBad(st, m.Version) {
		p.skippedBad.Add(1)
		_, _ = p.store.Update(now, func(s *ReleaseState) error {
			s.LastCheckAt = now
			if res.ETag != "" {
				s.LastETag = res.ETag
			}
			return nil
		})
		return nil, nil
	}

	// Skip already active version unless AllowSameVersion is set.
	if !p.cfg.AllowSameVersion && st.Current != "" && m.Version == st.Current {
		p.skippedCurrent.Add(1)
		_, _ = p.store.Update(now, func(s *ReleaseState) error {
			s.LastCheckAt = now
			if res.ETag != "" {
				s.LastETag = res.ETag
			}
			return nil
		})
		return nil, nil
	}

	versionDir := filepath.Join(p.cfg.ReleasesDir, "versions", m.Version)
	archivePath := filepath.Join(p.cfg.ReleasesDir, "downloads", TarballFilename(m.Version, runtime.GOOS, runtime.GOARCH))
	if parts := strings.SplitN(p.platform, "/", 2); len(parts) == 2 {
		archivePath = filepath.Join(p.cfg.ReleasesDir, "downloads", TarballFilename(m.Version, parts[0], parts[1]))
	}

	bundle, ok := m.Platforms[p.platform]
	if !ok {
		err := fmt.Errorf("%w: %s", ErrUnsupportedPlatform, p.platform)
		p.recordPollErr(err)
		return nil, err
	}

	// If this exact version is already staged, verified, and notified (awaiting rollout/activation),
	// treat repeated fetches (e.g. after ETag rotation) as an idempotent no-op.
	if !p.cfg.AllowSameVersion && st.Staged == m.Version && st.NotifiedVersion == m.Version {
		if vErr := VerifyStagedVersion(versionDir, bundle); vErr == nil {
			_, _ = p.store.Update(now, func(s *ReleaseState) error {
				s.LastCheckAt = now
				if res.ETag != "" {
					s.LastETag = res.ETag
				}
				return nil
			})
			return nil, nil
		}
	}

	// Monotonic anti-rollback guard against Current and HighWater.
	floor := effectiveVersionFloor(st)
	if floor != "" {
		if err := CheckMonotonicUpgrade(floor, m.Version, p.cfg.AllowSameVersion); err != nil {
			p.rollbackRejects.Add(1)
			p.recordPollErr(err)
			return nil, err
		}
	}

	alreadyVerified := false
	if st.Staged == m.Version {
		if vErr := VerifyStagedVersion(versionDir, bundle); vErr == nil {
			alreadyVerified = true
		}
	}

	if !alreadyVerified {
		if _, err := p.cfg.Source.DownloadBundle(ctx, bundle, archivePath); err != nil {
			p.recordPollErr(err)
			return nil, err
		}
		extractedDir, err := ExtractAndVerifyBundle(archivePath, p.cfg.ReleasesDir, m.Version, bundle)
		if err != nil {
			p.recordPollErr(err)
			return nil, err
		}
		versionDir = extractedDir
		p.stagedCount.Add(1)
	}

	staged := StagedRelease{
		Manifest:    m,
		Platform:    p.platform,
		Bundle:      bundle,
		ArchivePath: archivePath,
		VersionDir:  versionDir,
		StagedAt:    now,
		SourceName:  res.SourceName,
	}

	// Persist Staged before invoking OnVersionStaged so a transient callback error
	// avoids re-downloading on retry; advance HighWater, NotifiedVersion, and LastETag
	// only after OnVersionStaged succeeds so retries are never blocked by ErrRollbackRejected.
	if _, err := p.store.Update(now, func(s *ReleaseState) error {
		s.LastCheckAt = now
		s.Staged = m.Version
		return nil
	}); err != nil {
		p.recordPollErr(err)
		return nil, err
	}

	if p.cfg.OnVersionStaged != nil && st.NotifiedVersion != m.Version {
		if err := p.cfg.OnVersionStaged(ctx, staged); err != nil {
			p.recordPollErr(err)
			return &staged, err
		}
	}

	if _, err := p.store.Update(now, func(s *ReleaseState) error {
		s.NotifiedVersion = m.Version
		if s.HighWater == "" {
			s.HighWater = m.Version
		} else if cmp, cmpErr := CompareVersions(m.Version, s.HighWater); cmpErr == nil && cmp > 0 {
			s.HighWater = m.Version
		}
		if res.ETag != "" {
			s.LastETag = res.ETag
		}
		return nil
	}); err != nil {
		p.recordPollErr(err)
		return &staged, err
	}

	return &staged, nil
}

// MarkBadVersion records version in bad_versions and clears LastETag so
// subsequent manifests can be evaluated cleanly.
func (p *Puller) MarkBadVersion(version, reason string) error {
	v := strings.TrimSpace(version)
	if err := ValidateVersion(v); err != nil {
		return err
	}
	_, err := p.store.Update(p.cfg.Now(), func(st *ReleaseState) error {
		if st.BadVersions == nil {
			st.BadVersions = make(BadVersionSet)
		}
		if strings.TrimSpace(reason) == "" {
			reason = "marked bad"
		}
		st.BadVersions[v] = reason
		if st.Staged == v {
			st.Staged = ""
		}
		if st.NotifiedVersion == v {
			st.NotifiedVersion = ""
		}
		st.LastETag = ""
		return nil
	})
	return err
}

// SetCurrentVersion updates the active CurrentVersion and advances HighWater monotonically.
func (p *Puller) SetCurrentVersion(version string) error {
	v := strings.TrimSpace(version)
	if err := ValidateVersion(v); err != nil {
		return err
	}
	_, err := p.store.Update(p.cfg.Now(), func(st *ReleaseState) error {
		st.Current = v
		if st.HighWater == "" {
			st.HighWater = v
		} else if cmp, err := CompareVersions(v, st.HighWater); err == nil && cmp > 0 {
			st.HighWater = v
		}
		return nil
	})
	return err
}

// State returns a snapshot of the persisted puller state overlaid with supervisor state.json.
func (p *Puller) State() (ReleaseState, error) {
	st, err := p.effectiveState()
	if err != nil {
		return ReleaseState{}, err
	}
	return st.Clone(), nil
}

// Metrics returns a point-in-time snapshot of puller activity counters.
func (p *Puller) Metrics() PullerMetrics {
	return PullerMetrics{
		Polls:           p.polls.Load(),
		NotModified:     p.notModified.Load(),
		PollErrors:      p.pollErrors.Load(),
		Wakes:           p.wakes.Load(),
		SkippedBad:      p.skippedBad.Load(),
		SkippedCurrent:  p.skippedCurrent.Load(),
		RollbackRejects: p.rollbackRejects.Load(),
		StagedCount:     p.stagedCount.Load(),
	}
}

func (p *Puller) nextPollDelay() time.Duration {
	base := p.cfg.PollInterval
	if base <= 0 {
		base = DefaultPollInterval
	}
	if p.cfg.DisableJitter || p.cfg.JitterRatio <= 0 {
		return base
	}
	r := p.cfg.RandFloat64()
	if r < 0 {
		r = 0
	} else if r >= 1 {
		r = 0.999999
	}
	factor := 1.0 + (r*2.0-1.0)*p.cfg.JitterRatio
	d := time.Duration(float64(base) * factor)
	if d < time.Millisecond {
		return time.Millisecond
	}
	return d
}

func (p *Puller) recordPollErr(err error) {
	p.pollErrors.Add(1)
	if p.cfg.OnPollError != nil && err != nil {
		p.cfg.OnPollError(err)
	}
}

func (p *Puller) isVersionBad(st ReleaseState, version string) bool {
	if _, isBad := st.BadVersions[version]; isBad {
		return true
	}
	if p.cfg.IsBadVersion != nil && p.cfg.IsBadVersion(version) {
		return true
	}
	return false
}

// effectiveState loads puller_state.json and overlays read-only Current, LKG,
// RollbackCount, and BadVersions from supervisor state.json if present.
func (p *Puller) effectiveState() (ReleaseState, error) {
	st, err := p.store.Load()
	if err != nil {
		return ReleaseState{}, err
	}
	supPath := strings.TrimSpace(p.cfg.SupervisorStatePath)
	if supPath == "" {
		return st, nil
	}
	raw, err := os.ReadFile(supPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return st, nil
		}
		return st, nil
	}
	var sup struct {
		Current       string        `json:"current,omitempty"`
		LKG           string        `json:"lkg,omitempty"`
		BadVersions   BadVersionSet `json:"bad_versions,omitempty"`
		RollbackCount int           `json:"rollback_count,omitempty"`
	}
	if err := json.Unmarshal(raw, &sup); err != nil {
		return st, nil
	}
	if cur := strings.TrimSpace(sup.Current); cur != "" {
		st.Current = cur
		if st.HighWater == "" {
			st.HighWater = cur
		} else if cmp, cerr := CompareVersions(cur, st.HighWater); cerr == nil && cmp > 0 {
			st.HighWater = cur
		}
	}
	if lkg := strings.TrimSpace(sup.LKG); lkg != "" {
		st.LKG = lkg
	}
	if sup.RollbackCount > st.RollbackCount {
		st.RollbackCount = sup.RollbackCount
	}
	if len(sup.BadVersions) > 0 {
		if st.BadVersions == nil {
			st.BadVersions = make(BadVersionSet, len(sup.BadVersions))
		}
		for k, v := range sup.BadVersions {
			st.BadVersions[k] = v
		}
	}
	return st, nil
}

func effectiveVersionFloor(st ReleaseState) string {
	cur := strings.TrimSpace(st.Current)
	hw := strings.TrimSpace(st.HighWater)
	if cur == "" {
		return hw
	}
	if hw == "" {
		return cur
	}
	if cmp, err := CompareVersions(hw, cur); err == nil && cmp > 0 {
		return hw
	}
	return cur
}

func cryptoRandFloat64() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0.5
	}
	// Convert 53 random bits into [0, 1).
	v := binary.LittleEndian.Uint64(b[:]) >> 11
	return float64(v) / float64(uint64(1)<<53)
}
