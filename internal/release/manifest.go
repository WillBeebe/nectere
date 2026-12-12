// Package release implements build-once Ed25519-signed release manifests,
// safe multi-arch bundle extraction and verification, pluggable release
// sources, an autonomous puller, and a staggered fleet rollout controller.
package release

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// ManifestSchemaVersion is the supported canonical manifest schema version.
	ManifestSchemaVersion = 1

	// ManifestSignDomain is the Ed25519 domain separation string for manifests.
	ManifestSignDomain = "nectere/release-manifest/v1"

	// AnnouncementSignDomain is the Ed25519 domain separation string for announcements.
	AnnouncementSignDomain = "nectere/release-announce/v1"

	// OpReleaseAnnounce is the Comlink wire operation name for release announcements.
	OpReleaseAnnounce = "release_announce"

	// MaxAnnouncementBytes enforces the strict <2KiB wire budget on ReleaseAnnouncement.
	MaxAnnouncementBytes = 2048

	// DefaultChannel is used when a channel is omitted.
	DefaultChannel = "stable"

	// ManifestFilename is the canonical release manifest JSON filename at a source.
	ManifestFilename = "release-manifest.json"

	// ManifestSigFilename is the detached Ed25519 signature filename for a release manifest.
	ManifestSigFilename = "release-manifest.json.sig"

	// StateFilename is the supervisor release state filename under releasesDir.
	StateFilename = "state.json"

	// PullerStateFilename is the persisted puller state filename under releasesDir.
	PullerStateFilename = "puller_state.json"

	// DefaultSoakSeconds is the default wave soak window duration in seconds.
	DefaultSoakSeconds = 300

	// DefaultDrainTimeoutSec is the default graceful task drain timeout in seconds.
	DefaultDrainTimeoutSec = 180

	// RolloutModeGracefulThenRequeue drains active tasks up to DrainTimeoutSec before requeuing.
	RolloutModeGracefulThenRequeue = "graceful_then_requeue"

	// RolloutModeOpportunisticIdle waits until the host is idle before upgrading.
	RolloutModeOpportunisticIdle = "opportunistic_idle"

	// RolloutModeFastRequeue immediately requeues active tasks and swaps binaries.
	RolloutModeFastRequeue = "fast_requeue"
)

// DefaultRolloutWaves provides the standard canary-to-fleet wave schedule.
var DefaultRolloutWaves = []int{1, 25, 50, 100}

// DefaultRolloutPolicy returns the standard wave rollout policy.
func DefaultRolloutPolicy() RolloutPolicy {
	return RolloutPolicy{
		Waves:           append([]int(nil), DefaultRolloutWaves...),
		SoakSeconds:     DefaultSoakSeconds,
		Mode:            RolloutModeGracefulThenRequeue,
		DrainTimeoutSec: DefaultDrainTimeoutSec,
	}
}

// TarballFilename returns the canonical release tarball filename for version, os, and arch.
func TarballFilename(version, goos, goarch string) string {
	return fmt.Sprintf("nectere-%s-%s-%s.tar.gz", strings.TrimSpace(version), strings.TrimSpace(goos), strings.TrimSpace(goarch))
}

var (
	// ErrInvalidManifest indicates missing, malformed, or out-of-bounds manifest fields.
	ErrInvalidManifest = errors.New("release: invalid manifest")
	// ErrInvalidAnnouncement indicates a malformed or oversized ReleaseAnnouncement.
	ErrInvalidAnnouncement = errors.New("release: invalid release announcement")
	// ErrInvalidVersion indicates an unparseable or unsafe version string.
	ErrInvalidVersion = errors.New("release: invalid version")
	// ErrRollbackRejected indicates a downgrade or replay below the monotonic floor.
	ErrRollbackRejected = errors.New("release: version rollback rejected")
	// ErrUnsupportedProtocol indicates manifest min_proto_v exceeds local support.
	ErrUnsupportedProtocol = errors.New("release: manifest requires newer protocol version")
)

// RolloutPolicy configures staggered canary and wave rollout behavior.
type RolloutPolicy struct {
	Waves           []int  `json:"waves,omitempty"`
	SoakSeconds     int    `json:"soak_seconds,omitempty"`
	Mode            string `json:"mode,omitempty"`
	DrainTimeoutSec int    `json:"drain_timeout_sec,omitempty"`
}

// Clone returns a deep copy of RolloutPolicy.
func (p RolloutPolicy) Clone() RolloutPolicy {
	out := p
	if len(p.Waves) > 0 {
		out.Waves = append([]int(nil), p.Waves...)
	} else {
		out.Waves = nil
	}
	return out
}

// ApplyDefaults populates unset rollout mode and drain timeout defaults.
func (p *RolloutPolicy) ApplyDefaults() {
	if p == nil {
		return
	}
	p.Mode = strings.TrimSpace(p.Mode)
	if p.Mode == "" {
		p.Mode = RolloutModeGracefulThenRequeue
	}
	if p.DrainTimeoutSec == 0 {
		p.DrainTimeoutSec = DefaultDrainTimeoutSec
	}
	if len(p.Waves) == 0 {
		p.Waves = nil
	}
}

// Validate checks RolloutPolicy invariants after normalization.
func (p RolloutPolicy) Validate() error {
	norm := p.Clone()
	norm.ApplyDefaults()
	switch norm.Mode {
	case RolloutModeGracefulThenRequeue, RolloutModeOpportunisticIdle, RolloutModeFastRequeue:
	default:
		return fmt.Errorf("%w: unsupported rollout mode %q", ErrInvalidManifest, norm.Mode)
	}
	if norm.DrainTimeoutSec < 0 {
		return fmt.Errorf("%w: negative drain_timeout_sec %d", ErrInvalidManifest, norm.DrainTimeoutSec)
	}
	if norm.SoakSeconds < 0 {
		return fmt.Errorf("%w: negative soak_seconds %d", ErrInvalidManifest, norm.SoakSeconds)
	}
	prev := -1
	for i, w := range norm.Waves {
		if w < 0 || w > 100 {
			return fmt.Errorf("%w: rollout wave[%d]=%d out of range [0,100]", ErrInvalidManifest, i, w)
		}
		if w < prev {
			return fmt.Errorf("%w: rollout waves must be non-decreasing (%d < %d)", ErrInvalidManifest, w, prev)
		}
		prev = w
	}
	return nil
}

// PlatformBundle describes a verified release archive for one os/arch target.
type PlatformBundle struct {
	URL      string            `json:"url,omitempty"`
	URLs     []string          `json:"urls,omitempty"`
	SHA256   string            `json:"sha256"`
	Size     int64             `json:"size"`
	Binaries map[string]string `json:"binaries"`
}

// Clone returns a deep copy of PlatformBundle.
func (b PlatformBundle) Clone() PlatformBundle {
	out := b
	out.URL = strings.TrimSpace(b.URL)
	if len(b.URLs) > 0 {
		cleaned := make([]string, 0, len(b.URLs))
		for _, u := range b.URLs {
			if t := strings.TrimSpace(u); t != "" {
				cleaned = append(cleaned, t)
			}
		}
		if len(cleaned) > 0 {
			out.URLs = cleaned
		} else {
			out.URLs = nil
		}
	} else {
		out.URLs = nil
	}
	out.SHA256 = strings.ToLower(strings.TrimSpace(b.SHA256))
	if len(b.Binaries) > 0 {
		out.Binaries = make(map[string]string, len(b.Binaries))
		for k, v := range b.Binaries {
			out.Binaries[strings.TrimSpace(k)] = strings.ToLower(strings.TrimSpace(v))
		}
	} else {
		out.Binaries = nil
	}
	return out
}

// AllURLs returns all unique non-empty URLs in priority order (URL first, then URLs).
func (b PlatformBundle) AllURLs() []string {
	seen := make(map[string]struct{}, 1+len(b.URLs))
	out := make([]string, 0, 1+len(b.URLs))
	add := func(raw string) {
		u := strings.TrimSpace(raw)
		if u == "" {
			return
		}
		if _, ok := seen[u]; ok {
			return
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	add(b.URL)
	for _, u := range b.URLs {
		add(u)
	}
	return out
}

// Validate verifies structural and cryptographic format invariants of PlatformBundle.
func (b PlatformBundle) Validate() error {
	norm := b.Clone()
	urls := norm.AllURLs()
	if len(urls) == 0 {
		return fmt.Errorf("%w: platform bundle requires at least one url", ErrInvalidManifest)
	}
	for _, u := range urls {
		if strings.IndexByte(u, 0) >= 0 || !utf8.ValidString(u) {
			return fmt.Errorf("%w: invalid bundle url %q", ErrInvalidManifest, u)
		}
	}
	if !isValidSHA256Hex(norm.SHA256) {
		return fmt.Errorf("%w: invalid bundle sha256 %q", ErrInvalidManifest, b.SHA256)
	}
	if norm.Size < 0 {
		return fmt.Errorf("%w: negative bundle size %d", ErrInvalidManifest, norm.Size)
	}
	for name, digest := range norm.Binaries {
		if _, err := CleanSafeRelPath(name); err != nil {
			return fmt.Errorf("%w: invalid binary name %q: %v", ErrInvalidManifest, name, err)
		}
		if !isValidSHA256Hex(digest) {
			return fmt.Errorf("%w: invalid binary %q sha256 %q", ErrInvalidManifest, name, digest)
		}
	}
	return nil
}

// Manifest is the canonical signed build-once release manifest.
type Manifest struct {
	Schema    int                       `json:"schema"`
	Version   string                    `json:"version"`
	Channel   string                    `json:"channel"`
	GitSHA    string                    `json:"git_sha"`
	BuiltAt   time.Time                 `json:"built_at"`
	MinProtoV int                       `json:"min_proto_v,omitempty"`
	Rollout   RolloutPolicy             `json:"rollout"`
	Platforms map[string]PlatformBundle `json:"platforms"`
	KeyID     string                    `json:"key_id,omitempty"`
	Signature []byte                    `json:"signature,omitempty"`
}

// Clone returns a deep copy of Manifest.
func (m Manifest) Clone() Manifest {
	out := m
	out.Version = strings.TrimSpace(m.Version)
	out.Channel = strings.TrimSpace(m.Channel)
	out.GitSHA = strings.TrimSpace(m.GitSHA)
	out.KeyID = strings.TrimSpace(m.KeyID)
	if !m.BuiltAt.IsZero() {
		out.BuiltAt = m.BuiltAt.UTC()
	}
	out.Rollout = m.Rollout.Clone()
	if len(m.Platforms) > 0 {
		out.Platforms = make(map[string]PlatformBundle, len(m.Platforms))
		for k, v := range m.Platforms {
			out.Platforms[strings.TrimSpace(k)] = v.Clone()
		}
	} else {
		out.Platforms = nil
	}
	if len(m.Signature) > 0 {
		out.Signature = append([]byte(nil), m.Signature...)
	} else {
		out.Signature = nil
	}
	return out
}

// ApplyDefaults normalizes m and populates schema and rollout defaults.
func (m *Manifest) ApplyDefaults() {
	if m == nil {
		return
	}
	if m.Schema == 0 {
		m.Schema = ManifestSchemaVersion
	}
	m.Version = strings.TrimSpace(m.Version)
	m.Channel = strings.TrimSpace(m.Channel)
	m.GitSHA = strings.TrimSpace(m.GitSHA)
	m.KeyID = strings.TrimSpace(m.KeyID)
	if !m.BuiltAt.IsZero() {
		m.BuiltAt = m.BuiltAt.UTC()
	}
	m.Rollout.ApplyDefaults()
	if len(m.Platforms) > 0 {
		norm := make(map[string]PlatformBundle, len(m.Platforms))
		for k, v := range m.Platforms {
			norm[strings.TrimSpace(k)] = v.Clone()
		}
		m.Platforms = norm
	} else {
		m.Platforms = nil
	}
}

// ValidateUnsigned validates all manifest fields other than Signature.
func (m Manifest) ValidateUnsigned() error {
	norm := m.Clone()
	norm.ApplyDefaults()
	if norm.Schema != ManifestSchemaVersion {
		return fmt.Errorf("%w: unsupported schema %d", ErrInvalidManifest, norm.Schema)
	}
	if err := ValidateVersion(norm.Version); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidManifest, err)
	}
	if !isSafeToken(norm.Channel, 64) {
		return fmt.Errorf("%w: invalid channel %q", ErrInvalidManifest, norm.Channel)
	}
	if norm.GitSHA == "" || !isSafeToken(norm.GitSHA, 64) {
		return fmt.Errorf("%w: invalid git_sha %q", ErrInvalidManifest, norm.GitSHA)
	}
	if norm.BuiltAt.IsZero() {
		return fmt.Errorf("%w: built_at is required", ErrInvalidManifest)
	}
	if norm.MinProtoV < 0 {
		return fmt.Errorf("%w: negative min_proto_v %d", ErrInvalidManifest, norm.MinProtoV)
	}
	if err := norm.Rollout.Validate(); err != nil {
		return err
	}
	if len(norm.Platforms) == 0 {
		return fmt.Errorf("%w: platforms must not be empty", ErrInvalidManifest)
	}
	for plat, bundle := range norm.Platforms {
		if !isValidPlatformKey(plat) {
			return fmt.Errorf("%w: invalid platform key %q (want os/arch)", ErrInvalidManifest, plat)
		}
		if err := bundle.Validate(); err != nil {
			return fmt.Errorf("platform %s: %w", plat, err)
		}
	}
	return nil
}

// Validate validates all manifest fields including presence and length of Signature.
func (m Manifest) Validate() error {
	if err := m.ValidateUnsigned(); err != nil {
		return err
	}
	if len(m.Signature) != 64 {
		return fmt.Errorf("%w: signature must be 64 bytes (got %d)", ErrInvalidManifest, len(m.Signature))
	}
	return nil
}

type canonicalManifestPayload struct {
	Schema    int                       `json:"schema"`
	Version   string                    `json:"version"`
	Channel   string                    `json:"channel"`
	GitSHA    string                    `json:"git_sha"`
	BuiltAt   string                    `json:"built_at"`
	MinProtoV int                       `json:"min_proto_v,omitempty"`
	Rollout   RolloutPolicy             `json:"rollout"`
	Platforms map[string]PlatformBundle `json:"platforms"`
	KeyID     string                    `json:"key_id,omitempty"`
}

// CanonicalJSON returns the deterministic canonical JSON encoding of the unsigned manifest.
func (m Manifest) CanonicalJSON() ([]byte, error) {
	norm := m.Clone()
	norm.ApplyDefaults()
	if err := norm.ValidateUnsigned(); err != nil {
		return nil, err
	}
	payload := canonicalManifestPayload{
		Schema:    norm.Schema,
		Version:   norm.Version,
		Channel:   norm.Channel,
		GitSHA:    norm.GitSHA,
		BuiltAt:   norm.BuiltAt.UTC().Format(time.RFC3339Nano),
		MinProtoV: norm.MinProtoV,
		Rollout:   norm.Rollout,
		Platforms: norm.Platforms,
		KeyID:     norm.KeyID,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("release: marshal canonical manifest: %w", err)
	}
	return raw, nil
}

// SigningBytes returns the domain-separated payload signed by Ed25519.
func (m Manifest) SigningBytes() ([]byte, error) {
	canon, err := m.CanonicalJSON()
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(ManifestSignDomain)+1+len(canon))
	out = append(out, ManifestSignDomain...)
	out = append(out, 0)
	out = append(out, canon...)
	return out, nil
}

// DigestSHA256 returns the SHA-256 hex digest of the canonical manifest JSON.
func (m Manifest) DigestSHA256() (string, error) {
	canon, err := m.CanonicalJSON()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:]), nil
}

// MarshalJSONIndent serializes a normalized manifest as pretty-printed JSON.
func (m Manifest) MarshalJSONIndent() ([]byte, error) {
	norm := m.Clone()
	norm.ApplyDefaults()
	raw, err := json.MarshalIndent(norm, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

// ParseManifestJSON parses JSON bytes into Manifest and applies defaults.
func ParseManifestJSON(data []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("%w: decode json: %v", ErrInvalidManifest, err)
	}
	m.ApplyDefaults()
	return m, nil
}

// ReleaseAnnouncement is a compact (<2KiB) notification frame sent over Comlink OpReleaseAnnounce.
type ReleaseAnnouncement struct {
	Op              string    `json:"op,omitempty"`
	Schema          int       `json:"schema"`
	Version         string    `json:"version"`
	Channel         string    `json:"channel"`
	GitSHA          string    `json:"git_sha,omitempty"`
	MinProtoV       int       `json:"min_proto_v,omitempty"`
	ManifestURL     string    `json:"manifest_url,omitempty"`
	ManifestSHA256  string    `json:"manifest_sha256"`
	BuiltAt         time.Time `json:"built_at"`
	Waves           []int     `json:"waves,omitempty"`
	SoakSeconds     int       `json:"soak_seconds,omitempty"`
	Mode            string    `json:"mode,omitempty"`
	DrainTimeoutSec int       `json:"drain_timeout_sec,omitempty"`
	KeyID           string    `json:"key_id,omitempty"`
	Signature       []byte    `json:"signature,omitempty"`
}

// NewReleaseAnnouncement builds a compact ReleaseAnnouncement from a verified or valid Manifest.
func NewReleaseAnnouncement(m Manifest, manifestURL string) (ReleaseAnnouncement, error) {
	norm := m.Clone()
	norm.ApplyDefaults()
	if err := norm.ValidateUnsigned(); err != nil {
		return ReleaseAnnouncement{}, err
	}
	digest, err := norm.DigestSHA256()
	if err != nil {
		return ReleaseAnnouncement{}, err
	}
	ann := ReleaseAnnouncement{
		Op:              OpReleaseAnnounce,
		Schema:          ManifestSchemaVersion,
		Version:         norm.Version,
		Channel:         norm.Channel,
		GitSHA:          norm.GitSHA,
		MinProtoV:       norm.MinProtoV,
		ManifestURL:     strings.TrimSpace(manifestURL),
		ManifestSHA256:  digest,
		BuiltAt:         norm.BuiltAt.UTC(),
		Waves:           append([]int(nil), norm.Rollout.Waves...),
		SoakSeconds:     norm.Rollout.SoakSeconds,
		Mode:            norm.Rollout.Mode,
		DrainTimeoutSec: norm.Rollout.DrainTimeoutSec,
		KeyID:           norm.KeyID,
	}
	if _, err := ann.MarshalCompact(); err != nil {
		return ReleaseAnnouncement{}, err
	}
	return ann, nil
}

// RolloutPolicy returns the announcement's rollout policy with defaults applied.
func (a ReleaseAnnouncement) RolloutPolicy() RolloutPolicy {
	p := RolloutPolicy{
		Waves:           append([]int(nil), a.Waves...),
		SoakSeconds:     a.SoakSeconds,
		Mode:            a.Mode,
		DrainTimeoutSec: a.DrainTimeoutSec,
	}
	p.ApplyDefaults()
	return p
}

// Clone returns a deep copy of ReleaseAnnouncement.
func (a ReleaseAnnouncement) Clone() ReleaseAnnouncement {
	out := a
	out.Op = strings.TrimSpace(a.Op)
	if out.Op == "" {
		out.Op = OpReleaseAnnounce
	}
	if out.Schema == 0 {
		out.Schema = ManifestSchemaVersion
	}
	out.Version = strings.TrimSpace(a.Version)
	out.Channel = strings.TrimSpace(a.Channel)
	out.GitSHA = strings.TrimSpace(a.GitSHA)
	out.ManifestURL = strings.TrimSpace(a.ManifestURL)
	out.ManifestSHA256 = strings.ToLower(strings.TrimSpace(a.ManifestSHA256))
	if !a.BuiltAt.IsZero() {
		out.BuiltAt = a.BuiltAt.UTC()
	}
	if len(a.Waves) > 0 {
		out.Waves = append([]int(nil), a.Waves...)
	} else {
		out.Waves = nil
	}
	p := RolloutPolicy{
		Waves:           out.Waves,
		SoakSeconds:     out.SoakSeconds,
		Mode:            out.Mode,
		DrainTimeoutSec: out.DrainTimeoutSec,
	}
	p.ApplyDefaults()
	out.Mode = p.Mode
	out.DrainTimeoutSec = p.DrainTimeoutSec
	out.KeyID = strings.TrimSpace(a.KeyID)
	if len(a.Signature) > 0 {
		out.Signature = append([]byte(nil), a.Signature...)
	} else {
		out.Signature = nil
	}
	return out
}

// Validate checks ReleaseAnnouncement invariants (excluding signature).
func (a ReleaseAnnouncement) Validate() error {
	norm := a.Clone()
	if norm.Op != OpReleaseAnnounce {
		return fmt.Errorf("%w: unexpected op %q", ErrInvalidAnnouncement, norm.Op)
	}
	if norm.Schema != ManifestSchemaVersion {
		return fmt.Errorf("%w: unsupported schema %d", ErrInvalidAnnouncement, norm.Schema)
	}
	if err := ValidateVersion(norm.Version); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidAnnouncement, err)
	}
	if !isSafeToken(norm.Channel, 64) {
		return fmt.Errorf("%w: invalid channel %q", ErrInvalidAnnouncement, norm.Channel)
	}
	if norm.GitSHA != "" && !isSafeToken(norm.GitSHA, 64) {
		return fmt.Errorf("%w: invalid git_sha %q", ErrInvalidAnnouncement, norm.GitSHA)
	}
	if !isValidSHA256Hex(norm.ManifestSHA256) {
		return fmt.Errorf("%w: invalid manifest_sha256 %q", ErrInvalidAnnouncement, norm.ManifestSHA256)
	}
	if strings.IndexByte(norm.ManifestURL, 0) >= 0 || !utf8.ValidString(norm.ManifestURL) {
		return fmt.Errorf("%w: invalid manifest_url", ErrInvalidAnnouncement)
	}
	if err := norm.RolloutPolicy().Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidAnnouncement, err)
	}
	if norm.BuiltAt.IsZero() {
		return fmt.Errorf("%w: built_at is required", ErrInvalidAnnouncement)
	}
	return nil
}

// SigningBytes returns the domain-separated payload for Ed25519 announcement signing.
func (a ReleaseAnnouncement) SigningBytes() ([]byte, error) {
	norm := a.Clone()
	if err := norm.Validate(); err != nil {
		return nil, err
	}
	payload := struct {
		Op              string `json:"op"`
		Schema          int    `json:"schema"`
		Version         string `json:"version"`
		Channel         string `json:"channel"`
		GitSHA          string `json:"git_sha,omitempty"`
		MinProtoV       int    `json:"min_proto_v,omitempty"`
		ManifestURL     string `json:"manifest_url,omitempty"`
		ManifestSHA256  string `json:"manifest_sha256"`
		BuiltAt         string `json:"built_at"`
		Waves           []int  `json:"waves,omitempty"`
		SoakSeconds     int    `json:"soak_seconds,omitempty"`
		Mode            string `json:"mode"`
		DrainTimeoutSec int    `json:"drain_timeout_sec"`
		KeyID           string `json:"key_id,omitempty"`
	}{
		Op:              norm.Op,
		Schema:          norm.Schema,
		Version:         norm.Version,
		Channel:         norm.Channel,
		GitSHA:          norm.GitSHA,
		MinProtoV:       norm.MinProtoV,
		ManifestURL:     norm.ManifestURL,
		ManifestSHA256:  norm.ManifestSHA256,
		BuiltAt:         norm.BuiltAt.UTC().Format(time.RFC3339Nano),
		Waves:           norm.Waves,
		SoakSeconds:     norm.SoakSeconds,
		Mode:            norm.Mode,
		DrainTimeoutSec: norm.DrainTimeoutSec,
		KeyID:           norm.KeyID,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(AnnouncementSignDomain)+1+len(raw))
	out = append(out, AnnouncementSignDomain...)
	out = append(out, 0)
	out = append(out, raw...)
	return out, nil
}

// MarshalCompact encodes ReleaseAnnouncement as compact JSON and guarantees len < MaxAnnouncementBytes (2 KiB).
func (a ReleaseAnnouncement) MarshalCompact() ([]byte, error) {
	norm := a.Clone()
	if err := norm.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(norm)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal: %v", ErrInvalidAnnouncement, err)
	}
	if len(raw) >= MaxAnnouncementBytes {
		return nil, fmt.Errorf("%w: encoded size %d bytes reaches/exceeds %d-byte limit", ErrInvalidAnnouncement, len(raw), MaxAnnouncementBytes)
	}
	return raw, nil
}

// ParseReleaseAnnouncement decodes a compact ReleaseAnnouncement and enforces <2KiB size and field invariants.
func ParseReleaseAnnouncement(data []byte) (ReleaseAnnouncement, error) {
	if len(data) == 0 || len(data) >= MaxAnnouncementBytes {
		return ReleaseAnnouncement{}, fmt.Errorf("%w: payload size %d outside (0, %d)", ErrInvalidAnnouncement, len(data), MaxAnnouncementBytes)
	}
	var a ReleaseAnnouncement
	if err := json.Unmarshal(data, &a); err != nil {
		return ReleaseAnnouncement{}, fmt.Errorf("%w: decode json: %v", ErrInvalidAnnouncement, err)
	}
	a = a.Clone()
	if err := a.Validate(); err != nil {
		return ReleaseAnnouncement{}, err
	}
	return a, nil
}

// parsedVersion represents a SemVer/CalVer numeric tuple with optional pre-release identifiers.
type parsedVersion struct {
	nums       []uint64
	prerelease []string
}

// ValidateVersion checks that raw is a valid, safe release version string suitable
// for both SemVer comparison and directory names under versions/<ver>.
func ValidateVersion(raw string) error {
	_, err := parseVersion(raw)
	return err
}

func parseVersion(raw string) (parsedVersion, error) {
	v := strings.TrimSpace(raw)
	if v == "" || len(v) > 128 {
		return parsedVersion{}, fmt.Errorf("%w: %q", ErrInvalidVersion, raw)
	}
	if strings.ContainsAny(v, "/\\\x00 \t\r\n") || v == "." || v == ".." || strings.Contains(v, "..") {
		return parsedVersion{}, fmt.Errorf("%w: unsafe characters in %q", ErrInvalidVersion, raw)
	}
	core := strings.TrimPrefix(v, "v")
	if core == "" {
		return parsedVersion{}, fmt.Errorf("%w: %q", ErrInvalidVersion, raw)
	}
	if idx := strings.IndexByte(core, '+'); idx >= 0 {
		build := core[idx+1:]
		if build == "" {
			return parsedVersion{}, fmt.Errorf("%w: empty build metadata in %q", ErrInvalidVersion, raw)
		}
		core = core[:idx]
	}
	var pre []string
	if idx := strings.IndexByte(core, '-'); idx >= 0 {
		prePart := core[idx+1:]
		if prePart == "" {
			return parsedVersion{}, fmt.Errorf("%w: empty prerelease in %q", ErrInvalidVersion, raw)
		}
		pre = strings.Split(prePart, ".")
		for _, id := range pre {
			if id == "" || !isValidVersionIdent(id) {
				return parsedVersion{}, fmt.Errorf("%w: invalid prerelease identifier %q in %q", ErrInvalidVersion, id, raw)
			}
		}
		core = core[:idx]
	}
	parts := strings.Split(core, ".")
	if len(parts) == 0 || len(parts) > 8 {
		return parsedVersion{}, fmt.Errorf("%w: invalid numeric core in %q", ErrInvalidVersion, raw)
	}
	nums := make([]uint64, len(parts))
	for i, part := range parts {
		if part == "" || (len(part) > 1 && part[0] == '0') {
			return parsedVersion{}, fmt.Errorf("%w: invalid numeric segment %q in %q", ErrInvalidVersion, part, raw)
		}
		n, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return parsedVersion{}, fmt.Errorf("%w: non-numeric segment %q in %q", ErrInvalidVersion, part, raw)
		}
		nums[i] = n
	}
	return parsedVersion{nums: nums, prerelease: pre}, nil
}

// CompareVersions compares two release versions using SemVer 2.0.0 ordering
// (supporting multi-segment CalVer numeric cores too). Returns -1, 0, or +1.
func CompareVersions(a, b string) (int, error) {
	pa, err := parseVersion(a)
	if err != nil {
		return 0, err
	}
	pb, err := parseVersion(b)
	if err != nil {
		return 0, err
	}
	maxLen := max(len(pa.nums), len(pb.nums))
	for i := 0; i < maxLen; i++ {
		var va, vb uint64
		if i < len(pa.nums) {
			va = pa.nums[i]
		}
		if i < len(pb.nums) {
			vb = pb.nums[i]
		}
		if va < vb {
			return -1, nil
		}
		if va > vb {
			return 1, nil
		}
	}
	// Release version > prerelease version.
	if len(pa.prerelease) == 0 && len(pb.prerelease) == 0 {
		return 0, nil
	}
	if len(pa.prerelease) == 0 {
		return 1, nil
	}
	if len(pb.prerelease) == 0 {
		return -1, nil
	}
	minPre := min(len(pa.prerelease), len(pb.prerelease))
	for i := 0; i < minPre; i++ {
		cmp := comparePrereleaseIdent(pa.prerelease[i], pb.prerelease[i])
		if cmp != 0 {
			return cmp, nil
		}
	}
	if len(pa.prerelease) < len(pb.prerelease) {
		return -1, nil
	}
	if len(pa.prerelease) > len(pb.prerelease) {
		return 1, nil
	}
	return 0, nil
}

func comparePrereleaseIdent(a, b string) int {
	na, erra := strconv.ParseUint(a, 10, 64)
	nb, errb := strconv.ParseUint(b, 10, 64)
	aNum := erra == nil && (len(a) == 1 || a[0] != '0')
	bNum := errb == nil && (len(b) == 1 || b[0] != '0')
	switch {
	case aNum && bNum:
		if na < nb {
			return -1
		}
		if na > nb {
			return 1
		}
		return 0
	case aNum && !bNum:
		// Numeric identifiers always have lower precedence than non-numeric.
		return -1
	case !aNum && bNum:
		return 1
	default:
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	}
}

// CheckMonotonicUpgrade enforces the monotonic anti-rollback guard against floorVersion.
// When floorVersion is empty, candidateVersion only needs to be valid.
// When allowEqual is false, candidateVersion must be strictly greater than floorVersion.
func CheckMonotonicUpgrade(floorVersion, candidateVersion string, allowEqual bool) error {
	if err := ValidateVersion(candidateVersion); err != nil {
		return err
	}
	floor := strings.TrimSpace(floorVersion)
	if floor == "" {
		return nil
	}
	cmp, err := CompareVersions(candidateVersion, floor)
	if err != nil {
		return err
	}
	if cmp < 0 || (!allowEqual && cmp == 0) {
		return fmt.Errorf("%w: candidate %q does not advance past floor %q", ErrRollbackRejected, candidateVersion, floor)
	}
	return nil
}

// CleanSafeRelPath validates a relative POSIX path inside a release bundle,
// rejecting empty, absolute, backslash, NUL, and ".." traversal segments.
func CleanSafeRelPath(raw string) (string, error) {
	if raw == "" || strings.IndexByte(raw, 0) >= 0 || strings.ContainsRune(raw, '\\') {
		return "", errors.New("unsafe path characters")
	}
	if strings.HasPrefix(raw, "/") {
		return "", errors.New("absolute path forbidden")
	}
	segs := strings.Split(raw, "/")
	for _, seg := range segs {
		if seg == ".." {
			return "", errors.New("path traversal segment '..' forbidden")
		}
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", errors.New("invalid cleaned path")
	}
	return cleaned, nil
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
		if !isHex {
			return false
		}
	}
	return true
}

func isSafeToken(s string, maxLen int) bool {
	if s == "" || len(s) > maxLen || !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'
		if !ok {
			return false
		}
	}
	return true
}

func isValidVersionIdent(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

func isValidPlatformKey(s string) bool {
	parts := strings.Split(s, "/")
	if len(parts) != 2 {
		return false
	}
	return isSafeToken(parts[0], 32) && isSafeToken(parts[1], 32)
}

func hasStringCI(list []string, target string) bool {
	return slices.ContainsFunc(list, func(item string) bool {
		return strings.EqualFold(strings.TrimSpace(item), target)
	})
}
