package release

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"
)

func sampleManifest(t *testing.T) Manifest {
	t.Helper()
	return Manifest{
		Schema:    ManifestSchemaVersion,
		Version:   "v1.3.0",
		Channel:   "stable",
		GitSHA:    "deadbeef1234",
		BuiltAt:   time.Date(2026, 12, 12, 22, 0, 0, 123456000, time.FixedZone("EST", -5*3600)),
		MinProtoV: 2,
		Rollout: RolloutPolicy{
			Waves:       []int{1, 25, 50, 100},
			SoakSeconds: 300,
		},
		Platforms: map[string]PlatformBundle{
			"linux/amd64": {
				URL:    "https://releases.example.com/v1.3.0/nectere-v1.3.0-linux-amd64.tar.gz",
				URLs:   []string{"gs://example-releases/v1.3.0/nectere-v1.3.0-linux-amd64.tar.gz"},
				SHA256: strings.Repeat("a", 64),
				Size:   1024,
				Binaries: map[string]string{
					"nectere-exec":     strings.Repeat("b", 64),
					"nectere-actuator": strings.Repeat("b", 64),
				},
			},
			"darwin/arm64": {
				URL:    "https://releases.example.com/v1.3.0/nectere-v1.3.0-darwin-arm64.tar.gz",
				SHA256: strings.Repeat("c", 64),
				Size:   2048,
				Binaries: map[string]string{
					"nectere-exec": strings.Repeat("d", 64),
				},
			},
		},
	}
}

func TestManifestDefaultsAndCanonicalJSON(t *testing.T) {
	m := sampleManifest(t)
	m.Schema = 0 // Verify default schema=1 applied.
	m.ApplyDefaults()

	if m.Schema != 1 {
		t.Fatalf("Schema = %d, want 1", m.Schema)
	}
	if m.Rollout.Mode != RolloutModeGracefulThenRequeue {
		t.Fatalf("Rollout.Mode = %q, want %q", m.Rollout.Mode, RolloutModeGracefulThenRequeue)
	}
	if m.Rollout.DrainTimeoutSec != DefaultDrainTimeoutSec {
		t.Fatalf("Rollout.DrainTimeoutSec = %d, want %d", m.Rollout.DrainTimeoutSec, DefaultDrainTimeoutSec)
	}
	if m.BuiltAt.Location() != time.UTC {
		t.Fatalf("BuiltAt location = %v, want UTC", m.BuiltAt.Location())
	}

	canon1, err := m.CanonicalJSON()
	if err != nil {
		t.Fatalf("CanonicalJSON() error = %v", err)
	}

	// Unmarshal & re-canonicalize to ensure JSON roundtrip produces identical bytes.
	pretty, err := m.MarshalJSONIndent()
	if err != nil {
		t.Fatalf("MarshalJSONIndent() error = %v", err)
	}
	roundtrip, err := ParseManifestJSON(pretty)
	if err != nil {
		t.Fatalf("ParseManifestJSON() error = %v", err)
	}
	canon2, err := roundtrip.CanonicalJSON()
	if err != nil {
		t.Fatalf("roundtrip.CanonicalJSON() error = %v", err)
	}
	if !bytes.Equal(canon1, canon2) {
		t.Fatalf("canonical JSON mismatch across roundtrip:\n1: %s\n2: %s", canon1, canon2)
	}
}

func TestManifestValidationRejectsInvalidFields(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Manifest)
	}{
		{"bad_schema", func(m *Manifest) { m.Schema = 2 }},
		{"bad_version_traversal", func(m *Manifest) { m.Version = "../1.0.0" }},
		{"bad_version_leading_zero", func(m *Manifest) { m.Version = "01.2.3" }},
		{"bad_channel", func(m *Manifest) { m.Channel = "../prod" }},
		{"missing_git_sha", func(m *Manifest) { m.GitSHA = "" }},
		{"zero_built_at", func(m *Manifest) { m.BuiltAt = time.Time{} }},
		{"negative_proto", func(m *Manifest) { m.MinProtoV = -1 }},
		{"bad_rollout_mode", func(m *Manifest) { m.Rollout.Mode = "yolo" }},
		{"negative_drain", func(m *Manifest) { m.Rollout.DrainTimeoutSec = -1 }},
		{"negative_soak", func(m *Manifest) { m.Rollout.SoakSeconds = -5 }},
		{"non_monotonic_waves", func(m *Manifest) { m.Rollout.Waves = []int{50, 10} }},
		{"out_of_range_wave", func(m *Manifest) { m.Rollout.Waves = []int{101} }},
		{"empty_platforms", func(m *Manifest) { m.Platforms = nil }},
		{"bad_platform_key", func(m *Manifest) { m.Platforms["linux"] = m.Platforms["linux/amd64"] }},
		{"missing_bundle_url", func(m *Manifest) {
			b := m.Platforms["linux/amd64"]
			b.URL = ""
			b.URLs = nil
			m.Platforms["linux/amd64"] = b
		}},
		{"bad_bundle_sha", func(m *Manifest) {
			b := m.Platforms["linux/amd64"]
			b.SHA256 = "not-hex"
			m.Platforms["linux/amd64"] = b
		}},
		{"bad_binary_name", func(m *Manifest) {
			b := m.Platforms["linux/amd64"]
			b.Binaries["../evil"] = strings.Repeat("a", 64)
			m.Platforms["linux/amd64"] = b
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := sampleManifest(t)
			tc.mutate(&m)
			if err := m.ValidateUnsigned(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestPlatformBundleAllURLsDeduplicates(t *testing.T) {
	b := PlatformBundle{
		URL: "https://a.example.com/x.tar.gz",
		URLs: []string{
			" https://a.example.com/x.tar.gz ",
			"gs://bucket/x.tar.gz",
			"",
			"gs://bucket/x.tar.gz",
		},
	}
	got := b.AllURLs()
	want := []string{"https://a.example.com/x.tar.gz", "gs://bucket/x.tar.gz"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("AllURLs() = %v, want %v", got, want)
	}
}

func TestVersionComparisonAndAntiRollback(t *testing.T) {
	ordered := []string{
		"1.0.0-1",
		"1.0.0-alpha",
		"1.0.0-alpha.1",
		"1.0.0-beta",
		"1.0.0-rc.1",
		"1.0.0",
		"v1.0.1",
		"1.2.0+build.99",
		"1.10.0",
		"2.0.0",
		"2026.12.12.1",
	}
	for i := 0; i < len(ordered); i++ {
		for j := 0; j < len(ordered); j++ {
			cmp, err := CompareVersions(ordered[i], ordered[j])
			if err != nil {
				t.Fatalf("CompareVersions(%q, %q) err = %v", ordered[i], ordered[j], err)
			}
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if cmp != want {
				t.Fatalf("CompareVersions(%q, %q) = %d, want %d", ordered[i], ordered[j], cmp, want)
			}
		}
	}

	if err := CheckMonotonicUpgrade("v1.3.0", "v1.3.1", false); err != nil {
		t.Fatalf("expected upgrade v1.3.0 -> v1.3.1 to pass: %v", err)
	}
	if err := CheckMonotonicUpgrade("v1.3.0", "v1.2.9", false); !errors.Is(err, ErrRollbackRejected) {
		t.Fatalf("expected ErrRollbackRejected on downgrade, got %v", err)
	}
	if err := CheckMonotonicUpgrade("v1.3.0", "1.3.0", false); !errors.Is(err, ErrRollbackRejected) {
		t.Fatalf("expected ErrRollbackRejected on equal version when allowEqual=false, got %v", err)
	}
	if err := CheckMonotonicUpgrade("v1.3.0", "1.3.0", true); err != nil {
		t.Fatalf("expected equal version allowed when allowEqual=true: %v", err)
	}
}

func TestReleaseAnnouncementCompactBudget(t *testing.T) {
	_, priv, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair() error = %v", err)
	}
	m := sampleManifest(t)
	signedM, err := SignManifest(m, priv)
	if err != nil {
		t.Fatalf("SignManifest() error = %v", err)
	}

	ann, err := NewReleaseAnnouncement(signedM, "https://releases.example.com/stable/release-manifest.json")
	if err != nil {
		t.Fatalf("NewReleaseAnnouncement() error = %v", err)
	}
	signedAnn, err := SignAnnouncement(ann, priv)
	if err != nil {
		t.Fatalf("SignAnnouncement() error = %v", err)
	}

	wire, err := signedAnn.MarshalCompact()
	if err != nil {
		t.Fatalf("MarshalCompact() error = %v", err)
	}
	if len(wire) >= MaxAnnouncementBytes {
		t.Fatalf("encoded announcement %d bytes exceeds <%d budget", len(wire), MaxAnnouncementBytes)
	}
	decoded, err := ParseReleaseAnnouncement(wire)
	if err != nil {
		t.Fatalf("ParseReleaseAnnouncement() error = %v", err)
	}
	if decoded.Version != "v1.3.0" || decoded.Op != OpReleaseAnnounce {
		t.Fatalf("unexpected decoded announcement: %+v", decoded)
	}

	// Reject oversized announcement >= 2KiB.
	huge := signedAnn.Clone()
	huge.ManifestURL = "https://releases.example.com/" + strings.Repeat("a", MaxAnnouncementBytes)
	if _, err := huge.MarshalCompact(); !errors.Is(err, ErrInvalidAnnouncement) {
		t.Fatalf("expected ErrInvalidAnnouncement for oversized payload, got %v", err)
	}
	if _, err := ParseReleaseAnnouncement(bytes.Repeat([]byte("a"), MaxAnnouncementBytes)); !errors.Is(err, ErrInvalidAnnouncement) {
		t.Fatalf("expected ErrInvalidAnnouncement on oversized raw parse, got %v", err)
	}
}
