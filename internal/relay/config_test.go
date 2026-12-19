package relay

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func writeTempConfigFile(t *testing.T, dir, name, content string, mode os.FileMode) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write config %s: %v", p, err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatalf("chmod config %s: %v", p, err)
	}
	return p
}

const validSampleYAML = `
public_url: https://relay.example.com/
providers:
  oidc:
    - id: google
      issuer: https://accounts.google.com
      client_id: cid-google
      client_secret: sec-google
  github:
    client_id: cid-gh
    client_secret: sec-gh
users:
  - provider: google
    sub: sub-123
    email: Alice@Example.com
    scopes: [mcp:read, mcp:coord]
    peers: [peer-alpha]
`

func TestLoadConfig_ValidAndWarnings(t *testing.T) {
	dir := t.TempDir()
	strictPath := writeTempConfigFile(t, dir, "relay.yaml", validSampleYAML, 0o600)

	cfg, warnings, err := LoadConfig(strictPath)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("expected 0 warnings for 0600 explicit peer config, got %v", warnings)
	}
	if cfg.PublicURL != "https://relay.example.com" {
		t.Fatalf("expected trailing slash trimmed on PublicURL, got %q", cfg.PublicURL)
	}

	// Loose permissions (0644) and wildcard peers:["*"] alongside a concrete bridge peer produce warnings.
	concretePeer := strings.Repeat("a", 128)
	warnYAML := strings.ReplaceAll(validSampleYAML, "peers: [peer-alpha]", `peers: ["*", "`+concretePeer+`"]`)
	loosePath := writeTempConfigFile(t, dir, "loose.yaml", warnYAML, 0o644)
	warnings, err = ValidateConfig(loosePath)
	if err != nil {
		t.Fatalf("ValidateConfig failed: %v", err)
	}
	joined := strings.Join(warnings, "\n")
	if !strings.Contains(joined, "loose permissions") {
		t.Fatalf("expected loose permissions warning, got %v", warnings)
	}
	if !strings.Contains(joined, `peers: ["*"]`) {
		t.Fatalf("expected wildcard peers warning, got %v", warnings)
	}

	// Bare peers:["*"] or peers:["*", "slug"] without any concrete 128-char bridge peer must fail fail-fast.
	for _, badPeers := range []string{`peers: ["*"]`, `peers: ["*", "peer-alpha"]`} {
		badYAML := strings.ReplaceAll(validSampleYAML, "peers: [peer-alpha]", badPeers)
		badPath := writeTempConfigFile(t, dir, "bare-wildcard.yaml", badYAML, 0o600)
		if _, err := ValidateConfig(badPath); err == nil {
			t.Fatalf("expected ValidateConfig to reject %s without concrete bridge peers", badPeers)
		}
	}
}

func TestLoadConfig_ValidationRejections(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "unknown top-level field",
			yaml: validSampleYAML + "\nbogus_field: true\n",
		},
		{
			name: "unknown nested user field",
			yaml: validSampleYAML + "    unknown_rule_key: 1\n",
		},
		{
			name: "http public_url without insecure_dev_loopback",
			yaml: strings.ReplaceAll(validSampleYAML, "https://relay.example.com/", "http://127.0.0.1:8080"),
		},
		{
			name: "http public_url non-loopback even with insecure_dev_loopback",
			yaml: "insecure_dev_loopback: true\n" + strings.ReplaceAll(validSampleYAML, "https://relay.example.com/", "http://relay.example.com"),
		},
		{
			name: "http idp url rejected even with insecure_dev_loopback",
			yaml: "insecure_dev_loopback: true\n" + strings.ReplaceAll(validSampleYAML, "https://accounts.google.com", "http://127.0.0.1:9000"),
		},
		{
			name: "http github base_url rejected",
			yaml: validSampleYAML + "\n", // checked via custom replace below
		},
		{
			name: "empty users",
			yaml: `
public_url: https://relay.example.com
providers:
  github:
    client_id: cid
    client_secret: sec
users: []
`,
		},
		{
			name: "empty providers",
			yaml: `
public_url: https://relay.example.com
providers: {}
users:
  - email: a@example.com
    scopes: [mcp:read]
`,
		},
		{
			name: "user missing both sub and email",
			yaml: `
public_url: https://relay.example.com
providers:
  github:
    client_id: cid
    client_secret: sec
users:
  - scopes: [mcp:read]
`,
		},
		{
			name: "user invalid scope",
			yaml: `
public_url: https://relay.example.com
providers:
  github:
    client_id: cid
    client_secret: sec
users:
  - sub: "123"
    scopes: [mcp:read, admin:all]
`,
		},
		{
			name: "oidc disallowed alg none",
			yaml: `
public_url: https://relay.example.com
providers:
  oidc:
    - id: g
      issuer: https://idp.example.com
      client_id: cid
      client_secret: sec
      allowed_algs: [none]
users:
  - sub: "123"
    scopes: [mcp:read]
`,
		},
	}
	cases[5].yaml = strings.ReplaceAll(validSampleYAML, "client_secret: sec-gh", "client_secret: sec-gh\n    base_url: http://github.local")

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := ParseConfig([]byte(tc.yaml)); err == nil {
				t.Fatalf("expected ParseConfig to reject %s", tc.name)
			}
		})
	}

	// Verify insecure_dev_loopback + loopback http IS allowed for PublicURL.
	devYAML := "insecure_dev_loopback: true\n" + strings.ReplaceAll(validSampleYAML, "https://relay.example.com/", "http://127.0.0.1:8080")
	cfg, _, err := ParseConfig([]byte(devYAML))
	if err != nil {
		t.Fatalf("expected insecure_dev_loopback + loopback http PublicURL to succeed: %v", err)
	}
	if !cfg.IsInsecureLoopbackMode() {
		t.Fatal("expected IsInsecureLoopbackMode() == true")
	}
}

func TestConfig_MatchUser(t *testing.T) {
	cfg, _, err := ParseConfig([]byte(`
public_url: https://relay.example.com
providers:
  oidc:
    - id: google
      issuer: https://accounts.google.com
      client_id: cid
      client_secret: sec
users:
  - id: email-rule
    email: alice@example.com
    scopes: [mcp:read]
  - id: sub-rule
    sub: sub-immutable-1
    email: old-alice@example.com
    scopes: [mcp:read, mcp:coord]
    peers: [p1]
`))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}

	// Prefer immutable Sub even though Email rule appears first!
	matched, ok := cfg.MatchUser(VerifiedIdentity{
		Provider:      "google",
		Subject:       "sub-immutable-1",
		Email:         "alice@example.com",
		EmailVerified: true,
	})
	if !ok {
		t.Fatal("expected MatchUser to succeed")
	}
	if matched.UserID != "sub-rule" {
		t.Fatalf("expected sub-rule to be preferred over email-rule, got %q", matched.UserID)
	}
	if !slicesContains(matched.Scopes, ScopeCoord) {
		t.Fatalf("expected sub-rule scopes [mcp:read mcp:coord], got %v", matched.Scopes)
	}

	// Case-insensitive Email match ONLY when EmailVerified == true.
	matched, ok = cfg.MatchUser(VerifiedIdentity{
		Provider:      "google",
		Subject:       "other-sub",
		Email:         "ALICE@Example.COM",
		EmailVerified: true,
	})
	if !ok || matched.UserID != "email-rule" {
		t.Fatalf("expected verified email match for email-rule, got ok=%v user=%+v", ok, matched)
	}

	// Reject unverified email.
	if _, ok := cfg.MatchUser(VerifiedIdentity{
		Provider:      "google",
		Subject:       "other-sub",
		Email:         "alice@example.com",
		EmailVerified: false,
	}); ok {
		t.Fatal("must reject email match when EmailVerified == false")
	}

	// Do NOT fall back to Email on a rule that explicitly pins a different Sub.
	if _, ok := cfg.MatchUser(VerifiedIdentity{
		Provider:      "google",
		Subject:       "different-sub",
		Email:         "old-alice@example.com",
		EmailVerified: true,
	}); ok {
		t.Fatal("must not match Sub-pinned rule by email when Subject differs")
	}
}

func TestPolicyStore_AtomicReloadAndSIGHUP(t *testing.T) {
	dir := t.TempDir()
	path := writeTempConfigFile(t, dir, "relay.yaml", validSampleYAML, 0o600)

	ps, _, err := NewPolicyStore(path)
	if err != nil {
		t.Fatalf("NewPolicyStore: %v", err)
	}

	// Invalid reload must preserve prior config.
	if err := os.WriteFile(path, []byte("invalid: [yaml\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.Reload(); err == nil {
		t.Fatal("expected Reload on corrupt YAML to fail")
	}
	if got := ps.Config().PublicURL; got != "https://relay.example.com" {
		t.Fatalf("expected prior config preserved, got %q", got)
	}

	// Valid reload via SIGHUP updates atomically while concurrent readers run.
	updatedYAML := strings.ReplaceAll(validSampleYAML, "sub: sub-123", "sub: sub-999")
	if err := os.WriteFile(path, []byte(updatedYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloadedCh := make(chan error, 1)
	go ps.WatchSIGHUP(ctx, func(_ []string, err error) {
		select {
		case reloadedCh <- err:
		default:
		}
	})

	// Give signal.Notify a moment to register before sending SIGHUP.
	time.Sleep(25 * time.Millisecond)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = ps.Config().PublicURL
				_, _ = ps.MatchUser(VerifiedIdentity{Provider: "google", Subject: "sub-999"})
			}
		}()
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}
	select {
	case rErr := <-reloadedCh:
		if rErr != nil {
			t.Fatalf("SIGHUP reload failed: %v", rErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SIGHUP reload")
	}
	wg.Wait()

	if _, ok := ps.MatchUser(VerifiedIdentity{Provider: "google", Subject: "sub-999"}); !ok {
		t.Fatal("expected reloaded policy to match sub-999")
	}
	if _, ok := ps.MatchUser(VerifiedIdentity{Provider: "google", Subject: "sub-123"}); ok {
		t.Fatal("expected old sub-123 to no longer match after reload")
	}
}

func slicesContains(s []string, target string) bool {
	for _, x := range s {
		if x == target {
			return true
		}
	}
	return false
}
