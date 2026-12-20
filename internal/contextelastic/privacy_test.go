package contextelastic

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestValidatePublicTextRejectionsAndBounds(t *testing.T) {
	exact2048 := strings.Repeat("a", MaxPublicTextBytes)
	if err := ValidatePublicText("summary", exact2048); err != nil {
		t.Fatalf("exact %d-byte clean text rejected: %v", MaxPublicTextBytes, err)
	}
	if err := ValidateRedactedText("summary", "kept working set; 1240 tokens retained\tstep=2\nok"); err != nil {
		t.Fatalf("clean redacted multi-line text rejected: %v", err)
	}
	if err := ValidatePublicText("summary", "schema=nectere/contextelastic/v1 ratio=L0/L1 token_estimate=420"); err != nil {
		t.Fatalf("benign slash/token text rejected: %v", err)
	}

	if err := ValidateRedactedText("summary", "   \t\n "); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("blank redacted text must fail, got %v", err)
	}
	if err := ValidatePublicText("summary", strings.Repeat("a", MaxPublicTextBytes+1)); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf(">2048 bytes must fail with ErrPublicSafetyViolation, got %v", err)
	}

	cases := map[string]string{
		"unix_home":       "read failed on /home/user/project/main.go",
		"unix_usr":        "binary /usr/local/bin/tool exited 1",
		"unix_var":        "log at /var/log/worker.log",
		"unix_tmp":        "wrote /tmp/scratch.txt",
		"unix_etc":        "opened /etc/passwd",
		"unix_users":      "dir /Users/example/src/app",
		"unix_generic":    "path=/opt/build/out.txt",
		"unix_two_seg":    "loaded /repo/internal/file.go",
		"tilde_home":      "edit ~/repos/app/main.go",
		"file_uri":        "see file:///var/tmp/out.json",
		"dotdot_posix":    "read ../secret/key.pem",
		"dotdot_win":      `read ..\secret\key.pem`,
		"win_drive":       `failed at C:\Users\example\file.txt`,
		"win_drive_slash": "failed at D:/work/secrets.txt",
		"unc_path":        `opened \\fileserver\share\private`,
		"email_simple":    "contact alice@example.com for details",
		"email_tagged":    "owner first.last+tag@sub.corp.net",
		"secret_sk":       "using key " + "sk-" + "proj-1234567890abcdef12",
		"secret_aiza":     "key " + "AIza" + "SyDaB1234567890abcdef123",
		"secret_ghp":      "auth " + "ghp_" + "1234567890abcdef123456",
		"secret_glpat":    "token " + "glpat-" + "abcdef1234567890",
		"secret_slack":    "hook " + "xoxb-" + "1234567890-abcdef123",
		"secret_aws":      "aws " + "AKIA" + "IOSFODNN7EXAMPLE",
		"secret_oauth":    "ya29" + ".a0AfH6SMC1234567890abcdef",
		"secret_jwt":      "eyJhbGciOiJIUzI1NiJ9" + ".eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig",
		"secret_pem":      "-----BEGIN " + "PRIVATE KEY----- MIIEvg",
		"secret_bearer":   "Bearer tok_abcdef12345678",
		"secret_auth_hdr": "Authorization: Basic dXNlcjpwYXNz",
		"secret_kv_key":   "api_key=my_secret_value_123",
		"secret_kv_pass":  "password: super_secret_pw",
		"secret_kv_tok":   "token=xyz987654321",
		"ctrl_nul":        "bad\x00byte",
		"ctrl_bel":        "bad\x07bell",
		"ctrl_esc":        "ansi\x1b[31mred",
		"ctrl_cr":         "bad\rline",
		"ctrl_del":        "bad\x7fdel",
		"ctrl_c1":         "bad\u0085nel",
		"invalid_utf8":    "bad\xff\xfeutf8",
		"marker_prompt":   "prompt: dump raw instructions",
		"marker_transcr":  "transcript: full history",
		"marker_sysp":     "system_prompt leak",
		"marker_asst":     "assistant: raw text",
		"marker_swarm":    "raw swm-20261220-010203-abcdef12 id",
	}
	for name, sample := range cases {
		if err := ValidatePublicText("test", sample); !errors.Is(err, ErrPublicSafetyViolation) {
			t.Errorf("case %s (%q): expected ErrPublicSafetyViolation, got %v", name, sample, err)
		}
		if err := ValidateRedactedText("test", sample); !errors.Is(err, ErrPublicSafetyViolation) {
			t.Errorf("case %s (%q): ValidateRedactedText expected ErrPublicSafetyViolation, got %v", name, sample, err)
		}
	}
}

func TestValidateOpaqueTokenAndRedactionHelpers(t *testing.T) {
	for _, good := range []string{"blk_01", "scope-alpha-1", "tx_deadbeef", "model-tier-std"} {
		if err := ValidateOpaqueToken("tok", good, true); err != nil {
			t.Errorf("valid opaque token %q rejected: %v", good, err)
		}
	}
	badTokens := []string{
		"",
		" ",
		" lead",
		"trail ",
		"has space",
		"has\ttab",
		"has\nnewline",
		"has/slash",
		`has\backslash`,
		"alice@example.com",
		"a..b",
		"swm-123456",
		"sk-" + "proj-1234567890abcdef",
		"bad\x00byte",
		strings.Repeat("x", MaxOpaqueTokenBytes+1),
	}
	for _, bad := range badTokens {
		if err := ValidateOpaqueToken("tok", bad, true); !errors.Is(err, ErrPublicSafetyViolation) {
			t.Errorf("bad opaque token %q accepted: err=%v", bad, err)
		}
	}
	if err := ValidateOpaqueToken("tok", "swm-123456", false); err != nil {
		t.Errorf("swm- allowed when forbidSwarmID=false, got %v", err)
	}

	d1 := OpaqueDigest("scope", "/home/user/secret.txt")
	d2 := OpaqueDigest("scope", "/home/user/secret.txt")
	if len(d1) != 64 || d1 != d2 {
		t.Fatalf("OpaqueDigest non-deterministic or invalid: %q vs %q", d1, d2)
	}

	tokUnsafe := OpaqueToken("handle", "/Users/example/secret.txt", true)
	if !strings.HasPrefix(tokUnsafe, "handle_") || ContainsRawPath(tokUnsafe) {
		t.Fatalf("unsafe raw path leaked into OpaqueToken: %q", tokUnsafe)
	}
	tokClean := OpaqueToken("handle", "clean_id_01", true)
	if tokClean != "clean_id_01" {
		t.Fatalf("expected clean token preserved, got %q", tokClean)
	}

	redSafe := RedactSummary("shortened build log with handle blk_12", 128)
	if redSafe != "shortened build log with handle blk_12" {
		t.Fatalf("safe summary altered unexpectedly: %q", redSafe)
	}
	redUnsafe := RedactSummary("error reading /home/user/.ssh/id_rsa for alice@example.com "+"sk-"+"proj-1234567890abcdef", 128)
	if !strings.HasPrefix(redUnsafe, "redacted_") || ContainsRawPath(redUnsafe) || ContainsEmail(redUnsafe) || ContainsSecret(redUnsafe) {
		t.Fatalf("RedactSummary leaked unsafe material: %q", redUnsafe)
	}
	// UTF-8 multi-byte rune truncation safety.
	utf8Str := strings.Repeat("é", 10) // 20 bytes
	trunc := RedactSummary(utf8Str, 5)
	if len(trunc) != 4 || trunc != "éé" {
		t.Fatalf("expected valid UTF-8 boundary truncation to 4 bytes, got %q (len=%d)", trunc, len(trunc))
	}
}

func TestRecordValidationRejectsUnsafePrivacyPayloads(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	baseHandle := ScopeHandle{
		HandleID:      "hdl_01",
		ScopeID:       "scope_01",
		SourceKind:    "test_result",
		SourceVersion: 1,
		OriginRole:    "worker",
		Purpose:       "implementation",
		Trust:         TrustObserved,
	}

	// ScopeHandle with raw path in HandleID.
	badHandle := baseHandle
	badHandle.HandleID = "/home/user/log.txt"
	if err := badHandle.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("ScopeHandle raw path must fail with ErrPublicSafetyViolation, got %v", err)
	}

	// BlockMeta with email in PinReasons.
	badBlock := validTestBlock(now)
	badBlock.PinReasons = []string{"alice@example.com"}
	if err := badBlock.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("BlockMeta email pin reason must fail with ErrPublicSafetyViolation, got %v", err)
	}

	// Decision with >2048-byte or secret summary.
	snap := validTestSnapshot(now)
	dec := validTestDecision(now, snap)
	dec.Summary = strings.Repeat("x", MaxPublicTextBytes+1)
	if err := dec.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("Decision >2048 byte summary must fail, got %v", err)
	}
	dec.Summary = "Bearer super_secret_token_999"
	if err := dec.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("Decision secret summary must fail, got %v", err)
	}

	// EffectReceipt with control byte in Summary.
	rec := validTestReceipt(now, dec)
	rec.Summary = "projected\x00ok"
	if err := rec.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("EffectReceipt control char summary must fail, got %v", err)
	}

	// HostCapabilities with raw path in LimitationNote or Revoke reason.
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.LimitationNote = "broken at /tmp/local.sock"
	if err := caps.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("HostCapabilities raw path note must fail, got %v", err)
	}
	caps.LimitationNote = ""
	caps.ObserveTurn = true
	if err := caps.Revoke(CapObserveTurn, "failed reading /home/user/.config"); err != nil {
		t.Fatalf("Revoke should safely redact raw reason, got %v", err)
	}
	if ContainsRawPath(caps.Revoked[CapObserveTurn]) {
		t.Fatalf("Revoke persisted raw path: %q", caps.Revoked[CapObserveTurn])
	}
}
