package modeldir

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestFailureDomainNormalizeValidateAndConflict(t *testing.T) {
	d := FailureDomain{
		Provider:        "  Provider-Alpha ",
		ServiceEndpoint: " HTTPS://API.Alpha.Example.COM/v1/ ",
		ModelFamily:     " Family-One ",
		HostCluster:     " Cluster-East-1 ",
		Region:          " US-East ",
		Wrapper:         " OpenAI-Compat ",
	}
	norm := d.Normalize()
	if norm.Provider != "provider-alpha" {
		t.Fatalf("normalized provider = %q", norm.Provider)
	}
	if norm.ServiceEndpoint != "https://api.alpha.example.com/v1" {
		t.Fatalf("normalized endpoint = %q", norm.ServiceEndpoint)
	}
	if norm.ModelFamily != "family-one" || norm.HostCluster != "cluster-east-1" || norm.Region != "us-east" || norm.Wrapper != "openai-compat" {
		t.Fatalf("unexpected normalized domain: %+v", norm)
	}
	if err := d.ValidateForDiversity(); err != nil {
		t.Fatalf("ValidateForDiversity unexpected error: %v", err)
	}

	// Missing any of the 4 core axes must fail closed.
	incomplete := []FailureDomain{
		{ServiceEndpoint: "https://e", ModelFamily: "f", HostCluster: "c"},
		{Provider: "p", ModelFamily: "f", HostCluster: "c"},
		{Provider: "p", ServiceEndpoint: "https://e", HostCluster: "c"},
		{Provider: "p", ServiceEndpoint: "https://e", ModelFamily: "f"},
		{Provider: "p\n", ServiceEndpoint: "https://e", ModelFamily: "f", HostCluster: "c"},
	}
	for i, bad := range incomplete {
		if err := bad.ValidateForDiversity(); !errors.Is(err, ErrIncompleteFailureDomain) {
			t.Fatalf("incomplete[%d] err = %v, want ErrIncompleteFailureDomain", i, err)
		}
		if !bad.ConflictsWith(d) || !d.ConflictsWith(bad) {
			t.Fatalf("incomplete[%d] must fail closed in ConflictsWith", i)
		}
	}

	// Completely independent on all 4 axes even when sharing Region and Wrapper.
	diverse := FailureDomain{
		Provider:        "provider-beta",
		ServiceEndpoint: "https://api.beta.example.com/v1",
		ModelFamily:     "family-two",
		HostCluster:     "cluster-west-2",
		Region:          "us-east",
		Wrapper:         "openai-compat",
	}
	if d.ConflictsWith(diverse) {
		t.Fatalf("unexpected conflict between diverse domains: %v", d.ConflictReasons(diverse))
	}

	// Sharing any single core axis must conflict.
	conflicts := []struct {
		name  string
		other FailureDomain
	}{
		{"shared provider", FailureDomain{Provider: "PROVIDER-ALPHA", ServiceEndpoint: "https://other", ModelFamily: "f2", HostCluster: "c2"}},
		{"shared endpoint", FailureDomain{Provider: "p2", ServiceEndpoint: "https://api.alpha.example.com/v1", ModelFamily: "f2", HostCluster: "c2"}},
		{"shared family", FailureDomain{Provider: "p2", ServiceEndpoint: "https://other", ModelFamily: "family-one", HostCluster: "c2"}},
		{"shared cluster", FailureDomain{Provider: "p2", ServiceEndpoint: "https://other", ModelFamily: "f2", HostCluster: "cluster-east-1"}},
	}
	for _, tc := range conflicts {
		if !d.ConflictsWith(tc.other) {
			t.Fatalf("%s: expected ConflictsWith=true", tc.name)
		}
	}
}

func TestDigestsDeterminismAndTamperDetection(t *testing.T) {
	tempZero := 0.0
	tempNegZero := -0.0
	seed := int64(42)

	payload := []byte("hello-media-bytes")
	sum := sha256.Sum256(payload)
	hexSum := hex.EncodeToString(sum[:])

	inv1 := Invocation{
		InvocationID:    "trace-1",
		ModelID:         "model-alpha",
		SystemPrompt:    "Be concise.",
		MaxOutputTokens: 256,
		Temperature:     &tempZero,
		Seed:            &seed,
		ResponseSchema:  json.RawMessage(`{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`),
		Messages: []Message{
			{
				Role:    "user",
				Content: "check status",
				Media: []MediaInput{
					{Kind: "bytes", MIMEType: "application/octet-stream", Data: payload, SHA256: hexSum},
				},
			},
		},
		Metadata: map[string]string{"req": "one"},
	}

	inv2 := inv1.Clone()
	inv2.InvocationID = "trace-2"
	inv2.Temperature = &tempNegZero
	inv2.Metadata = map[string]string{"req": "two"}
	// Reordered whitespace and keys in ResponseSchema should canonicalize identically.
	inv2.ResponseSchema = json.RawMessage(`{ "properties": { "ok": { "type": "boolean" } }, "required": ["ok"], "type": "object" }`)

	d1, err := InputDigest(inv1)
	if err != nil {
		t.Fatalf("InputDigest(inv1): %v", err)
	}
	d2, err := InputDigest(inv2)
	if err != nil {
		t.Fatalf("InputDigest(inv2): %v", err)
	}
	if d1 != d2 {
		t.Fatalf("InputDigest differed on canonically equivalent inputs: %s != %s", d1, d2)
	}

	// Mutating semantic content must change InputDigest.
	inv3 := inv1.Clone()
	inv3.Messages[0].Content = "check status!"
	d3, err := InputDigest(inv3)
	if err != nil {
		t.Fatalf("InputDigest(inv3): %v", err)
	}
	if d3 == d1 {
		t.Fatal("InputDigest did not change when prompt content changed")
	}

	// Mismatched media SHA256 must fail closed.
	badMedia := inv1.Clone()
	badMedia.Messages[0].Media[0].Data = []byte("corrupted")
	if _, err := InputDigest(badMedia); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("corrupted media data err = %v, want ErrDigestMismatch", err)
	}

	reply := AttestedReply{
		ModelID:        "model-alpha",
		Provider:       "provider-alpha",
		Adapter:        "deterministic",
		Text:           `{"ok":true}`,
		StructuredJSON: json.RawMessage(`{"ok":true}`),
		FinishReason:   "stop",
		Usage:          TokenUsage{InputTokens: 12, OutputTokens: 4, TotalTokens: 16, EstimatedCostUSD: 0.001},
		IssuedAt:       time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC),
	}
	if err := ComputeReplyDigests(inv1, &reply); err != nil {
		t.Fatalf("ComputeReplyDigests: %v", err)
	}
	if err := VerifyReplyDigests(inv1, reply); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}

	// Any tamper to output or usage must fail VerifyReplyDigests.
	tamperedText := reply.Clone()
	tamperedText.Text = `{"ok":false}`
	if err := VerifyReplyDigests(inv1, tamperedText); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("tampered text err = %v, want ErrDigestMismatch", err)
	}

	tamperedUsage := reply.Clone()
	tamperedUsage.Usage.OutputTokens = 999
	tamperedUsage.Usage.TotalTokens = 1011
	if err := VerifyReplyDigests(inv1, tamperedUsage); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("tampered usage err = %v, want ErrDigestMismatch", err)
	}
}
