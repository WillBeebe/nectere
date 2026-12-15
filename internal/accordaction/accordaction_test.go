package accordaction

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestExternalBinding_EmptyAndNilParametersMatch(t *testing.T) {
	bNil := ExternalBinding("swm-1", "github", "repo/item", nil)
	bEmpty := ExternalBinding("swm-1", "github", "repo/item", map[string]any{})

	if bNil.Kind != nex.BindingDisposition {
		t.Fatalf("Kind = %q, want %q", bNil.Kind, nex.BindingDisposition)
	}
	if bNil.Disposition != "continue" {
		t.Fatalf("Disposition = %q, want %q", bNil.Disposition, "continue")
	}
	if bNil.ActionHash == "" || bNil.ParametersHash == "" {
		t.Fatalf("expected non-empty hashes, got ActionHash=%q ParametersHash=%q", bNil.ActionHash, bNil.ParametersHash)
	}
	if bNil != bEmpty {
		t.Fatalf("nil and empty parameters produced different bindings: %+v vs %+v", bNil, bEmpty)
	}
}

func TestExternalBinding_DistinctInputsProduceDistinctHashes(t *testing.T) {
	base := ExternalBinding("swm-1", "github", "org/repo", map[string]any{"dry_run": true})

	cases := []struct {
		name       string
		binding    nex.OptionBinding
		diffAction bool
		diffParams bool
	}{
		{
			name:       "different swarm",
			binding:    ExternalBinding("swm-2", "github", "org/repo", map[string]any{"dry_run": true}),
			diffAction: true,
		},
		{
			name:       "different destination",
			binding:    ExternalBinding("swm-1", "slack", "org/repo", map[string]any{"dry_run": true}),
			diffAction: true,
		},
		{
			name:       "different target",
			binding:    ExternalBinding("swm-1", "github", "org/other", map[string]any{"dry_run": true}),
			diffAction: true,
		},
		{
			name:       "different parameters",
			binding:    ExternalBinding("swm-1", "github", "org/repo", map[string]any{"dry_run": false}),
			diffParams: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.diffAction && tc.binding.ActionHash == base.ActionHash {
				t.Fatalf("expected ActionHash to differ from base %q", base.ActionHash)
			}
			if !tc.diffAction && tc.binding.ActionHash != base.ActionHash {
				t.Fatalf("expected ActionHash to match base %q, got %q", base.ActionHash, tc.binding.ActionHash)
			}
			if tc.diffParams && tc.binding.ParametersHash == base.ParametersHash {
				t.Fatalf("expected ParametersHash to differ from base %q", base.ParametersHash)
			}
			if !tc.diffParams && tc.binding.ParametersHash != base.ParametersHash {
				t.Fatalf("expected ParametersHash to match base %q, got %q", base.ParametersHash, tc.binding.ParametersHash)
			}
		})
	}
}

func TestVerify_Success(t *testing.T) {
	cases := []struct {
		name    string
		swarm   string
		ns      string
		target  string
		params  map[string]any
		payload json.RawMessage
	}{
		{
			name:    "nil payload and nil params",
			swarm:   "swm-1",
			ns:      "github",
			target:  "org/repo",
			params:  nil,
			payload: nil,
		},
		{
			name:    "empty raw payload and empty params",
			swarm:   "swm-1",
			ns:      "github",
			target:  "",
			params:  map[string]any{},
			payload: json.RawMessage{},
		},
		{
			name:    "empty json object payload and nil params",
			swarm:   "swm-1",
			ns:      "github",
			target:  "org/repo",
			params:  nil,
			payload: json.RawMessage(`{}`),
		},
		{
			name:    "json null payload and nil params",
			swarm:   "swm-1",
			ns:      "github",
			target:  "org/repo",
			params:  nil,
			payload: json.RawMessage(`null`),
		},
		{
			name:    "populated parameters",
			swarm:   "swm-42",
			ns:      "linear",
			target:  "ENG-123",
			params:  map[string]any{"title": "fix", "priority": float64(2), "labels": []any{"bug", "p1"}},
			payload: json.RawMessage(`{"labels":["bug","p1"],"priority":2,"title":"fix"}`),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			binding := ExternalBinding(tc.swarm, tc.ns, tc.target, tc.params)
			if err := Verify(&binding, tc.swarm, tc.ns, tc.ns, tc.target, tc.payload); err != nil {
				t.Fatalf("Verify() unexpected error: %v", err)
			}
		})
	}
}

func TestVerify_UnsupportedBindingErrors(t *testing.T) {
	valid := ExternalBinding("swm-1", "github", "org/repo", nil)

	cases := []struct {
		name    string
		binding *nex.OptionBinding
		swarm   string
		ns      string
		action  string
		target  string
	}{
		{name: "nil binding", binding: nil, swarm: "swm-1", ns: "github", action: "github", target: "org/repo"},
		{name: "empty swarm", binding: &valid, swarm: "", ns: "github", action: "github", target: "org/repo"},
		{name: "empty namespace", binding: &valid, swarm: "swm-1", ns: "", action: "", target: "org/repo"},
		{name: "namespace mismatch action", binding: &valid, swarm: "swm-1", ns: "github", action: "slack", target: "org/repo"},
		{name: "leading space target", binding: &valid, swarm: "swm-1", ns: "github", action: "github", target: " org/repo"},
		{name: "trailing newline target", binding: &valid, swarm: "swm-1", ns: "github", action: "github", target: "org/repo\n"},
		{name: "whitespace only target", binding: &valid, swarm: "swm-1", ns: "github", action: "github", target: " \t "},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Verify(tc.binding, tc.swarm, tc.ns, tc.action, tc.target, nil)
			if err == nil {
				t.Fatal("Verify() expected error, got nil")
			}
			if !strings.Contains(err.Error(), "unsupported Accord effect binding") {
				t.Fatalf("Verify() error = %q, want substring %q", err.Error(), "unsupported Accord effect binding")
			}
		})
	}
}

func TestVerify_InvalidPayloadErrors(t *testing.T) {
	valid := ExternalBinding("swm-1", "github", "org/repo", nil)

	cases := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "malformed json", payload: json.RawMessage(`{"a":`)},
		{name: "array instead of object", payload: json.RawMessage(`[1, 2, 3]`)},
		{name: "string instead of object", payload: json.RawMessage(`"hello"`)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Verify(&valid, "swm-1", "github", "github", "org/repo", tc.payload)
			if err == nil {
				t.Fatal("Verify() expected error, got nil")
			}
			if !strings.Contains(err.Error(), "Accord parameters:") {
				t.Fatalf("Verify() error = %q, want prefix %q", err.Error(), "Accord parameters:")
			}
		})
	}
}

func TestVerify_BindingMismatchErrors(t *testing.T) {
	basePayload := json.RawMessage(`{"k":"v"}`)
	baseParams := map[string]any{"k": "v"}

	cases := []struct {
		name   string
		mutate func(b *nex.OptionBinding)
		swarm  string
		ns     string
		target string
		raw    json.RawMessage
	}{
		{
			name:   "wrong kind",
			mutate: func(b *nex.OptionBinding) { b.Kind = "other" },
			swarm:  "swm-1",
			ns:     "github",
			target: "org/repo",
			raw:    basePayload,
		},
		{
			name:   "wrong disposition",
			mutate: func(b *nex.OptionBinding) { b.Disposition = "abort" },
			swarm:  "swm-1",
			ns:     "github",
			target: "org/repo",
			raw:    basePayload,
		},
		{
			name:   "wrong action hash",
			mutate: func(b *nex.OptionBinding) { b.ActionHash = "sha256:0000" },
			swarm:  "swm-1",
			ns:     "github",
			target: "org/repo",
			raw:    basePayload,
		},
		{
			name:   "wrong parameters hash",
			mutate: func(b *nex.OptionBinding) { b.ParametersHash = "sha256:0000" },
			swarm:  "swm-1",
			ns:     "github",
			target: "org/repo",
			raw:    basePayload,
		},
		{
			name:   "different target at verify time",
			swarm:  "swm-1",
			ns:     "github",
			target: "org/other",
			raw:    basePayload,
		},
		{
			name:   "different payload at verify time",
			swarm:  "swm-1",
			ns:     "github",
			target: "org/repo",
			raw:    json.RawMessage(`{"k":"changed"}`),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := ExternalBinding("swm-1", "github", "org/repo", baseParams)
			if tc.mutate != nil {
				tc.mutate(&b)
			}
			err := Verify(&b, tc.swarm, tc.ns, tc.ns, tc.target, tc.raw)
			if err == nil {
				t.Fatal("Verify() expected error, got nil")
			}
			want := "external action or parameters differ from the signed winning binding"
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Verify() error = %q, want substring %q", err.Error(), want)
			}
		})
	}
}
