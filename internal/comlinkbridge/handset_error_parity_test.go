package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const handsetErrorOraclePath = "testdata/handset_error_oracle.json"

type handsetErrorOracleFixture struct {
	Version int                    `json:"version"`
	Cases   []handsetErrorOracleTC `json:"cases"`
}

type handsetErrorOracleTC struct {
	NilErr       bool   `json:"nil_err,omitempty"`
	Bytes        []byte `json:"bytes,omitempty"`
	WantConflict bool   `json:"want_conflict"`
	WantPerm     bool   `json:"want_perm"`
	WantTrans    bool   `json:"want_trans"`
}

// origHandsetIsLiveHandsetConflict retains handset_error.go:70-75 verbatim.
func origHandsetIsLiveHandsetConflict(e *HandsetError) bool {
	if e == nil {
		return false
	}
	return strings.ToLower(strings.TrimSpace(e.Code)) == HandsetErrLiveHandsetConflict
}

// origHandsetIsPermanent retains handset_error.go:79-93 verbatim.
func origHandsetIsPermanent(e *HandsetError) bool {
	if e == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(e.Code)) {
	case HandsetErrUnauthorized,
		HandsetErrForbidden,
		HandsetErrRevoked,
		HandsetErrInvalidConfig,
		HandsetErrInvalidRequest:
		return true
	default:
		return false
	}
}

// origHandsetIsTransient retains handset_error.go:97-110 verbatim.
func origHandsetIsTransient(e *HandsetError) bool {
	if e == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(e.Code)) {
	case HandsetErrUnreachable,
		HandsetErrTimeout,
		HandsetErrRateLimited,
		HandsetErrUnavailable:
		return true
	default:
		return false
	}
}

func handsetErrorBoundaryInputs() []handsetErrorOracleTC {
	codes := []string{
		"",
		"   \t\n ",
		HandsetErrLiveHandsetConflict,
		"  LIVE_HANDSET_CONFLICT\n",
		HandsetErrUnauthorized,
		"  UNAUTHORIZED ",
		HandsetErrForbidden,
		HandsetErrRevoked,
		HandsetErrInvalidConfig,
		HandsetErrInvalidRequest,
		HandsetErrUnreachable,
		HandsetErrTimeout,
		"  TimeOut\t",
		HandsetErrRateLimited,
		HandsetErrUnavailable,
		"unknown",
		"timeout_extra",
		"timeout\x00",
		"timeout\xff",
		strings.Repeat("a", 3000),
		strings.Repeat(" ", 2500) + HandsetErrTimeout + strings.Repeat(" ", 100),
	}
	out := make([]handsetErrorOracleTC, 0, len(codes)+1)
	out = append(out, handsetErrorOracleTC{NilErr: true})
	for _, c := range codes {
		out = append(out, handsetErrorOracleTC{Bytes: []byte(c)})
	}
	return out
}

func TestHandsetErrorOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := handsetErrorBoundaryInputs()
		for i := range cases {
			var he *HandsetError
			if !cases[i].NilErr {
				he = &HandsetError{Code: string(cases[i].Bytes)}
			}
			cases[i].WantConflict = he.IsLiveHandsetConflict()
			cases[i].WantPerm = he.IsPermanent()
			cases[i].WantTrans = he.IsTransient()
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(handsetErrorOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(handsetErrorOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(handsetErrorOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", handsetErrorOraclePath, len(cases))
	}

	raw, err := os.ReadFile(handsetErrorOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", handsetErrorOraclePath, err)
	}
	var fix handsetErrorOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", handsetErrorOraclePath, err)
	}
	wantLen := len(handsetErrorBoundaryInputs())
	if len(fix.Cases) != wantLen {
		t.Fatalf("expected %d oracle cases, got %d", wantLen, len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		var he *HandsetError
		if !tc.NilErr {
			he = &HandsetError{Code: string(tc.Bytes)}
		}
		if he.IsLiveHandsetConflict() != tc.WantConflict || origHandsetIsLiveHandsetConflict(he) != tc.WantConflict {
			t.Fatalf("case %d conflict mismatch for %q", i, string(tc.Bytes))
		}
		if he.IsPermanent() != tc.WantPerm || origHandsetIsPermanent(he) != tc.WantPerm {
			t.Fatalf("case %d permanent mismatch for %q", i, string(tc.Bytes))
		}
		if he.IsTransient() != tc.WantTrans || origHandsetIsTransient(he) != tc.WantTrans {
			t.Fatalf("case %d transient mismatch for %q", i, string(tc.Bytes))
		}
	}
}

func TestHandsetErrorParity(t *testing.T) {
	known := []string{
		HandsetErrLiveHandsetConflict,
		HandsetErrUnauthorized,
		HandsetErrForbidden,
		HandsetErrRevoked,
		HandsetErrInvalidConfig,
		HandsetErrInvalidRequest,
		HandsetErrUnreachable,
		HandsetErrTimeout,
		HandsetErrRateLimited,
		HandsetErrUnavailable,
	}
	assertEq := func(label string, he *HandsetError) {
		if he.IsLiveHandsetConflict() != origHandsetIsLiveHandsetConflict(he) {
			t.Fatalf("%s conflict mismatch", label)
		}
		if he.IsPermanent() != origHandsetIsPermanent(he) {
			t.Fatalf("%s permanent mismatch", label)
		}
		if he.IsTransient() != origHandsetIsTransient(he) {
			t.Fatalf("%s transient mismatch", label)
		}
	}
	assertEq("nil", nil)
	assertEq("unicode:long-s", &HandsetError{Code: "\u017ftimeout"})
	assertEq("unicode:kelvin", &HandsetError{Code: "unrea\u212achable"})
	assertEq("unicode:kelvin-match", &HandsetError{Code: "rev\u212aoked"})
	for _, code := range known {
		assertEq("const:"+code, &HandsetError{Code: code})
	}
	for _, tc := range handsetErrorBoundaryInputs() {
		var he *HandsetError
		if !tc.NilErr {
			he = &HandsetError{Code: string(tc.Bytes)}
		}
		assertEq("boundary:"+string(tc.Bytes), he)
	}
	rng := newParityPCG(0x202)
	for i := range 2500 {
		code := string(rng.genBytes(64, known))
		assertEq("gen", &HandsetError{Code: code})
		_ = i
	}
}

func BenchmarkHandsetErrorIsLiveHandsetConflictOld(b *testing.B) {
	inputs := []*HandsetError{nil, {Code: HandsetErrLiveHandsetConflict}, {Code: "timeout"}}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origHandsetIsLiveHandsetConflict(inputs[i%len(inputs)])
	}
}

func BenchmarkHandsetErrorIsLiveHandsetConflictNew(b *testing.B) {
	inputs := []*HandsetError{nil, {Code: HandsetErrLiveHandsetConflict}, {Code: "timeout"}}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = inputs[i%len(inputs)].IsLiveHandsetConflict()
	}
}

func BenchmarkHandsetErrorIsPermanentOld(b *testing.B) {
	inputs := []*HandsetError{nil, {Code: HandsetErrForbidden}, {Code: HandsetErrTimeout}, {Code: "unknown"}}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origHandsetIsPermanent(inputs[i%len(inputs)])
	}
}

func BenchmarkHandsetErrorIsPermanentNew(b *testing.B) {
	inputs := []*HandsetError{nil, {Code: HandsetErrForbidden}, {Code: HandsetErrTimeout}, {Code: "unknown"}}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = inputs[i%len(inputs)].IsPermanent()
	}
}

func BenchmarkHandsetErrorIsTransientOld(b *testing.B) {
	inputs := []*HandsetError{nil, {Code: HandsetErrTimeout}, {Code: HandsetErrForbidden}, {Code: "unknown"}}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origHandsetIsTransient(inputs[i%len(inputs)])
	}
}

func BenchmarkHandsetErrorIsTransientNew(b *testing.B) {
	inputs := []*HandsetError{nil, {Code: HandsetErrTimeout}, {Code: HandsetErrForbidden}, {Code: "unknown"}}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = inputs[i%len(inputs)].IsTransient()
	}
}
