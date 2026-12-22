package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/schema"
)

const inboundRunnerModelOraclePath = "testdata/inbound_runner_model_oracle.json"

type inboundRunnerModelOracleFixture struct {
	Version  int                            `json:"version"`
	Marker   []inboundMarkerOracleCase      `json:"marker_cases"`
	Composer []inboundComposerOracleCase    `json:"composer_cases"`
	Rank     []inboundRankOracleCase        `json:"rank_cases"`
	FromRank []inboundFromRankOracleCase    `json:"from_rank_cases"`
	Clamp    []inboundClampPolicyOracleCase `json:"clamp_cases"`
}

type inboundMarkerOracleCase struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

type inboundComposerOracleCase struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

type inboundRankOracleCase struct {
	PolicyBytes    []byte `json:"policy_bytes"`
	DefaultIfEmpty int    `json:"default_if_empty"`
	Want           int    `json:"want"`
}

type inboundFromRankOracleCase struct {
	Rank int    `json:"rank"`
	Want string `json:"want"`
}

type inboundClampPolicyOracleCase struct {
	Requested  string `json:"requested"`
	HostPolicy string `json:"host_policy"`
	ReadOnly   bool   `json:"read_only"`
	IsVerifier bool   `json:"is_verifier"`
	Want       string `json:"want"`
}

// origHasModelEnumMarker retains inbound_runner_model.go:19-21 verbatim.
func origHasModelEnumMarker(s string) bool {
	return strings.Contains(strings.ToUpper(strings.TrimSpace(s)), "MODEL_")
}

// origIsComposerHostModelID retains inbound_runner_model.go:23-26 verbatim.
func origIsComposerHostModelID(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	return low == "composer" || strings.HasPrefix(low, "composer-")
}

// origPermissionPolicyRank retains inbound_runner_model.go:369-383 verbatim.
func origPermissionPolicyRank(policy string, defaultIfEmpty int) int {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "":
		return defaultIfEmpty
	case schema.PermissionPolicyStrict:
		return 0
	case schema.PermissionPolicyBoundedResearch:
		return 1
	case schema.PermissionPolicyYOLO:
		return 2
	default:
		// Unrecognized policy string: fail closed to strict.
		return 0
	}
}

// origPermissionPolicyFromRank retains inbound_runner_model.go:385-394 verbatim.
func origPermissionPolicyFromRank(rank int) string {
	switch {
	case rank <= 0:
		return schema.PermissionPolicyStrict
	case rank == 1:
		return schema.PermissionPolicyBoundedResearch
	default:
		return schema.PermissionPolicyYOLO
	}
}

// origClampInboundPermissionPolicy retains inbound_runner_model.go:401-411 verbatim.
func origClampInboundPermissionPolicy(requested, hostPolicy string, readOnly, isVerifier bool) string {
	reqRank := origPermissionPolicyRank(requested, 1)
	hostRank := origPermissionPolicyRank(hostPolicy, 1)
	effective := min(reqRank, hostRank)
	if readOnly || isVerifier {
		if effective > 1 {
			effective = 1
		}
	}
	return origPermissionPolicyFromRank(effective)
}

func inboundModelMarkerInputs() [][]byte {
	return [][]byte{
		[]byte(""),
		[]byte("  "),
		[]byte("MODEL_"),
		[]byte("  model_synth_alpha  "),
		[]byte("prefix_MODEL_SUFFIX"),
		[]byte("MODEL\n_x"),
		[]byte("model\xff_x"),
		[]byte(strings.Repeat("x", 2046) + "MODEL_"),
		[]byte(strings.Repeat("y", 2500) + "model_abc"),
		[]byte("gemini-flash-next"),
	}
}

func inboundComposerInputs() [][]byte {
	return [][]byte{
		[]byte(""),
		[]byte("  \t "),
		[]byte("composer"),
		[]byte("  COMPOSER  "),
		[]byte("composer-"),
		[]byte("Composer-1.5"),
		[]byte("composer_extra"),
		[]byte("xcomposer-1"),
		[]byte("composer\x00"),
		[]byte("composer-\xff"),
		[]byte("\xffcomposer"),
		[]byte("composer-" + strings.Repeat("1", 3000)),
		[]byte("composer" + strings.Repeat("x", 3000)),
	}
}

func inboundPolicyRankInputs() [][]byte {
	return [][]byte{
		[]byte(""),
		[]byte("   \t\n "),
		[]byte(schema.PermissionPolicyStrict),
		[]byte("  STRICT "),
		[]byte(schema.PermissionPolicyBoundedResearch),
		[]byte("  Bounded_Research\n"),
		[]byte(schema.PermissionPolicyYOLO),
		[]byte(" YOLO "),
		[]byte("unknown"),
		[]byte("yolo\x00"),
		[]byte("strict\xff"),
		[]byte(strings.Repeat("a", 3000)),
	}
}

func inboundFromRankInputs() []int {
	return []int{math.MinInt, -10, -1, 0, 1, 2, 3, 100, math.MaxInt}
}

func TestInboundRunnerModelOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var fix inboundRunnerModelOracleFixture
		fix.Version = 1
		for _, b := range inboundModelMarkerInputs() {
			fix.Marker = append(fix.Marker, inboundMarkerOracleCase{Bytes: b, Want: hasModelEnumMarker(string(b))})
		}
		for _, b := range inboundComposerInputs() {
			fix.Composer = append(fix.Composer, inboundComposerOracleCase{Bytes: b, Want: isComposerHostModelID(string(b))})
		}
		for _, b := range inboundPolicyRankInputs() {
			for _, def := range []int{-1, 0, 1, 2, 5} {
				fix.Rank = append(fix.Rank, inboundRankOracleCase{
					PolicyBytes: b, DefaultIfEmpty: def, Want: permissionPolicyRank(string(b), def),
				})
			}
		}
		for _, r := range inboundFromRankInputs() {
			fix.FromRank = append(fix.FromRank, inboundFromRankOracleCase{Rank: r, Want: permissionPolicyFromRank(r)})
		}
		policies := []string{"", " ", "strict", "bounded_research", "YOLO", "invalid"}
		for _, req := range policies {
			for _, host := range policies {
				for _, ro := range []bool{false, true} {
					for _, ver := range []bool{false, true} {
						fix.Clamp = append(fix.Clamp, inboundClampPolicyOracleCase{
							Requested: req, HostPolicy: host, ReadOnly: ro, IsVerifier: ver,
							Want: clampInboundPermissionPolicy(req, host, ro, ver),
						})
					}
				}
			}
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(fix); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(inboundRunnerModelOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(inboundRunnerModelOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: marker=%d composer=%d rank=%d from_rank=%d clamp=%d",
			inboundRunnerModelOraclePath, len(fix.Marker), len(fix.Composer), len(fix.Rank), len(fix.FromRank), len(fix.Clamp))
	}

	raw, err := os.ReadFile(inboundRunnerModelOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", inboundRunnerModelOraclePath, err)
	}
	var fix inboundRunnerModelOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", inboundRunnerModelOraclePath, err)
	}
	if len(fix.Marker) == 0 || len(fix.Composer) == 0 || len(fix.Rank) == 0 || len(fix.FromRank) == 0 || len(fix.Clamp) == 0 {
		t.Fatalf("incomplete oracle fixture")
	}
	for i, tc := range fix.Marker {
		if hasModelEnumMarker(string(tc.Bytes)) != tc.Want || origHasModelEnumMarker(string(tc.Bytes)) != tc.Want {
			t.Fatalf("marker[%d] mismatch", i)
		}
	}
	for i, tc := range fix.Composer {
		if isComposerHostModelID(string(tc.Bytes)) != tc.Want || origIsComposerHostModelID(string(tc.Bytes)) != tc.Want {
			t.Fatalf("composer[%d] mismatch", i)
		}
	}
	for i, tc := range fix.Rank {
		if permissionPolicyRank(string(tc.PolicyBytes), tc.DefaultIfEmpty) != tc.Want || origPermissionPolicyRank(string(tc.PolicyBytes), tc.DefaultIfEmpty) != tc.Want {
			t.Fatalf("rank[%d] mismatch", i)
		}
	}
	for i, tc := range fix.FromRank {
		if permissionPolicyFromRank(tc.Rank) != tc.Want || origPermissionPolicyFromRank(tc.Rank) != tc.Want {
			t.Fatalf("from_rank[%d] mismatch", i)
		}
	}
	for i, tc := range fix.Clamp {
		if clampInboundPermissionPolicy(tc.Requested, tc.HostPolicy, tc.ReadOnly, tc.IsVerifier) != tc.Want ||
			origClampInboundPermissionPolicy(tc.Requested, tc.HostPolicy, tc.ReadOnly, tc.IsVerifier) != tc.Want {
			t.Fatalf("clamp[%d] mismatch", i)
		}
	}
}

func TestInboundRunnerModelParity(t *testing.T) {
	policies := []string{
		"", "  ", schema.PermissionPolicyStrict, schema.PermissionPolicyBoundedResearch,
		schema.PermissionPolicyYOLO, "STRICT", "YOLO", "invalid", "yolo\x00", "strict\xff",
		"\u017ftrict", "bounde\u212a", strings.Repeat("y", 3000),
	}
	for _, req := range policies {
		for _, host := range policies {
			for _, ro := range []bool{false, true} {
				for _, ver := range []bool{false, true} {
					if got, want := clampInboundPermissionPolicy(req, host, ro, ver), origClampInboundPermissionPolicy(req, host, ro, ver); got != want {
						t.Fatalf("clamp exhaustive (%q,%q,%v,%v): got %q want %q", req, host, ro, ver, got, want)
					}
				}
			}
		}
	}
	for r := -100; r <= 100; r++ {
		if got, want := permissionPolicyFromRank(r), origPermissionPolicyFromRank(r); got != want {
			t.Fatalf("from_rank dense (%d): got %q want %q", r, got, want)
		}
	}

	markerCorpus := []string{"MODEL_", "model_placeholder", "gemini-flash-next"}
	composerCorpus := []string{"composer", "composer-", "composer-1.5", "gemini-pro"}
	policyCorpus := []string{schema.PermissionPolicyStrict, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyYOLO}

	rng := newParityPCG(0x203)
	for i := range 2500 {
		mIn := string(rng.genBytes(2500, markerCorpus))
		if got, want := hasModelEnumMarker(mIn), origHasModelEnumMarker(mIn); got != want {
			t.Fatalf("marker generated[%d]: got %v want %v", i, got, want)
		}
		cIn := string(rng.genBytes(64, composerCorpus))
		if got, want := isComposerHostModelID(cIn), origIsComposerHostModelID(cIn); got != want {
			t.Fatalf("composer generated[%d] %q: got %v want %v", i, cIn, got, want)
		}
		pIn := string(rng.genBytes(64, policyCorpus))
		def := int(int32(rng.nextU32()))
		if i%2 == 0 {
			def = rng.nextIntN(5) - 1
		}
		if got, want := permissionPolicyRank(pIn, def), origPermissionPolicyRank(pIn, def); got != want {
			t.Fatalf("rank generated[%d] (%q,%d): got %d want %d", i, pIn, def, got, want)
		}
		r := int(int64(rng.nextU64()))
		if i%2 == 0 {
			r = rng.nextIntN(10) - 3
		}
		if got, want := permissionPolicyFromRank(r), origPermissionPolicyFromRank(r); got != want {
			t.Fatalf("from_rank generated[%d] (%d): got %q want %q", i, r, got, want)
		}
		req := string(rng.genBytes(64, policyCorpus))
		host := string(rng.genBytes(64, policyCorpus))
		ro := rng.nextIntN(2) == 0
		ver := rng.nextIntN(2) == 0
		if got, want := clampInboundPermissionPolicy(req, host, ro, ver), origClampInboundPermissionPolicy(req, host, ro, ver); got != want {
			t.Fatalf("clamp generated[%d] (%q,%q,%v,%v): got %q want %q", i, req, host, ro, ver, got, want)
		}
	}
}

func BenchmarkHasModelEnumMarkerOld(b *testing.B) {
	inputs := []string{"MODEL_SYNTH_ALPHA", "gemini-flash-next", "  model_test  "}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origHasModelEnumMarker(inputs[i%len(inputs)])
	}
}

func BenchmarkHasModelEnumMarkerNew(b *testing.B) {
	inputs := []string{"MODEL_SYNTH_ALPHA", "gemini-flash-next", "  model_test  "}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = hasModelEnumMarker(inputs[i%len(inputs)])
	}
}

func BenchmarkIsComposerHostModelIDOld(b *testing.B) {
	inputs := []string{"composer", "Composer-1.5", "gemini-pro-next"}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsComposerHostModelID(inputs[i%len(inputs)])
	}
}

func BenchmarkIsComposerHostModelIDNew(b *testing.B) {
	inputs := []string{"composer", "Composer-1.5", "gemini-pro-next"}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = isComposerHostModelID(inputs[i%len(inputs)])
	}
}

func BenchmarkPermissionPolicyRankOld(b *testing.B) {
	inputs := []string{"", "strict", "bounded_research", "YOLO", "bad"}
	for i := 0; b.Loop(); i++ {
		parityBenchIntSink = origPermissionPolicyRank(inputs[i%len(inputs)], 1)
	}
}

func BenchmarkPermissionPolicyRankNew(b *testing.B) {
	inputs := []string{"", "strict", "bounded_research", "YOLO", "bad"}
	for i := 0; b.Loop(); i++ {
		parityBenchIntSink = permissionPolicyRank(inputs[i%len(inputs)], 1)
	}
}

func BenchmarkPermissionPolicyFromRankOld(b *testing.B) {
	inputs := []int{0, 1, 2, -1}
	for i := 0; b.Loop(); i++ {
		parityBenchStringSink = origPermissionPolicyFromRank(inputs[i%len(inputs)])
	}
}

func BenchmarkPermissionPolicyFromRankNew(b *testing.B) {
	inputs := []int{0, 1, 2, -1}
	for i := 0; b.Loop(); i++ {
		parityBenchStringSink = permissionPolicyFromRank(inputs[i%len(inputs)])
	}
}

func BenchmarkClampInboundPermissionPolicyOld(b *testing.B) {
	type tc struct {
		r, h  string
		ro, v bool
	}
	inputs := []tc{
		{"yolo", "yolo", false, false},
		{"yolo", "bounded_research", false, false},
		{"yolo", "yolo", true, false},
		{"", "strict", false, true},
	}
	for i := 0; b.Loop(); i++ {
		c := inputs[i%len(inputs)]
		parityBenchStringSink = origClampInboundPermissionPolicy(c.r, c.h, c.ro, c.v)
	}
}

func BenchmarkClampInboundPermissionPolicyNew(b *testing.B) {
	type tc struct {
		r, h  string
		ro, v bool
	}
	inputs := []tc{
		{"yolo", "yolo", false, false},
		{"yolo", "bounded_research", false, false},
		{"yolo", "yolo", true, false},
		{"", "strict", false, true},
	}
	for i := 0; b.Loop(); i++ {
		c := inputs[i%len(inputs)]
		parityBenchStringSink = clampInboundPermissionPolicy(c.r, c.h, c.ro, c.v)
	}
}
