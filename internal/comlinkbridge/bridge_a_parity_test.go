package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type bridgeAStringBoolCase struct {
	Input string `json:"input"`
	Want  bool   `json:"want"`
}

type bridgeAStringStringCase struct {
	Input string `json:"input"`
	Want  string `json:"want"`
}

type bridgeAStringBoolOracle struct {
	Version int                     `json:"version"`
	Site    string                  `json:"site"`
	Cases   []bridgeAStringBoolCase `json:"cases"`
}

type bridgeAStringStringOracle struct {
	Version int                       `json:"version"`
	Site    string                    `json:"site"`
	Cases   []bridgeAStringStringCase `json:"cases"`
}

// Test-only Go oracles retain the pre-port semantics and track registered op names.

func origIsValidChunkKind(kind string) bool {
	return kind == ChunkKindArtifact || kind == ChunkKindGitBundle || kind == ChunkKindProofArchive
}

func origNormalizeDisconnectReason(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case disconnectReasonReject:
		return disconnectReasonReject
	case disconnectReasonHangup:
		return disconnectReasonHangup
	case disconnectReasonClosed:
		return disconnectReasonClosed
	case disconnectReasonDisconnected:
		return disconnectReasonDisconnected
	case disconnectReasonEOF:
		return disconnectReasonEOF
	case disconnectReasonReadError:
		return disconnectReasonReadError
	case disconnectReasonMalformedJSON:
		return disconnectReasonMalformedJSON
	case disconnectReasonProtocolError:
		return disconnectReasonProtocolError
	case disconnectReasonAuthError:
		return disconnectReasonAuthError
	case disconnectReasonHelloTimeout:
		return disconnectReasonHelloTimeout
	default:
		return disconnectReasonOther
	}
}

func origNormalizeRedialReason(raw string) string {
	if strings.ToLower(strings.TrimSpace(raw)) == redialReasonRestored {
		return redialReasonRestored
	}
	return origNormalizeDisconnectReason(raw)
}

func origNormalizeNectereOp(raw string) string {
	switch raw {
	case OpHostHello,
		OpHostHeartbeat,
		OpHostCapacity,
		OpComputeReq,
		OpComputeResp,
		OpRepoSyncProbe,
		OpRepoSyncHeads,
		OpLaneBind,
		OpTaskDispatch,
		OpTaskDispatchBatch,
		OpReviewRequest,
		OpTaskCancel,
		OpTaskProgress,
		OpMidTaskTaper,
		OpMidTaskTaperAck,
		OpWorkReport,
		OpWitnessReview,
		OpAccordVoteRequest,
		OpAccordVoteSubmit,
		OpBoardDelta,
		OpBlackboardPromote,
		OpChildSwarmDispatch,
		OpChildSwarmPrune,
		OpChildRollupReturn,
		OpArtifactChunk,
		OpArtifactAck,
		OpArtifactRangeReq,
		OpArtifactRangeResp,
		OpBackpressure,
		OpWorkspaceAnnounce,
		OpWorkspaceLeaseDelta,
		OpWorkspaceMessage,
		OpWorkspaceBlackboard,
		OpWorkspaceDigest,
		OpWorkspaceDigestReq,
		OpHistoryPush,
		OpHistorySyncReq,
		OpHistorySyncResp,
		OpHistorySnapshotReq,
		OpHistorySnapshotResp,
		OpSwarmList,
		OpSwarmListResp,
		OpSwarmInit,
		OpSwarmInitResp,
		OpSwarmJoin,
		OpSwarmJoinResp,
		OpSwarmRPC,
		OpSwarmRPCResp,
		OpMemberWake,
		OpOperatorRead,
		OpOperatorReadResp,
		OpFariRequest, OpFariResponse, OpFariWake,
		OpDecisionEval,
		OpDecisionEvalResp,
		OpFabricaReserve,
		OpFabricaExtend,
		OpFabricaRelease,
		OpFabricaCapacity,
		OpFabricaResp:
		return raw
	default:
		return "other"
	}
}

func origIsTelemetryOp(op string) bool {
	switch op {
	case OpHostHeartbeat, OpHostCapacity, OpBoardDelta, OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceDigest:
		return true
	default:
		return false
	}
}

func origIsComputeOp(op string) bool {
	return op == OpComputeReq || op == OpComputeResp
}

func origIsComputeScopedAllowedOp(op string) bool {
	switch op {
	case OpHostHello, OpHostHeartbeat, OpHostCapacity, OpComputeReq, OpComputeResp:
		return true
	default:
		return false
	}
}

func origIsDataLaneOp(op string) bool {
	switch op {
	case OpTaskDispatch,
		OpTaskDispatchBatch,
		OpReviewRequest,
		OpWorkReport,
		OpWitnessReview,
		OpAccordVoteRequest,
		OpAccordVoteSubmit,
		OpBoardDelta,
		OpBlackboardPromote,
		OpChildSwarmDispatch,
		OpChildSwarmPrune,
		OpChildRollupReturn,
		OpPacketManifest,
		OpPacketData,
		OpPacketHave,
		OpPacketWant,
		OpPacketAck,
		OpPacketSeal,
		OpArtifactRangeReq,
		OpArtifactRangeResp:
		return true
	default:
		return false
	}
}

func origIsFabricaOp(op string) bool {
	switch op {
	case OpFabricaReserve, OpFabricaExtend, OpFabricaRelease, OpFabricaCapacity, OpFabricaResp:
		return true
	default:
		return false
	}
}

func origIsKnownFederationOp(op string) bool {
	switch op {
	case OpHostHello,
		OpHostHeartbeat,
		OpHostCapacity,
		OpRepoSyncProbe,
		OpRepoSyncHeads,
		OpTaskDispatch,
		OpTaskDispatchBatch,
		OpReviewRequest,
		OpTaskCancel,
		OpTaskProgress,
		OpMidTaskTaper,
		OpMidTaskTaperAck,
		OpWorkReport,
		OpWitnessReview,
		OpAccordVoteRequest,
		OpAccordVoteSubmit,
		OpBoardDelta,
		OpBlackboardPromote,
		OpChildSwarmDispatch,
		OpChildSwarmPrune,
		OpChildRollupReturn,
		OpArtifactChunk,
		OpArtifactAck,
		OpArtifactRangeReq,
		OpArtifactRangeResp,
		OpBackpressure,
		OpWorkspaceAnnounce,
		OpWorkspaceLeaseDelta,
		OpWorkspaceMessage,
		OpWorkspaceBlackboard,
		OpWorkspaceDigest,
		OpWorkspaceDigestReq,
		OpHistoryPush,
		OpHistorySyncReq,
		OpHistorySyncResp,
		OpHistorySnapshotReq,
		OpHistorySnapshotResp,
		OpCustodyApply,
		OpCustodyApplyReply,
		OpCustodyStatus,
		OpCustodyStatusReply,
		OpFariRequest, OpFariResponse, OpFariWake:
		return true
	default:
		return IsRemoteControlOp(op) || IsDecisionEvalOp(op) || origIsComputeOp(op) || origIsFabricaOp(op) || IsPacketOp(op)
	}
}

func origParseEnvTruthy(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func origNormalizePlacementPolicy(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case PlacementPolicyLocalOnly, "local":
		return PlacementPolicyLocalOnly
	case PlacementPolicyPreferMesh:
		return PlacementPolicyPreferMesh
	case PlacementPolicyMeshOnly, "mesh":
		return PlacementPolicyMeshOnly
	case "", PlacementPolicyAutoResource, "auto":
		return PlacementPolicyAutoResource
	default:
		return PlacementPolicyAutoResource
	}
}

func bridgeACommonBoundaryStrings(anchors []string) []string {
	var out []string
	seen := make(map[string]bool)
	add := func(s string) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, a := range anchors {
		add(a)
		add(strings.ToUpper(a))
		add("  " + a + "\t\n")
		add(" " + a)
		add(a + " ")
		if len(a) > 1 {
			add(a[:len(a)-1])
		}
		add(a + "_extra")
		add(a + "\x00")
		add(a + "\xff")
		add(strings.Repeat(" ", 2100) + a + strings.Repeat(" ", 100))
	}
	for _, edge := range []string{
		"",
		" ",
		"\t\r\n",
		"0",
		"false",
		"off",
		"unknown",
		"other",
		"none",
		"artifact git_bundle",
		"host_hello host_heartbeat",
		"loca\u212a",
		"LOCAL",
		"tru\u0065",
		"TR\u0130E",
		"\x00",
		"\xff",
		"\xfe\xff",
		"invalid\xc3\x28utf8",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2049),
		strings.Repeat("x", 4096),
	} {
		add(edge)
	}
	return out
}

func bridgeAAllOpStrings() []string {
	return []string{
		OpHostHello, OpHostHeartbeat, OpHostCapacity, OpRepoSyncProbe, OpRepoSyncHeads,
		OpLaneBind, OpTaskDispatch, OpTaskDispatchBatch, OpReviewRequest, OpTaskCancel,
		OpTaskProgress, OpMidTaskTaper, OpMidTaskTaperAck, OpWorkReport, OpWitnessReview,
		OpAccordVoteRequest, OpAccordVoteSubmit, OpBoardDelta, OpBlackboardPromote,
		OpChildSwarmDispatch, OpChildSwarmPrune, OpChildRollupReturn,
		OpArtifactChunk, OpArtifactAck, OpArtifactRangeReq, OpArtifactRangeResp,
		OpBackpressure, OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceMessage,
		OpWorkspaceBlackboard, OpWorkspaceDigest, OpWorkspaceDigestReq,
		OpHistoryPush, OpHistorySyncReq, OpHistorySyncResp, OpHistorySnapshotReq, OpHistorySnapshotResp,
		OpCustodyApply, OpCustodyApplyReply, OpCustodyStatus, OpCustodyStatusReply,
		OpSwarmList, OpSwarmListResp, OpSwarmInit, OpSwarmInitResp, OpSwarmJoin, OpSwarmJoinResp,
		OpSwarmRPC, OpSwarmRPCResp, OpMemberWake, OpOperatorRead, OpOperatorReadResp,
		OpFariRequest, OpFariResponse, OpFariWake,
		OpDecisionEval, OpDecisionEvalResp,
		OpComputeReq, OpComputeResp,
		OpFabricaReserve, OpFabricaExtend, OpFabricaRelease, OpFabricaCapacity, OpFabricaResp,
		OpPacketManifest, OpPacketData, OpPacketHave, OpPacketWant, OpPacketAck, OpPacketSeal,
	}
}

type bridgeABoolSite struct {
	name    string
	oracle  string
	anchors []string
	live    func(string) bool
	orig    func(string) bool
}

type bridgeAStringSite struct {
	name    string
	oracle  string
	anchors []string
	live    func(string) string
	orig    func(string) string
}

func bridgeABoolSites() []bridgeABoolSite {
	allOps := bridgeAAllOpStrings()
	return []bridgeABoolSite{
		{
			name:    "isValidChunkKind",
			oracle:  "testdata/bridge_a_is_valid_chunk_kind_oracle.json",
			anchors: []string{ChunkKindArtifact, ChunkKindGitBundle, ChunkKindProofArchive},
			live:    isValidChunkKind,
			orig:    origIsValidChunkKind,
		},
		{
			name:    "isTelemetryOp",
			oracle:  "testdata/bridge_a_is_telemetry_op_oracle.json",
			anchors: allOps,
			live:    isTelemetryOp,
			orig:    origIsTelemetryOp,
		},
		{
			name:    "IsComputeOp",
			oracle:  "testdata/bridge_a_is_compute_op_oracle.json",
			anchors: allOps,
			live:    IsComputeOp,
			orig:    origIsComputeOp,
		},
		{
			name:    "isComputeScopedAllowedOp",
			oracle:  "testdata/bridge_a_is_compute_scoped_allowed_op_oracle.json",
			anchors: allOps,
			live:    isComputeScopedAllowedOp,
			orig:    origIsComputeScopedAllowedOp,
		},
		{
			name:    "isDataLaneOp",
			oracle:  "testdata/bridge_a_is_data_lane_op_oracle.json",
			anchors: allOps,
			live:    isDataLaneOp,
			orig:    origIsDataLaneOp,
		},
		{
			name:    "IsFabricaOp",
			oracle:  "testdata/bridge_a_is_fabrica_op_oracle.json",
			anchors: allOps,
			live:    IsFabricaOp,
			orig:    origIsFabricaOp,
		},
		{
			name:    "IsKnownFederationOp",
			oracle:  "testdata/bridge_a_is_known_federation_op_oracle.json",
			anchors: allOps,
			live:    IsKnownFederationOp,
			orig:    origIsKnownFederationOp,
		},
		{
			name:    "parseEnvTruthy",
			oracle:  "testdata/bridge_a_parse_env_truthy_oracle.json",
			anchors: []string{"1", "true", "yes", "on", "0", "false", "no", "off", "t", "y"},
			live:    parseEnvTruthy,
			orig:    origParseEnvTruthy,
		},
	}
}

func bridgeAStringSites() []bridgeAStringSite {
	allOps := bridgeAAllOpStrings()
	disconnects := []string{
		disconnectReasonReject, disconnectReasonHangup, disconnectReasonClosed,
		disconnectReasonDisconnected, disconnectReasonEOF, disconnectReasonReadError,
		disconnectReasonMalformedJSON, disconnectReasonProtocolError, disconnectReasonAuthError,
		disconnectReasonHelloTimeout, disconnectReasonOther,
	}
	return []bridgeAStringSite{
		{
			name:    "normalizeDisconnectReason",
			oracle:  "testdata/bridge_a_normalize_disconnect_reason_oracle.json",
			anchors: disconnects,
			live:    normalizeDisconnectReason,
			orig:    origNormalizeDisconnectReason,
		},
		{
			name:    "normalizeRedialReason",
			oracle:  "testdata/bridge_a_normalize_redial_reason_oracle.json",
			anchors: append(append([]string(nil), disconnects...), redialReasonRestored),
			live:    normalizeRedialReason,
			orig:    origNormalizeRedialReason,
		},
		{
			name:    "normalizeNectereOp",
			oracle:  "testdata/bridge_a_normalize_nectere_op_oracle.json",
			anchors: allOps,
			live:    normalizeNectereOp,
			orig:    origNormalizeNectereOp,
		},
		{
			name:    "NormalizePlacementPolicy",
			oracle:  "testdata/bridge_a_normalize_placement_policy_oracle.json",
			anchors: []string{PlacementPolicyLocalOnly, "local", PlacementPolicyPreferMesh, PlacementPolicyMeshOnly, "mesh", "", PlacementPolicyAutoResource, "auto"},
			live:    NormalizePlacementPolicy,
			orig:    origNormalizePlacementPolicy,
		},
	}
}

func writeJSONPretty(path string, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

func TestBridgeAOracle(t *testing.T) {
	update := os.Getenv("NECTERE_UPDATE_ORACLE") == "1"

	for _, site := range bridgeABoolSites() {
		t.Run(site.name, func(t *testing.T) {
			if update {
				inputs := bridgeACommonBoundaryStrings(site.anchors)
				cases := make([]bridgeAStringBoolCase, 0, len(inputs))
				for _, in := range inputs {
					cases = append(cases, bridgeAStringBoolCase{Input: in, Want: site.live(in)})
				}
				if err := writeJSONPretty(site.oracle, bridgeAStringBoolOracle{Version: 1, Site: site.name, Cases: cases}); err != nil {
					t.Fatalf("write %s: %v", site.oracle, err)
				}
			}
			raw, err := os.ReadFile(site.oracle)
			if err != nil {
				t.Fatalf("read oracle %s: %v", site.oracle, err)
			}
			var fix bridgeAStringBoolOracle
			if err := json.Unmarshal(raw, &fix); err != nil {
				t.Fatalf("unmarshal %s: %v", site.oracle, err)
			}
			if len(fix.Cases) == 0 {
				t.Fatalf("%s: empty oracle cases", site.oracle)
			}
			var trues, falses int
			for i, tc := range fix.Cases {
				if tc.Want {
					trues++
				} else {
					falses++
				}
				if got := site.live(tc.Input); got != tc.Want {
					t.Fatalf("%s case %d (%q): live got %v, want %v", site.name, i, tc.Input, got, tc.Want)
				}
				if got := site.orig(tc.Input); got != tc.Want {
					t.Fatalf("%s case %d (%q): orig got %v, want %v", site.name, i, tc.Input, got, tc.Want)
				}
			}
			if trues == 0 || falses == 0 {
				t.Fatalf("%s: expected both true and false oracle cases (true=%d false=%d)", site.name, trues, falses)
			}
		})
	}

	for _, site := range bridgeAStringSites() {
		t.Run(site.name, func(t *testing.T) {
			if update {
				inputs := bridgeACommonBoundaryStrings(site.anchors)
				cases := make([]bridgeAStringStringCase, 0, len(inputs))
				for _, in := range inputs {
					cases = append(cases, bridgeAStringStringCase{Input: in, Want: site.live(in)})
				}
				if err := writeJSONPretty(site.oracle, bridgeAStringStringOracle{Version: 1, Site: site.name, Cases: cases}); err != nil {
					t.Fatalf("write %s: %v", site.oracle, err)
				}
			}
			raw, err := os.ReadFile(site.oracle)
			if err != nil {
				t.Fatalf("read oracle %s: %v", site.oracle, err)
			}
			var fix bridgeAStringStringOracle
			if err := json.Unmarshal(raw, &fix); err != nil {
				t.Fatalf("unmarshal %s: %v", site.oracle, err)
			}
			if len(fix.Cases) == 0 {
				t.Fatalf("%s: empty oracle cases", site.oracle)
			}
			distinct := make(map[string]bool)
			for i, tc := range fix.Cases {
				distinct[tc.Want] = true
				if got := site.live(tc.Input); got != tc.Want {
					t.Fatalf("%s case %d (%q): live got %q, want %q", site.name, i, tc.Input, got, tc.Want)
				}
				if got := site.orig(tc.Input); got != tc.Want {
					t.Fatalf("%s case %d (%q): orig got %q, want %q", site.name, i, tc.Input, got, tc.Want)
				}
			}
			if len(distinct) < 2 {
				t.Fatalf("%s: expected >= 2 distinct oracle outputs, got %v", site.name, distinct)
			}
		})
	}
}

func generateBridgeAFuzzInputs(rng *rand.Rand, anchors []string, count int) []string {
	out := make([]string, 0, count)
	ws := []string{"", " ", "  ", "\t", "\n", "\r\n"}
	badBytes := []byte{0x00, 0x01, 0x07, 0x1f, 0x7f, 0x80, 0xc3, 0xfe, 0xff}
	noiseWords := []string{"", "other", "none", "unknown", "extra", "host", "swarm", "auto", "local", "true", "artifact"}
	for range count {
		pick := anchors[rng.IntN(len(anchors))]
		var s string
		switch rng.IntN(10) {
		case 0, 1:
			// Exact anchor or uppercase/mixed-case variant.
			if rng.IntN(2) == 0 {
				s = pick
			} else {
				s = strings.ToUpper(pick)
			}
		case 2:
			// Wrapped with ASCII whitespace.
			s = ws[rng.IntN(len(ws))] + pick + ws[rng.IntN(len(ws))]
		case 3:
			// Truncated or extended mutation.
			if len(pick) > 1 && rng.IntN(2) == 0 {
				s = pick[:1+rng.IntN(len(pick)-1)]
			} else {
				s = pick + "_" + noiseWords[rng.IntN(len(noiseWords))]
			}
		case 4:
			// Two tokens joined by whitespace (tests single-word vs space splitting).
			s = pick + " " + anchors[rng.IntN(len(anchors))]
		case 5:
			// Non-printable ASCII or invalid UTF-8 injection.
			b := []byte(pick)
			b = append(b, badBytes[rng.IntN(len(badBytes))])
			if rng.IntN(2) == 0 {
				b = append([]byte{badBytes[rng.IntN(len(badBytes))]}, b...)
			}
			s = string(b)
		case 6:
			// Over-long strings (>2048 bytes), padded with spaces or repeated bytes.
			n := 2048 + rng.IntN(512)
			if rng.IntN(2) == 0 {
				s = strings.Repeat(" ", n) + pick
			} else {
				s = pick + strings.Repeat("x", n)
			}
		case 7:
			// Random printable ASCII string.
			n := rng.IntN(32)
			buf := make([]byte, n)
			for j := range buf {
				buf[j] = byte(0x20 + rng.IntN(0x7f-0x20))
			}
			s = string(buf)
		case 8:
			// Unicode case-folding edge cases (Kelvin K, dotted I, long s, accents).
			mods := []string{"\u212a", "\u0130", "\u017f", "é", "\xc3\x28"}
			s = pick + mods[rng.IntN(len(mods))]
		default:
			s = noiseWords[rng.IntN(len(noiseWords))]
		}
		out = append(out, s)
	}
	return out
}

func TestBridgeAParityGenerated(t *testing.T) {
	const genCount = 2500
	rng := rand.New(rand.NewPCG(0xb21d_9ea0, 0x2026_1216))

	for _, site := range bridgeABoolSites() {
		t.Run(site.name, func(t *testing.T) {
			inputs := append(bridgeACommonBoundaryStrings(site.anchors), generateBridgeAFuzzInputs(rng, site.anchors, genCount)...)
			var trueSeen, falseSeen int
			for i, in := range inputs {
				got := site.live(in)
				want := site.orig(in)
				if got != want {
					t.Fatalf("%s generated case %d (%q): got %v, want %v", site.name, i, in, got, want)
				}
				if got {
					trueSeen++
				} else {
					falseSeen++
				}
			}
			if trueSeen == 0 || falseSeen == 0 {
				t.Fatalf("%s: degenerate corpus true=%d false=%d", site.name, trueSeen, falseSeen)
			}
			t.Logf("%s: verified %d cases (true=%d false=%d, 0 mismatches)", site.name, len(inputs), trueSeen, falseSeen)
		})
	}

	for _, site := range bridgeAStringSites() {
		t.Run(site.name, func(t *testing.T) {
			inputs := append(bridgeACommonBoundaryStrings(site.anchors), generateBridgeAFuzzInputs(rng, site.anchors, genCount)...)
			outputs := make(map[string]int)
			for i, in := range inputs {
				got := site.live(in)
				want := site.orig(in)
				if got != want {
					t.Fatalf("%s generated case %d (%q): got %q, want %q", site.name, i, in, got, want)
				}
				outputs[got]++
			}
			if len(outputs) < 2 {
				t.Fatalf("%s: degenerate corpus outputs=%v", site.name, outputs)
			}
			t.Logf("%s: verified %d cases (%d distinct outputs, 0 mismatches)", site.name, len(inputs), len(outputs))
		})
	}
}

func TestBridgeAFariCoordinationPolicy(t *testing.T) {
	for _, op := range []string{OpFariRequest, OpFariResponse, OpFariWake} {
		if !IsKnownFederationOp(op) || normalizeNectereOp(op) != op {
			t.Errorf("%s missing federation registration or telemetry label", op)
		}
		if isTelemetryOp(op) || isDataLaneOp(op) || isComputeScopedAllowedOp(op) {
			t.Errorf("%s must stay on the non-droppable control path", op)
		}
		for _, invalid := range []string{strings.ToUpper(op), " " + op, op + " ", op + "\x00"} {
			if IsKnownFederationOp(invalid) || normalizeNectereOp(invalid) != "other" {
				t.Errorf("unexpected registration for %q", invalid)
			}
		}
	}
	// A fragment is reassembled before dispatch and has no independent handler.
	if IsKnownFederationOp("fari_segment") || normalizeNectereOp("fari_segment") != "other" {
		t.Fatal("internal segment exposed as a standalone operation")
	}
}

func TestBridgeAConstantsAndDelegation(t *testing.T) {
	// Verify IsKnownFederationOp agrees with sub-classifiers and core ops across all constants + fuzz.
	for _, op := range bridgeAAllOpStrings() {
		sub := IsRemoteControlOp(op) || IsDecisionEvalOp(op) || IsComputeOp(op) || IsFabricaOp(op) || IsPacketOp(op)
		if sub && !IsKnownFederationOp(op) {
			t.Fatalf("IsKnownFederationOp(%q) = false, but sub-classifier is true", op)
		}
		if IsKnownFederationOp(op) != origIsKnownFederationOp(op) {
			t.Fatalf("IsKnownFederationOp(%q) disagrees with origIsKnownFederationOp", op)
		}
	}

	// Verify generated Fari entrypoints themselves fail closed on >65536-byte or non-printable-ASCII inputs.
	tooLong := strings.Repeat("a", 65537)
	badASCII := "ok\x00"
	if _, err := DecideBridgeAChunkKind(DecideBridgeAChunkKindInput{Kind: tooLong}); err == nil {
		t.Fatal("DecideBridgeAChunkKind accepted >65536 bytes")
	}
	if _, err := DecideBridgeAChunkKind(DecideBridgeAChunkKindInput{Kind: badASCII}); err == nil {
		t.Fatal("DecideBridgeAChunkKind accepted NUL byte")
	}
	if _, err := DecideBridgeAClientDisconnect(DecideBridgeAClientDisconnectInput{Raw: tooLong}); err == nil {
		t.Fatal("disconnect accepted oversized input")
	}
	if got, err := DecideBridgeAClientRedial(DecideBridgeAClientRedialInput{Raw: "unknown"}); err != nil || got.Result != "other" {
		t.Fatalf("unexpected redial result %+v, %v", got, err)
	}
	if _, err := DecideBridgeAComputeOpsScoped(DecideBridgeAComputeOpsScopedInput{Op: badASCII}); err == nil {
		t.Fatal("scoped accepted NUL byte")
	}
	if _, err := DecideBridgeAFederationKnownOp(DecideBridgeAFederationKnownOpInput{Raw: tooLong}); err == nil {
		t.Fatal("known_op accepted oversized input")
	}
	if _, err := DecideBridgeATelemetryOp(DecideBridgeATelemetryOpInput{Op: badASCII}); err == nil {
		t.Fatal("DecideBridgeATelemetryOp accepted NUL byte")
	}
	if _, err := DecideBridgeADataLaneOp(DecideBridgeADataLaneOpInput{Op: tooLong}); err == nil {
		t.Fatal("DecideBridgeADataLaneOp accepted >65536 bytes")
	}
	if _, err := DecideBridgeAFabricaOp(DecideBridgeAFabricaOpInput{Op: badASCII}); err == nil {
		t.Fatal("DecideBridgeAFabricaOp accepted NUL byte")
	}
	if _, err := DecideBridgeAPlacementPolicy(DecideBridgeAPlacementPolicyInput{Raw: tooLong}); err == nil {
		t.Fatal("DecideBridgeAPlacementPolicy accepted >65536 bytes")
	}
}

func runBoolBench(b *testing.B, inputs []string, orig, live func(string) bool) {
	b.Run("old", func(b *testing.B) {
		var sink bool
		for i := 0; i < b.N; i++ {
			sink = orig(inputs[i%len(inputs)])
		}
		_ = sink
	})
	b.Run("new", func(b *testing.B) {
		var sink bool
		for i := 0; i < b.N; i++ {
			sink = live(inputs[i%len(inputs)])
		}
		_ = sink
	})
}

func runStringBench(b *testing.B, inputs []string, orig, live func(string) string) {
	b.Run("old", func(b *testing.B) {
		var sink string
		for i := 0; i < b.N; i++ {
			sink = orig(inputs[i%len(inputs)])
		}
		_ = sink
	})
	b.Run("new", func(b *testing.B) {
		var sink string
		for i := 0; i < b.N; i++ {
			sink = live(inputs[i%len(inputs)])
		}
		_ = sink
	})
}

func BenchmarkIsValidChunkKind(b *testing.B) {
	runBoolBench(b, []string{ChunkKindArtifact, ChunkKindGitBundle, ChunkKindProofArchive, "other"}, origIsValidChunkKind, isValidChunkKind)
}

func BenchmarkNormalizeDisconnectReason(b *testing.B) {
	runStringBench(b, []string{disconnectReasonReject, "  EOF ", disconnectReasonHelloTimeout, "unknown"}, origNormalizeDisconnectReason, normalizeDisconnectReason)
}

func BenchmarkNormalizeRedialReason(b *testing.B) {
	runStringBench(b, []string{redialReasonRestored, "  Hangup ", disconnectReasonAuthError, "unknown"}, origNormalizeRedialReason, normalizeRedialReason)
}

func BenchmarkNormalizeNectereOp(b *testing.B) {
	runStringBench(b, []string{OpHostHello, OpTaskDispatch, OpArtifactChunk, OpWorkspaceMessage, "unknown_op"}, origNormalizeNectereOp, normalizeNectereOp)
}

func BenchmarkIsTelemetryOp(b *testing.B) {
	runBoolBench(b, []string{OpHostHeartbeat, OpBoardDelta, OpWorkspaceDigest, OpTaskDispatch}, origIsTelemetryOp, isTelemetryOp)
}

func BenchmarkIsComputeOp(b *testing.B) {
	runBoolBench(b, []string{OpComputeReq, OpComputeResp, OpHostHello, "other"}, origIsComputeOp, IsComputeOp)
}

func BenchmarkIsComputeScopedAllowedOp(b *testing.B) {
	runBoolBench(b, []string{OpHostHello, OpComputeReq, OpTaskDispatch, "other"}, origIsComputeScopedAllowedOp, isComputeScopedAllowedOp)
}

func BenchmarkIsDataLaneOp(b *testing.B) {
	runBoolBench(b, []string{OpTaskDispatch, OpWorkReport, OpPacketData, OpHostHeartbeat}, origIsDataLaneOp, isDataLaneOp)
}

func BenchmarkIsFabricaOp(b *testing.B) {
	runBoolBench(b, []string{OpFabricaReserve, OpFabricaResp, OpTaskDispatch, "other"}, origIsFabricaOp, IsFabricaOp)
}

func BenchmarkIsKnownFederationOp(b *testing.B) {
	runBoolBench(b, []string{OpHostHello, OpSwarmInit, OpComputeReq, OpPacketSeal, "unknown_op"}, origIsKnownFederationOp, IsKnownFederationOp)
}

func BenchmarkParseEnvTruthy(b *testing.B) {
	runBoolBench(b, []string{"1", " TRUE ", "yes", "0", "false"}, origParseEnvTruthy, parseEnvTruthy)
}

func BenchmarkNormalizePlacementPolicy(b *testing.B) {
	runStringBench(b, []string{"local", "PREFER_MESH", " mesh_only ", "", "auto", "unknown"}, origNormalizePlacementPolicy, NormalizePlacementPolicy)
}
