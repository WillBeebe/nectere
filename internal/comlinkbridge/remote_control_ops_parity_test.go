package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const remoteControlOpsOraclePath = "testdata/remote_control_ops_oracle.json"

type remoteControlOpsOracleFixture struct {
	Version int                        `json:"version"`
	Cases   []remoteControlOpsOracleTC `json:"cases"`
}

type remoteControlOpsOracleTC struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

// origIsRemoteControlOp retains remote_control_ops.go:70-82 verbatim.
func origIsRemoteControlOp(op string) bool {
	switch op {
	case OpSwarmList, OpSwarmListResp,
		OpSwarmInit, OpSwarmInitResp,
		OpSwarmJoin, OpSwarmJoinResp,
		OpSwarmRPC, OpSwarmRPCResp,
		OpMemberWake,
		OpOperatorRead, OpOperatorReadResp:
		return true
	default:
		return false
	}
}

func remoteControlOpsBoundaryInputs() [][]byte {
	return [][]byte{
		[]byte(OpSwarmList),
		[]byte(OpSwarmListResp),
		[]byte(OpSwarmInit),
		[]byte(OpSwarmInitResp),
		[]byte(OpSwarmJoin),
		[]byte(OpSwarmJoinResp),
		[]byte(OpSwarmRPC),
		[]byte(OpSwarmRPCResp),
		[]byte(OpMemberWake),
		[]byte(OpOperatorRead),
		[]byte(OpOperatorReadResp),
		[]byte(""),
		[]byte(" "),
		[]byte("SWARM_LIST"),
		[]byte(" swarm_list "),
		[]byte("swarm_rpc\n"),
		[]byte("swarm_rpc\x00"),
		[]byte("member_wake\xff"),
		[]byte("unknown_op"),
		[]byte(strings.Repeat("r", 3000)),
	}
}

func TestRemoteControlOpsOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := remoteControlOpsBoundaryInputs()
		cases := make([]remoteControlOpsOracleTC, 0, len(inputs))
		for _, b := range inputs {
			cases = append(cases, remoteControlOpsOracleTC{Bytes: b, Want: IsRemoteControlOp(string(b))})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(remoteControlOpsOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(remoteControlOpsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(remoteControlOpsOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", remoteControlOpsOraclePath, len(cases))
	}

	raw, err := os.ReadFile(remoteControlOpsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", remoteControlOpsOraclePath, err)
	}
	var fix remoteControlOpsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", remoteControlOpsOraclePath, err)
	}
	if len(fix.Cases) != len(remoteControlOpsBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(remoteControlOpsBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		op := string(tc.Bytes)
		if got := IsRemoteControlOp(op); got != tc.Want {
			t.Fatalf("case %d: got %v want %v", i, got, tc.Want)
		}
		if got := origIsRemoteControlOp(op); got != tc.Want {
			t.Fatalf("orig case %d: got %v want %v", i, got, tc.Want)
		}
	}
}

func TestRemoteControlOpsParity(t *testing.T) {
	corpus := []string{
		OpSwarmList, OpSwarmListResp,
		OpSwarmInit, OpSwarmInitResp,
		OpSwarmJoin, OpSwarmJoinResp,
		OpSwarmRPC, OpSwarmRPCResp,
		OpMemberWake,
		OpOperatorRead, OpOperatorReadResp,
	}
	for _, op := range corpus {
		if !IsRemoteControlOp(op) || !origIsRemoteControlOp(op) {
			t.Fatalf("constant %q must be accepted", op)
		}
	}
	for _, b := range remoteControlOpsBoundaryInputs() {
		op := string(b)
		if got, want := IsRemoteControlOp(op), origIsRemoteControlOp(op); got != want {
			t.Fatalf("boundary mismatch %q: got %v want %v", op, got, want)
		}
	}
	rng := newParityPCG(0x103)
	for i := range 2500 {
		op := string(rng.genBytes(64, corpus))
		if got, want := IsRemoteControlOp(op), origIsRemoteControlOp(op); got != want {
			t.Fatalf("generated[%d] mismatch %q: got %v want %v", i, op, got, want)
		}
	}
}

func BenchmarkIsRemoteControlOpOld(b *testing.B) {
	inputs := []string{OpSwarmList, OpSwarmRPCResp, OpMemberWake, "unknown", ""}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsRemoteControlOp(inputs[i%len(inputs)])
	}
}

func BenchmarkIsRemoteControlOpNew(b *testing.B) {
	inputs := []string{OpSwarmList, OpSwarmRPCResp, OpMemberWake, "unknown", ""}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = IsRemoteControlOp(inputs[i%len(inputs)])
	}
}
