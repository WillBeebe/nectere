package lifecycle

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const surgeryValidationOraclePath = "testdata/surgery_validation_oracle.json"

type surgeryValidationOracleFixture struct {
	Version int                       `json:"version"`
	Status  []surgeryStatusOracleCase `json:"status"`
	Member  []surgeryMemberOracleCase `json:"member"`
}

type surgeryStatusOracleCase struct {
	Status string `json:"status"`
	Want   bool   `json:"want"`
}

type surgeryMemberOracleCase struct {
	Nil   bool   `json:"nil,omitempty"`
	State string `json:"state"`
	Role  string `json:"role"`
	Want  bool   `json:"want"`
}

func origIsSurgeryEditableStatus(status string) bool {
	switch status {
	case model.TaskStatusUnclaimed,
		model.TaskStatusWaitingDeps,
		model.TaskStatusWaitingGate,
		model.TaskStatusWaitingPaths,
		model.TaskStatusWaitingHold:
		return true
	default:
		return false
	}
}

func origCanPerformDagSurgery(mem *model.MemberRecord) bool {
	return mem != nil &&
		mem.State != model.MemberStateKilled &&
		(mem.Role == model.RoleCoordinator || mem.Role == model.RolePlanner)
}

func surgeryStatusInputs() []string {
	return []string{
		"", "unclaimed", "waiting_deps", "waiting_gate", "waiting_paths", "waiting_hold",
		"active", "reported", "reviewed", "accepted", "blocked", "skipped",
		"UNCLAIMED", " unclaimed", "\xff", strings.Repeat("x", 2049),
	}
}

func surgeryMemberInputs() []surgeryMemberOracleCase {
	return []surgeryMemberOracleCase{
		{Nil: true},
		{State: "working", Role: "coordinator"},
		{State: "waiting", Role: "planner"},
		{State: "killed", Role: "coordinator"},
		{State: "killed", Role: "planner"},
		{State: "working", Role: "worker"},
		{State: "working", Role: "verifier"},
		{State: "", Role: "coordinator"},
		{State: "\xff", Role: "planner"},
		{State: strings.Repeat("k", 2049), Role: "coordinator"},
		{State: "working", Role: strings.Repeat("c", 2049)},
	}
}

func TestSurgeryValidationOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := surgeryValidationOracleFixture{Version: 1}
		for _, s := range surgeryStatusInputs() {
			fix.Status = append(fix.Status, surgeryStatusOracleCase{Status: s, Want: IsSurgeryEditableStatus(s)})
		}
		for _, m := range surgeryMemberInputs() {
			var rec *model.MemberRecord
			if !m.Nil {
				rec = &model.MemberRecord{State: m.State, Role: m.Role}
			}
			m.Want = CanPerformDagSurgery(rec)
			fix.Member = append(fix.Member, m)
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(surgeryValidationOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(surgeryValidationOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(surgeryValidationOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", surgeryValidationOraclePath, err)
	}
	var fix surgeryValidationOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", surgeryValidationOraclePath, err)
	}
	if len(fix.Status) == 0 || len(fix.Member) == 0 {
		t.Fatalf("empty oracle fixture %s", surgeryValidationOraclePath)
	}
	for i, tc := range fix.Status {
		if got := IsSurgeryEditableStatus(tc.Status); got != tc.Want {
			t.Errorf("status[%d] %q: got %v, want %v", i, tc.Status, got, tc.Want)
		}
	}
	for i, tc := range fix.Member {
		var rec *model.MemberRecord
		if !tc.Nil {
			rec = &model.MemberRecord{State: tc.State, Role: tc.Role}
		}
		if got := CanPerformDagSurgery(rec); got != tc.Want {
			t.Errorf("member[%d] %+v: got %v, want %v", i, tc, got, tc.Want)
		}
	}
}

func TestSurgeryValidationParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x73757231, 0x73757232))
	statuses := []string{"unclaimed", "waiting_deps", "waiting_gate", "waiting_paths", "waiting_hold", "active", "accepted", ""}
	states := []string{"working", "waiting", "killed", "", "other"}
	roles := []string{"coordinator", "planner", "worker", "verifier", ""}
	for i := 0; i < 2200; i++ {
		var st string
		switch i % 4 {
		case 0:
			st = statuses[rng.IntN(len(statuses))]
		case 1:
			st = " " + statuses[rng.IntN(len(statuses))]
		case 2:
			buf := make([]byte, rng.IntN(20)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			st = string(buf)
		default:
			st = strings.Repeat("w", 2045+rng.IntN(32))
		}
		if got, want := IsSurgeryEditableStatus(st), origIsSurgeryEditableStatus(st); got != want {
			t.Fatalf("IsSurgeryEditableStatus(%q): got %v, orig %v", st, got, want)
		}

		var rec *model.MemberRecord
		if i%10 != 0 {
			rec = &model.MemberRecord{
				State: states[rng.IntN(len(states))],
				Role:  roles[rng.IntN(len(roles))],
			}
			if i%7 == 0 {
				rec.State = "\xff" + rec.State
			}
			if i%11 == 0 {
				rec.Role = strings.Repeat("r", 2050)
			}
		}
		if got, want := CanPerformDagSurgery(rec), origCanPerformDagSurgery(rec); got != want {
			t.Fatalf("CanPerformDagSurgery(%+v): got %v, orig %v", rec, got, want)
		}
	}
}

func BenchmarkIsSurgeryEditableStatus(b *testing.B) {
	inputs := []string{"unclaimed", "waiting_deps", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = IsSurgeryEditableStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsSurgeryEditableStatus(b *testing.B) {
	inputs := []string{"unclaimed", "waiting_deps", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsSurgeryEditableStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkCanPerformDagSurgery(b *testing.B) {
	recs := []*model.MemberRecord{
		{State: model.MemberStateWorking, Role: model.RoleCoordinator},
		{State: model.MemberStateKilled, Role: model.RoleCoordinator},
		{State: model.MemberStateWorking, Role: model.RoleWorker},
		nil,
	}
	for i := 0; i < b.N; i++ {
		_ = CanPerformDagSurgery(recs[i%len(recs)])
	}
}

func BenchmarkOrigCanPerformDagSurgery(b *testing.B) {
	recs := []*model.MemberRecord{
		{State: model.MemberStateWorking, Role: model.RoleCoordinator},
		{State: model.MemberStateKilled, Role: model.RoleCoordinator},
		{State: model.MemberStateWorking, Role: model.RoleWorker},
		nil,
	}
	for i := 0; i < b.N; i++ {
		_ = origCanPerformDagSurgery(recs[i%len(recs)])
	}
}
