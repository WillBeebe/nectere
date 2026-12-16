package leaseworker

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const systemdUnitInactiveOraclePath = "testdata/systemd_unit_inactive_oracle.json"

type systemdUnitInactiveOracleCase struct {
	Status systemdUnitStatus `json:"status"`
	Want   bool              `json:"want"`
}

func origSystemdUnitInactive(st systemdUnitStatus) bool {
	if st.MainPID != "0" {
		return false
	}
	switch st.LoadState {
	case "not-found":
		return st.ActiveState == "inactive" && st.SubState == "dead"
	case "loaded":
		switch st.ActiveState {
		case "inactive":
			return st.SubState == "dead"
		case "failed":
			return st.SubState == "failed"
		default:
			return false
		}
	default:
		return false
	}
}

func TestSystemdUnitInactiveOracleAndParity(t *testing.T) {
	pids := []string{"0", "1", "", "123", "\xff", strings.Repeat("0", 2050)}
	loads := []string{"not-found", "loaded", "masked", "", "\xff"}
	actives := []string{"inactive", "failed", "active", "", "\xff"}
	subs := []string{"dead", "failed", "running", "", "\xff"}

	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var cases []systemdUnitInactiveOracleCase
		for _, p := range pids[:3] {
			for _, l := range loads[:3] {
				for _, a := range actives[:3] {
					for _, s := range subs[:3] {
						st := systemdUnitStatus{MainPID: p, LoadState: l, ActiveState: a, SubState: s}
						cases = append(cases, systemdUnitInactiveOracleCase{Status: st, Want: origSystemdUnitInactive(st)})
					}
				}
			}
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(systemdUnitInactiveOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(systemdUnitInactiveOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(systemdUnitInactiveOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", systemdUnitInactiveOraclePath, err)
	}
	var cases []systemdUnitInactiveOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := systemdUnitInactive(tc.Status); got != tc.Want {
			t.Fatalf("oracle[%d] %+v: got %v, want %v", i, tc.Status, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0xdddd, 0xeeee))
	for i := range 2500 {
		st := systemdUnitStatus{
			MainPID:     pids[rng.IntN(len(pids))],
			LoadState:   loads[rng.IntN(len(loads))],
			ActiveState: actives[rng.IntN(len(actives))],
			SubState:    subs[rng.IntN(len(subs))],
		}
		if got, want := systemdUnitInactive(st), origSystemdUnitInactive(st); got != want {
			t.Fatalf("parity[%d] %+v: got %v, want %v", i, st, got, want)
		}
	}
}

func BenchmarkSystemdUnitInactive_Old(b *testing.B) {
	st := systemdUnitStatus{MainPID: "0", LoadState: "loaded", ActiveState: "inactive", SubState: "dead"}
	for i := 0; i < b.N; i++ {
		_ = origSystemdUnitInactive(st)
	}
}

func BenchmarkSystemdUnitInactive_New(b *testing.B) {
	st := systemdUnitStatus{MainPID: "0", LoadState: "loaded", ActiveState: "inactive", SubState: "dead"}
	for i := 0; i < b.N; i++ {
		_ = systemdUnitInactive(st)
	}
}
