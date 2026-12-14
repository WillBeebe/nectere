package compute

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestCooperativeProviderDisallowsForkWithoutMarkers(t *testing.T) {
	for _, tc := range []struct {
		name, script string
		fail         bool
	}{
		{"leaf", "printf ok > leaf", false},
		{"no markers", "exec 3>&-; unset HOME TMPDIR; /bin/sh -c 'echo escaped > leaf' & wait", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := testSpec(t, []string{"/bin/sh", "-ec", tc.script})
			r, err := NewProviderRunner(spec, Cooperative, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
			_, err = r.Run(t.Context(), d)
			if (err != nil) != tc.fail {
				t.Fatalf("unexpected execution: %v", err)
			}
			if err := r.Stop(t.Context(), d.Unit); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(spec.Workspace, "leaf"))
			if tc.fail && !os.IsNotExist(err) || !tc.fail && (err != nil || string(data) != "ok") {
				t.Fatalf("unexpected child output %q: %v", data, err)
			}
		})
	}
}

func TestProviderExecIsRecordedSessionLeader(t *testing.T) {
	dir := t.TempDir()
	spec := testSpec(t, []string{"/bin/sh", "-ec", "exec 3>&- 5>&-; unset HOME TMPDIR; printf %s $$ > pid"})
	r, err := NewProviderRunner(spec, Cooperative, dir)
	if err != nil {
		t.Fatal(err)
	}
	d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
	if _, err := r.Run(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(t.Context(), d.Unit); err != nil {
		t.Fatal(err)
	}
	buf, err := os.ReadFile(filepath.Join(dir, testUnitA+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var record unitRecord
	if err := json.Unmarshal(buf, &record); err != nil {
		t.Fatal(err)
	}
	pid, err := os.ReadFile(filepath.Join(spec.Workspace, "pid"))
	if err != nil || record.PID <= 0 || record.PID != record.PGID || string(pid) != strconv.Itoa(record.PID) {
		t.Fatalf("command pid %s, stored leader pid=%d pgid=%d, err=%v", pid, record.PID, record.PGID, err)
	}
}
