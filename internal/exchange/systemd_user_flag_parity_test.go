package exchange

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const systemdUserFlagOraclePath = "testdata/systemd_user_flag_oracle.json"

type systemdUserFlagOracleCase struct {
	Stderr string `json:"stderr"`
	Want   bool   `json:"want"`
}

func origSystemdUserFlagUnsupported(stderr string) bool {
	return strings.Contains(stderr, "unrecognized option '--user'") || strings.Contains(stderr, "unknown option")
}

func TestSystemdUserFlagOracleAndParity(t *testing.T) {
	boundary := []string{
		"",
		"systemd-creds: unrecognized option '--user'\n",
		"unknown option '--user'",
		"permission denied",
		"unrecognized option '--other'",
		strings.Repeat("x", 2040) + "unrecognized option '--user'" + strings.Repeat("y", 20),
		"err\xff\xfe: unknown option\n",
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]systemdUserFlagOracleCase, 0, len(boundary))
		for _, s := range boundary {
			cases = append(cases, systemdUserFlagOracleCase{Stderr: s, Want: origSystemdUserFlagUnsupported(s)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(systemdUserFlagOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(systemdUserFlagOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(systemdUserFlagOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", systemdUserFlagOraclePath, err)
	}
	var cases []systemdUserFlagOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := systemdUserFlagUnsupported(tc.Stderr); got != tc.Want {
			t.Fatalf("oracle[%d]: got %v, want %v", i, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x7777, 0x8888))
	frags := []string{"unrecognized option '--user'", "unknown option", "error: ", "\n", "\xff", "foo", " "}
	for i := range 2500 {
		var s string
		if i < len(boundary) {
			s = boundary[i]
		} else {
			var b strings.Builder
			if i%30 == 0 {
				b.WriteString(strings.Repeat("z", 2040+rng.IntN(30)))
			}
			for range rng.IntN(5) + 1 {
				b.WriteString(frags[rng.IntN(len(frags))])
			}
			s = b.String()
		}
		if got, want := systemdUserFlagUnsupported(s), origSystemdUserFlagUnsupported(s); got != want {
			t.Fatalf("parity[%d] len=%d: got %v, want %v", i, len(s), got, want)
		}
	}
}

func BenchmarkSystemdUserFlagUnsupported_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origSystemdUserFlagUnsupported("systemd-creds: unrecognized option '--user'")
	}
}

func BenchmarkSystemdUserFlagUnsupported_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = systemdUserFlagUnsupported("systemd-creds: unrecognized option '--user'")
	}
}
