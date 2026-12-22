package rework

import (
	"crypto/sha256"
	"fmt"
	"os"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/pace"
)

func TestPacing(t *testing.T) {
	b, err := os.ReadFile("pace.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != pace.SourceSHA256 {
		t.Fatal("regenerate pace")
	}
	for _, tc := range []struct {
		n, risk     int
		flag, short bool
		mode        string
	}{
		{3, 100000, false, true, "steady"}, {4, 150000, false, true, "economize"},
		{4, 150000, false, false, "steady"}, {4, 150001, false, true, "review"},
		{16, 500000, false, true, "review"}, {16, 500001, false, true, "guard"},
		{16, 80000, true, true, "guard"},
	} {
		g := forgetting.Forecast{Checks: tc.n, RiskPPM: tc.risk, Check: tc.risk > 500000}
		if got := Pace(tc.flag, g, tc.short); got != tc.mode {
			t.Fatal(tc, got)
		}
	}
}
