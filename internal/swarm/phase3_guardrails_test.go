package swarm

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestPhase3Guardrails_TruncateTextV3Purpose(t *testing.T) {
	t.Parallel()
	seeds := []struct {
		s      string
		maxLen int
	}{
		{strings.Repeat("a", 239) + " trailing words past 240", 240},
		{"  leading and trailing spaces   ", 16},
		{strings.Repeat("🚀", 80) + " tail", 240},
		{"   \t\n  ", 240},
		{"", 240},
		{strings.Repeat("word ", 60), 240},
	}
	for _, tc := range seeds {
		got := truncateText(tc.s, tc.maxLen)
		if !utf8.ValidString(got) && utf8.ValidString(tc.s) {
			t.Fatalf("truncateText produced invalid UTF-8 from %q (maxLen=%d): %q", tc.s, tc.maxLen, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("Live Bug #10 regression: truncateText(%q, %d) returned leading/trailing whitespace: %q", tc.s, tc.maxLen, got)
		}
	}
}

// FuzzTruncateTextV3Purpose permanently guards against Live Bug #10:
// truncateText must NEVER produce leading/trailing whitespace or invalid UTF-8
// at any byte boundary (including maxLen=240 where ProtocolSpecV3 rejects
// trailing whitespace in Purpose).
func FuzzTruncateTextV3Purpose(f *testing.F) {
	f.Add(strings.Repeat("a", 239)+" trailing words past 240", 240)
	f.Add("  leading and trailing spaces   ", 16)
	f.Add(strings.Repeat("🚀", 80)+" tail", 240)
	f.Add("   \t\n  ", 240)
	f.Add("", 240)
	f.Add(strings.Repeat("word ", 60), 240)

	f.Fuzz(func(t *testing.T, s string, maxLen int) {
		if maxLen <= 0 {
			maxLen = 1
		}
		if maxLen > 512 {
			maxLen = 512
		}
		got := truncateText(s, maxLen)
		if !utf8.ValidString(got) && utf8.ValidString(s) {
			t.Fatalf("truncateText produced invalid UTF-8 from valid input %q (maxLen=%d): %q", s, maxLen, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("Live Bug #10 regression: truncateText(%q, %d) returned leading/trailing whitespace: %q", s, maxLen, got)
		}
	})
}

type errTrajLS struct {
	*testFakeLS
	trajErr error
}

func (e *errTrajLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if e.trajErr != nil {
		return nil, e.trajErr
	}
	return e.testFakeLS.GetAllCascadeTrajectories(context.Background())
}
