package tui

import (
	"strings"
	"testing"
)

func TestWrapTextLinksEveryPieceOfLongURL(t *testing.T) {
	u := "http://127.0.0.1:39423/?token=03cce1754cb12b1d2d8c890081b70dc7&swarm=swm-1"
	lines := strings.Split(wrapText(u, 20), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected wrapped URL, got %q", lines)
	}
	for _, l := range lines {
		if !strings.HasPrefix(l, "\x1b]8;;"+u+"\x1b\\") {
			t.Fatalf("piece %q does not link the full URL", l)
		}
	}
	if got := wrapText("plain words that are long enough", 10); strings.Contains(got, "\x1b]8;;") {
		t.Fatalf("non-URL text got a hyperlink: %q", got)
	}
}
