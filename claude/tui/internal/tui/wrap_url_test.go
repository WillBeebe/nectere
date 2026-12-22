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
		if !strings.HasPrefix(l, "\x1b]8;;"+u+"\x1b\\") || !strings.HasSuffix(l, "\x1b]8;;\x1b\\") {
			t.Fatalf("piece %q does not link the full URL", l)
		}
	}
	if got := wrapText("plain words that are long enough", 10); strings.Contains(got, "\x1b]8;;") {
		t.Fatalf("non-URL text got a hyperlink: %q", got)
	}
}

func TestWrapTextRejectsUnsafeOSC8URLs(t *testing.T) {
	badURLs := []struct {
		name string
		raw  string
	}{
		{"bel_terminator", "https://example.com/path\x07injected-text-that-wraps"},
		{"esc_sequence", "https://example.com/path\x1b]52;c;;Zm9v\x1b\\extra"},
		{"carriage_return", "https://example.com/path\roverwrite-line-content"},
		{"del_char", "https://example.com/path\x7fwith-delete-character"},
		{"c1_st_utf8", "https://example.com/path\u009cinjected-via-c1-st"},
		{"c1_osc_utf8", "https://example.com/path\u009d52;c;;payload-padding"},
		{"non_ascii", "https://example.com/caf\u00e9/long-path-to-wrap-here"},
		{"space", "https://example.com/a b/long-path-to-wrap-here"},
		{"tab", "https://example.com/a\tb/long-path-to-wrap-here"},
		{"empty_host", "http://????????????????????????????????????????"},
		{"scheme_only", "https:///no-host-long-enough-to-trigger-wrapping"},
	}
	for _, tc := range badURLs {
		t.Run(tc.name, func(t *testing.T) {
			if got := urlToken(tc.raw); got != "" {
				t.Fatalf("urlToken(%q) = %q, want empty", tc.raw, got)
			}
			if got := wrapText(tc.raw, 16); strings.Contains(got, "\x1b]8;;") {
				t.Fatalf("unsafe URL %q was wrapped in OSC 8: %q", tc.raw, got)
			}
			if got := hyperlink(tc.raw, "label"); got != "label" {
				t.Fatalf("hyperlink(%q) = %q, want plain text", tc.raw, got)
			}
		})
	}
}

func TestSystemNoticePreservesWrappedURLHyperlinks(t *testing.T) {
	u := "http://127.0.0.1:39423/?token=03cce1754cb12b1d2d8c890081b70dc7&swarm=swm-1"
	rendered := defaultStyles().SystemNotice.Render("• " + wrapText("Dashboard URL:\n"+u, 24))
	lines := strings.Split(rendered, "\n")
	if len(lines) < 3 {
		t.Fatalf("expected header + wrapped URL lines, got %q", lines)
	}
	for _, l := range lines[1:] {
		if !strings.Contains(l, "\x1b]8;;"+u+"\x1b\\") {
			t.Fatalf("styled line %q lost OSC 8 hyperlink", l)
		}
	}
}
