package tui

import (
	"fmt"
	"strings"
)

// EnvNotify configures the default TUI alert mode when --notify is not passed.
const EnvNotify = "NECTERE_TUI_NOTIFY"

// NotifyMode selects how nectere-tui alerts the user when a dialog needs input.
type NotifyMode string

const (
	NotifyOff     NotifyMode = "off"
	NotifyBell    NotifyMode = "bell"
	NotifyDesktop NotifyMode = "desktop"
)

const (
	maxAlertedDialogKeys = 512
	maxNotifyTitleRunes  = 64
	maxNotifyBodyRunes   = 120
)

// ParseNotifyMode validates a --notify or NECTERE_TUI_NOTIFY value.
// Empty input defaults to NotifyBell.
func ParseNotifyMode(raw string) (NotifyMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "bell":
		return NotifyBell, nil
	case "off", "none", "false", "0":
		return NotifyOff, nil
	case "desktop", "osc", "both":
		return NotifyDesktop, nil
	default:
		return "", fmt.Errorf("invalid notify mode %q (want off, bell, or desktop)", raw)
	}
}

// ResolveNotifyMode resolves the active notify mode with CLI flag > env > default ("bell").
func ResolveNotifyMode(flagVal string, getenv func(string) string) (NotifyMode, error) {
	if strings.TrimSpace(flagVal) != "" {
		return ParseNotifyMode(flagVal)
	}
	if getenv != nil {
		if envVal := strings.TrimSpace(getenv(EnvNotify)); envVal != "" {
			return ParseNotifyMode(envVal)
		}
	}
	return NotifyBell, nil
}

// FormatTerminalAlert formats a safe terminal bell / OSC desktop notification
// escape sequence for the configured mode. Control bytes and semicolons are
// stripped from title/body so untrusted tool inputs cannot inject escapes.
func FormatTerminalAlert(mode NotifyMode, title, body string, getenv func(string) string) string {
	switch mode {
	case NotifyOff:
		return ""
	case "", NotifyBell:
		return "\a"
	case NotifyDesktop:
		safeTitle := sanitizeOSCField(title, maxNotifyTitleRunes)
		if safeTitle == "" {
			safeTitle = "Nectere"
		}
		safeBody := sanitizeOSCField(body, maxNotifyBodyRunes)
		if prefersOSC777(getenv) {
			if safeBody == "" {
				safeBody = safeTitle
				safeTitle = "Nectere"
			}
			// Ring terminal bell alongside OSC 777 so terminals that ignore OSC still alert.
			return "\a\x1b]777;notify;" + safeTitle + ";" + safeBody + "\x1b\\"
		}
		msg := safeTitle
		if safeBody != "" {
			msg += ": " + safeBody
		}
		// Ring terminal bell alongside OSC 9 (Windows Terminal, iTerm2, WezTerm, ConEmu, etc.).
		return "\a\x1b]9;" + msg + "\x1b\\"
	default:
		return "\a"
	}
}

func prefersOSC777(getenv func(string) string) bool {
	if getenv == nil {
		return false
	}
	if strings.TrimSpace(getenv("VTE_VERSION")) != "" {
		return true
	}
	term := strings.ToLower(strings.TrimSpace(getenv("TERM")))
	return strings.HasPrefix(term, "rxvt") || strings.HasPrefix(term, "foot")
}

// sanitizeOSCField strips C0/C1 control characters, DEL, and semicolons so text
// placed inside OSC 9 or OSC 777 cannot terminate or spoof escape sequences.
func sanitizeOSCField(s string, maxRunes int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) || r == ';' {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		if r == ' ' || r == '\t' {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	clean := strings.TrimSpace(b.String())
	return trimRunes(clean, maxRunes)
}
