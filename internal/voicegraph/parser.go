package voicegraph

import (
	"regexp"
	"strings"
	"time"
	"unicode"
)

// GraphEdit is the normalized, verified graph operation extracted from speech.
type GraphEdit struct {
	Op          string   `json:"op"`                     // hold | resume | skip | cancel_task | add_task | link | split | cancel_draft | noop
	Task        string   `json:"task,omitempty"`         // primary target or new task name
	After       []string `json:"after,omitempty"`        // dependency task names (for add_task / link)
	Purpose     string   `json:"purpose,omitempty"`      // optional description for add_task
	Subtasks    []string `json:"subtasks,omitempty"`     // replacement task names (for split)
	Reason      string   `json:"reason,omitempty"`       // audit reason
	Transcript  string   `json:"transcript,omitempty"`   // raw spoken text
	Source      string   `json:"source,omitempty"`       // deterministic | ada_llm
	ParseMs     float64  `json:"parse_ms,omitempty"`     // sub-ms parse latency
	Provisional bool     `json:"provisional,omitempty"`  // true when emitted from a Fari <part> frame
}

var (
	reNonAlnum = regexp.MustCompile(`[^a-z0-9_ -]+`)
	reSpaces   = regexp.MustCompile(`\s+`)

	// Cancel provisional draft patterns ("wait, scratch that", "never mind", etc.)
	cancelDraftPhrases = []string{
		"scratch that",
		"never mind",
		"nevermind",
		"cancel that",
		"cancel edit",
		"drop that",
		"forget it",
		"undo that",
		"abort",
	}
)

// ParseSpokenEdit runs the sub-millisecond deterministic Fari voice grammar
// against a transcript and existing swarm task names.
func ParseSpokenEdit(transcript string, existingTasks []string) GraphEdit {
	start := time.Now()
	clean := normalizeTranscript(transcript)
	out := GraphEdit{
		Op:         "noop",
		Transcript: strings.TrimSpace(transcript),
		Source:     "deterministic",
	}
	defer func() {
		out.ParseMs = float64(time.Since(start).Microseconds()) / 1000.0
	}()
	if clean == "" {
		return out
	}

	// 1. Provisional cancellation ("wait scratch that", "never mind")
	for _, phrase := range cancelDraftPhrases {
		if strings.Contains(clean, phrase) {
			out.Op = "cancel_draft"
			out.Reason = "voice cancel"
			return out
		}
	}

	// 2. Split: "split <task> into <a> and <b>"
	if strings.HasPrefix(clean, "split ") {
		rest := strings.TrimSpace(strings.TrimPrefix(clean, "split "))
		rest = stripLeadingTaskWord(rest)
		if idx := strings.Index(rest, " into "); idx > 0 {
			targetRaw := strings.TrimSpace(rest[:idx])
			partsRaw := strings.TrimSpace(rest[idx+len(" into "):])
			subtasks := splitNameList(partsRaw)
			if target := resolveTaskName(targetRaw, existingTasks, false); target != "" && len(subtasks) >= 2 {
				out.Op = "split"
				out.Task = target
				out.Subtasks = subtasks
				out.Reason = "voice split"
				return out
			}
		}
	}

	// 3. Link / Rewire:
	//    "link <a> to <b>" / "connect <a> to <b>" => <b> depends on <a>
	//    "make <b> depend on <a>" => <b> depends on <a>
	if rest, ok := trimAnyPrefix(clean, "link ", "connect ", "wire "); ok {
		if idx := strings.Index(rest, " to "); idx > 0 {
			fromRaw := stripLeadingTaskWord(strings.TrimSpace(rest[:idx]))
			toRaw := stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(" to "):]))
			fromTask := resolveTaskName(fromRaw, existingTasks, false)
			toTask := resolveTaskName(toRaw, existingTasks, false)
			if fromTask != "" && toTask != "" && fromTask != toTask {
				out.Op = "link"
				out.Task = toTask
				out.After = []string{fromTask}
				out.Reason = "voice link"
				return out
			}
		}
	}
	if strings.HasPrefix(clean, "make ") {
		rest := strings.TrimSpace(strings.TrimPrefix(clean, "make "))
		for _, sep := range []string{" depend on ", " depends on ", " wait for ", " after "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				toRaw := stripLeadingTaskWord(strings.TrimSpace(rest[:idx]))
				fromRaw := stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(sep):]))
				toTask := resolveTaskName(toRaw, existingTasks, false)
				fromTask := resolveTaskName(fromRaw, existingTasks, false)
				if fromTask != "" && toTask != "" && fromTask != toTask {
					out.Op = "link"
					out.Task = toTask
					out.After = []string{fromTask}
					out.Reason = "voice link"
					return out
				}
			}
		}
	}

	// 4. Add / Create task:
	//    "add <new> after <dep>" / "create task <new> depending on <dep>" / "add <new>"
	if rest, ok := trimAnyPrefix(clean, "add ", "create ", "new ", "insert "); ok {
		rest = stripLeadingTaskWord(rest)
		var nameRaw string
		var deps []string
		for _, sep := range []string{" depending on ", " depends on ", " after ", " behind ", " following "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				nameRaw = strings.TrimSpace(rest[:idx])
				depRaw := strings.TrimSpace(rest[idx+len(sep):])
				for _, d := range splitRawList(depRaw) {
					if resolved := resolveTaskName(stripLeadingTaskWord(d), existingTasks, false); resolved != "" {
						deps = append(deps, resolved)
					}
				}
				break
			}
		}
		if nameRaw == "" {
			nameRaw = rest
		}
		newName := slugifyTaskName(nameRaw)
		if newName != "" {
			out.Op = "add_task"
			out.Task = newName
			out.After = deps
			out.Purpose = "Voice-created task: " + strings.ReplaceAll(newName, "_", " ")
			out.Reason = "voice add"
			return out
		}
	}

	// 5. Hold / Pause
	if rest, ok := trimAnyPrefix(clean, "hold ", "pause ", "freeze ", "block "); ok {
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "hold"
			out.Task = target
			out.Reason = "voice hold"
			return out
		}
	}

	// 6. Resume / Unhold
	if rest, ok := trimAnyPrefix(clean, "resume ", "unhold ", "unpause ", "continue ", "release "); ok {
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "resume"
			out.Task = target
			out.Reason = "voice resume"
			return out
		}
	}

	// 7. Skip / Bypass
	if rest, ok := trimAnyPrefix(clean, "skip ", "bypass "); ok {
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "skip"
			out.Task = target
			out.Reason = "voice skip"
			return out
		}
	}

	// 8. Cancel / Kill / Drop task
	if rest, ok := trimAnyPrefix(clean, "cancel ", "kill ", "drop ", "remove ", "delete "); ok {
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "cancel_task"
			out.Task = target
			out.Reason = "voice cancel"
			return out
		}
	}

	return out
}

func normalizeTranscript(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, "-", " ")
	s = reNonAlnum.ReplaceAllString(s, " ")
	s = reSpaces.ReplaceAllString(s, " ")
	s = strings.TrimSpace(s)
	// Strip polite filler prefixes so "hey nectere hold auth tests" still hits <0.1ms.
	for _, filler := range []string{"hey nectere ", "nectere ", "ok ", "okay ", "please ", "can you ", "go ahead and ", "uh ", "um "} {
		s = strings.TrimPrefix(s, filler)
	}
	return strings.TrimSpace(s)
}

func trimAnyPrefix(s string, prefixes ...string) (string, bool) {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return strings.TrimSpace(strings.TrimPrefix(s, p)), true
		}
	}
	return "", false
}

func stripLeadingTaskWord(s string) string {
	for _, p := range []string{"the task ", "task ", "node ", "the node ", "step ", "the step ", "a ", "an ", "the "} {
		if strings.HasPrefix(s, p) {
			s = strings.TrimSpace(strings.TrimPrefix(s, p))
		}
	}
	return s
}

func splitRawList(s string) []string {
	s = strings.ReplaceAll(s, " and ", ",")
	parts := strings.Split(s, ",")
	var out []string
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func splitNameList(s string) []string {
	raw := splitRawList(s)
	var out []string
	for _, r := range raw {
		if slug := slugifyTaskName(stripLeadingTaskWord(r)); slug != "" {
			out = append(out, slug)
		}
	}
	return out
}

func slugifyTaskName(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	lastUnderscore := false
	for _, r := range s {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
			lastUnderscore = false
		case r == '_' || r == '-' || unicode.IsSpace(r):
			if b.Len() > 0 && !lastUnderscore {
				b.WriteByte('_')
				lastUnderscore = true
			}
		}
	}
	res := strings.Trim(b.String(), "_")
	if len(res) > 48 {
		res = res[:48]
	}
	return res
}

func canonicalKey(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// resolveTaskName matches a spoken phrase like "auth tests" to an existing task
// like "auth_tests" or "t_auth_tests", falling back to a clean slug if allowed.
func resolveTaskName(spoken string, existing []string, allowNew bool) string {
	spoken = strings.TrimSpace(spoken)
	if spoken == "" {
		return ""
	}
	wantKey := canonicalKey(spoken)
	if wantKey == "" {
		return ""
	}
	// 1. Exact canonical match.
	for _, name := range existing {
		if canonicalKey(name) == wantKey {
			return name
		}
	}
	// 2. Suffix/substring match (e.g. "auth" -> "auth_tests", "t_auth" -> "auth").
	best := ""
	bestLen := 1 << 30
	for _, name := range existing {
		ck := canonicalKey(name)
		if strings.Contains(ck, wantKey) || strings.Contains(wantKey, ck) {
			if len(name) < bestLen {
				best = name
				bestLen = len(name)
			}
		}
	}
	if best != "" {
		return best
	}
	if allowNew {
		return slugifyTaskName(spoken)
	}
	return slugifyTaskName(spoken)
}
