package voicegraph

import (
	"regexp"
	"strings"
	"time"
	"unicode"
)

// GraphEdit is one normalized, verified graph operation extracted from speech.
// Multiple GraphEdits can be bundled into a single signed fari/stream/v1 frame
// for compound multi-step voice surgery.
type GraphEdit struct {
	Op                 string   `json:"op"`                             // hold | resume | skip | cancel_task | add_task | link | unlink | replace_deps | insert_between | split | replace | update | pause_swarm | resume_swarm | cancel_draft | noop
	Task               string   `json:"task,omitempty"`                 // primary target or new task name
	After              []string `json:"after,omitempty"`                // upstream dependency task names (add_task / link / unlink / replace_deps / insert_between)
	Before             []string `json:"before,omitempty"`               // downstream task names to rewire (insert_between)
	Purpose            string   `json:"purpose,omitempty"`              // description for add_task / update / replace
	AcceptanceCriteria string   `json:"acceptance_criteria,omitempty"`  // optional acceptance criteria for update
	Subtasks           []string `json:"subtasks,omitempty"`             // replacement task names (split / replace)
	Cascade            bool     `json:"cascade,omitempty"`              // cascade downstream on skip / cancel_task
	CostTier           string   `json:"cost_tier,omitempty"`            // trivial | standard | complex | critical (add_task / update)
	ReadOnly           *bool    `json:"read_only,omitempty"`            // read-only flag (add_task / update)
	Witnesses          []string `json:"witnesses,omitempty"`            // required witness names (add_task / update)
	OwnedPaths         []string `json:"owned_paths,omitempty"`          // optional owned path globs (update)
	Reason             string   `json:"reason,omitempty"`               // audit reason
	Transcript         string   `json:"transcript,omitempty"`           // raw spoken text
	Source             string   `json:"source,omitempty"`               // deterministic | ada_llm | explicit
	ParseMs            float64  `json:"parse_ms,omitempty"`             // sub-ms parse latency
	Provisional        bool     `json:"provisional,omitempty"`          // true when emitted from a Fari <part> frame
}

var (
	reNonAlnum = regexp.MustCompile(`[^a-z0-9_ ,;/-]+`)
	reSpaces   = regexp.MustCompile(`\s+`)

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

	clauseLeadVerbs = map[string]bool{
		"hold": true, "pause": true, "freeze": true, "block": true,
		"resume": true, "unhold": true, "unpause": true, "continue": true, "release": true,
		"skip": true, "bypass": true,
		"cancel": true, "kill": true, "drop": true, "remove": true, "delete": true,
		"add": true, "create": true, "new": true, "insert": true, "put": true,
		"link": true, "connect": true, "wire": true, "rewire": true,
		"unlink": true, "disconnect": true, "detach": true,
		"split": true, "replace": true, "swap": true, "change": true, "rename": true,
		"rewrite": true, "rebuild": true, "refactor": true, "migrate": true,
		"set": true, "make": true, "update": true, "mark": true, "require": true,
	}

	validCostTiers = map[string]string{
		"trivial":  "trivial",
		"low":      "trivial",
		"cheap":    "trivial",
		"standard": "standard",
		"normal":   "standard",
		"medium":   "standard",
		"complex":  "complex",
		"high":     "complex",
		"heavy":    "complex",
		"critical": "critical",
		"max":      "critical",
	}

	numberWords = map[string]int{
		"2": 2, "two": 2, "3": 3, "three": 3, "4": 4, "four": 4,
		"5": 5, "five": 5, "6": 6, "six": 6, "7": 7, "seven": 7,
		"8": 8, "eight": 8, "9": 9, "nine": 9, "10": 10, "ten": 10,
		"11": 11, "eleven": 11, "12": 12, "twelve": 12, "15": 15, "fifteen": 15,
		"20": 20, "twenty": 20,
	}
)

// ParseSpokenEdit parses a single spoken command (returns the first op of ParseSpokenEdits).
func ParseSpokenEdit(transcript string, existingTasks []string) GraphEdit {
	edits := ParseSpokenEdits(transcript, existingTasks)
	if len(edits) == 0 {
		return GraphEdit{Op: "noop", Transcript: strings.TrimSpace(transcript), Source: "deterministic"}
	}
	return edits[0]
}

// ParseSpokenEdits runs the sub-millisecond deterministic Fari voice grammar
// against a single or compound spoken utterance ("skip ui build, add fuzz tests
// after api build, and make release critical"), returning 1..N GraphEdits.
func ParseSpokenEdits(transcript string, existingTasks []string) []GraphEdit {
	start := time.Now()
	rawTrim := strings.TrimSpace(transcript)
	if rawTrim == "" {
		return []GraphEdit{{Op: "noop", Transcript: rawTrim, Source: "deterministic"}}
	}

	// Provisional cancellation takes precedence across the whole utterance.
	lowerAll := normalizeClause(rawTrim)
	for _, phrase := range cancelDraftPhrases {
		if strings.Contains(lowerAll, phrase) {
			return []GraphEdit{{
				Op:         "cancel_draft",
				Reason:     "voice cancel",
				Transcript: rawTrim,
				Source:     "deterministic",
				ParseMs:    elapsedMs(start),
			}}
		}
	}

	clauses := splitCompoundClauses(rawTrim)
	known := append([]string(nil), existingTasks...)
	var out []GraphEdit
	for _, cl := range clauses {
		if bulk := parseBulkAddClause(cl, known); len(bulk) > 0 {
			for i := range bulk {
				bulk[i].Transcript = strings.TrimSpace(cl)
				if bulk[i].Task != "" {
					known = append(known, bulk[i].Task)
				}
			}
			out = append(out, bulk...)
			continue
		}
		ed := parseSingleClause(cl, known)
		if ed.Op == "noop" {
			// If a compound utterance has an unrecognized clause, fall back to
			// trying the entire utterance as a single clause (or returning noop
			// so Ada LLM semantic fallback can handle the full sentence).
			if len(clauses) > 1 {
				single := parseSingleClause(rawTrim, existingTasks)
				single.Transcript = rawTrim
				single.ParseMs = elapsedMs(start)
				if single.Op != "noop" {
					return []GraphEdit{single}
				}
				return []GraphEdit{{Op: "noop", Transcript: rawTrim, Source: "deterministic", ParseMs: elapsedMs(start)}}
			}
			continue
		}
		ed.Transcript = strings.TrimSpace(cl)
		out = append(out, ed)
		// Feed newly created tasks into known tasks so later clauses in the same
		// utterance can reference them ("add fuzz tests after api build, then set fuzz tests critical").
		if (ed.Op == "add_task" || ed.Op == "insert_between") && ed.Task != "" {
			known = append(known, ed.Task)
		}
		if (ed.Op == "split" || ed.Op == "replace") && len(ed.Subtasks) > 0 {
			known = append(known, ed.Subtasks...)
		}
	}

	if len(out) == 0 {
		return []GraphEdit{{
			Op:         "noop",
			Transcript: rawTrim,
			Source:     "deterministic",
			ParseMs:    elapsedMs(start),
		}}
	}
	ms := elapsedMs(start)
	for i := range out {
		out[i].ParseMs = ms
	}
	if len(out) == 1 {
		out[0].Transcript = rawTrim
	}
	return out
}

func elapsedMs(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}

// splitCompoundClauses splits multi-step utterances cleanly without breaking
// "split X into A and B", "insert X between A and B", or "cancel X and everything downstream".
func splitCompoundClauses(raw string) []string {
	s := strings.TrimSpace(raw)
	// First normalize explicit clause delimiters (; and "and then" / "then").
	s = strings.ReplaceAll(s, ";", " |SPLIT| ")
	lower := strings.ToLower(s)
	var chunks []string
	// Walk tokens and split on "," or "then" or "and" when followed by a graph verb.
	rawWords := strings.Fields(s)
	lowerWords := strings.Fields(lower)
	var cur []string
	flush := func() {
		if len(cur) > 0 {
			joined := strings.Trim(strings.Join(cur, " "), " ,.")
			if joined != "" {
				chunks = append(chunks, joined)
			}
			cur = nil
		}
	}

	for i := 0; i < len(rawWords); i++ {
		w := rawWords[i]
		lw := strings.Trim(lowerWords[i], ".,")
		if w == "|SPLIT|" {
			flush()
			continue
		}
		hasTrailingComma := strings.HasSuffix(w, ",")
		nextVerb := false
		if i+1 < len(lowerWords) {
			nw := strings.Trim(lowerWords[i+1], ".,")
			if nw == "then" || nw == "also" || nw == "please" {
				if i+2 < len(lowerWords) {
					nw2 := strings.Trim(lowerWords[i+2], ".,")
					nextVerb = clauseLeadVerbs[nw2]
				}
			} else if clauseLeadVerbs[nw] {
				// Avoid splitting "and" right before a single word inside "split X into hold and resume".
				// A new clause verb almost always has at least one argument word after it.
				if i+2 < len(lowerWords) {
					nextVerb = true
				}
			}
		}

		if (lw == "then" || lw == "and") && nextVerb && len(cur) >= 2 {
			// Don't split "cancel X and everything downstream" (handled by nextVerb=false since "everything" isn't a verb).
			flush()
			continue
		}
		if hasTrailingComma && nextVerb && len(cur) >= 2 {
			cur = append(cur, strings.TrimSuffix(w, ","))
			flush()
			continue
		}
		cur = append(cur, w)
	}
	flush()
	if len(chunks) == 0 {
		return []string{raw}
	}
	return chunks
}

func parseBulkAddClause(raw string, existingTasks []string) []GraphEdit {
	clean := normalizeClause(raw)
	rest, ok := trimAnyPrefix(clean, "add ", "create ", "make ", "insert ", "spawn ", "generate ")
	if !ok {
		return nil
	}
	words := strings.Fields(rest)
	if len(words) == 0 {
		return nil
	}
	n, ok := numberWords[words[0]]
	if !ok {
		// Parse arbitrary integer 2..25
		val := 0
		allDigits := true
		for _, ch := range words[0] {
			if ch < '0' || ch > '9' {
				allDigits = false
				break
			}
			val = val*10 + int(ch-'0')
		}
		if !allDigits || val < 2 || val > 25 {
			return nil
		}
		n = val
	}
	tail := strings.TrimSpace(strings.Join(words[1:], " "))
	var deps []string
	for _, sep := range []string{" depending on ", " depends on ", " after ", " behind ", " following "} {
		if idx := strings.Index(tail, sep); idx >= 0 {
			depRaw := strings.TrimSpace(tail[idx+len(sep):])
			tail = strings.TrimSpace(tail[:idx])
			for _, d := range splitRawList(depRaw) {
				if resolved := resolveTaskName(stripLeadingTaskWord(d), existingTasks, false); resolved != "" {
					deps = append(deps, resolved)
				}
			}
			break
		}
	}
	purpose := strings.TrimSpace(tail)
	// Strip leading noun ("tasks", "nodes", "steps", "more tasks") and prepositions ("to", "about", "for", "on")
	topic := tail
	for _, p := range []string{"more ", "new ", "parallel ", "tasks ", "task ", "nodes ", "node ", "steps ", "step "} {
		topic = strings.TrimSpace(strings.TrimPrefix(topic, p))
	}
	for _, p := range []string{"tasks", "task", "nodes", "node", "steps", "step"} {
		if topic == p {
			topic = ""
		}
	}
	for _, p := range []string{"to look up info about ", "to research ", "to ", "about ", "for ", "on ", "called ", "named "} {
		topic = strings.TrimSpace(strings.TrimPrefix(topic, p))
	}
	baseSlug := slugifyTaskName(topic)
	if baseSlug == "" {
		baseSlug = "task"
	}
	if len(baseSlug) > 36 {
		baseSlug = baseSlug[:36]
	}
	existingSet := map[string]bool{}
	for _, t := range existingTasks {
		existingSet[t] = true
	}
	out := make([]GraphEdit, 0, n)
	idxNum := 1
	for len(out) < n {
		name := baseSlug + "_" + intToStr(idxNum)
		idxNum++
		if existingSet[name] {
			continue
		}
		existingSet[name] = true
		p := purpose
		if p == "" {
			p = "Voice-created task " + name
		}
		out = append(out, GraphEdit{
			Op:      "add_task",
			Task:    name,
			After:   deps,
			Purpose: p,
			Reason:  "voice bulk add",
			Source:  "deterministic",
		})
	}
	return out
}

func intToStr(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func parseSingleClause(raw string, existingTasks []string) GraphEdit {
	clean := normalizeClause(raw)
	out := GraphEdit{
		Op:     "noop",
		Source: "deterministic",
	}
	if clean == "" {
		return out
	}

	// 1. Swarm-wide pause / resume
	if clean == "pause swarm" || clean == "pause the swarm" || clean == "freeze swarm" || clean == "freeze the swarm" || clean == "pause all" || clean == "pause everything" {
		out.Op = "pause_swarm"
		out.Reason = "voice pause swarm"
		return out
	}
	if clean == "resume swarm" || clean == "resume the swarm" || clean == "unpause swarm" || clean == "unpause the swarm" || clean == "continue swarm" || clean == "resume all" || clean == "unfreeze swarm" {
		out.Op = "resume_swarm"
		out.Reason = "voice resume swarm"
		return out
	}

	// 2. Insert between: "insert <new> between <a> and <b>" (plus mid-sentence partial "insert <new> between <a>")
	if rest, ok := trimAnyPrefix(clean, "insert ", "put ", "add ", "place ", "splice "); ok {
		if idx := strings.Index(rest, " between "); idx > 0 {
			newRaw := stripLeadingTaskWord(strings.TrimSpace(rest[:idx]))
			pairRaw := strings.TrimSpace(rest[idx+len(" between "):])
			newName := slugifyTaskName(newRaw)
			if andIdx := strings.Index(pairRaw, " and "); andIdx > 0 {
				fromRaw := stripLeadingTaskWord(strings.TrimSpace(pairRaw[:andIdx]))
				toRaw := stripLeadingTaskWord(strings.TrimSpace(pairRaw[andIdx+len(" and "):]))
				fromTask := resolveTaskName(fromRaw, existingTasks, false)
				toTask := resolveTaskName(toRaw, existingTasks, false)
				if newName != "" && fromTask != "" && toTask != "" && fromTask != toTask {
					out.Op = "insert_between"
					out.Task = newName
					out.After = []string{fromTask}
					out.Before = []string{toTask}
					out.Purpose = "Inserted between " + fromTask + " and " + toTask
					out.Reason = "voice insert_between"
					return out
				}
			} else if newName != "" {
				// Partial mid-sentence preview: show ghost node attached to first dep while user finishes speaking.
				fromTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSuffix(pairRaw, " and")), existingTasks, false)
				out.Op = "add_task"
				out.Task = newName
				if fromTask != "" {
					out.After = []string{fromTask}
				}
				out.Purpose = "Inserting " + newName + "..."
				out.Reason = "voice insert_between partial"
				return out
			}
		}
	}

	// 3. Unlink / Disconnect edge:
	//    "unlink <a> from <b>" / "disconnect <a> from <b>" / "remove dependency between <a> and <b>"
	//    "remove edge from <a> to <b>"
	if rest, ok := trimAnyPrefix(clean, "unlink ", "disconnect ", "detach "); ok {
		for _, sep := range []string{" from ", " and ", " to "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				a := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
				b := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(sep):])), existingTasks, false)
				if a != "" && b != "" && a != b {
					out.Op = "unlink"
					// Both directions handled smoothly by server if needed, default: remove a from b's deps (or b from a's deps).
					out.Task = b
					out.After = []string{a}
					out.Reason = "voice unlink"
					return out
				}
			}
		}
	}
	if rest, ok := trimAnyPrefix(clean, "remove dependency ", "remove edge ", "remove link ", "drop dependency "); ok {
		rest = strings.TrimPrefix(rest, "between ")
		rest = strings.TrimPrefix(rest, "from ")
		for _, sep := range []string{" to ", " and ", " from "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				a := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
				b := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(sep):])), existingTasks, false)
				if a != "" && b != "" && a != b {
					out.Op = "unlink"
					out.Task = b
					out.After = []string{a}
					out.Reason = "voice unlink"
					return out
				}
			}
		}
	}

	// 4. Replace / Swap / Rename / Rewrite / Rebuild / Migrate:
	//    "replace <old> with <new>" | "rewrite the ui using ember" | "migrate api to go"
	if rest, ok := trimAnyPrefix(clean, "replace ", "swap ", "rename ", "rewrite ", "rebuild ", "refactor ", "migrate "); ok {
		isRewriteVerb := strings.HasPrefix(clean, "rewrite ") || strings.HasPrefix(clean, "rebuild ") || strings.HasPrefix(clean, "refactor ") || strings.HasPrefix(clean, "migrate ")
		for _, sep := range []string{" using ", " with ", " for ", " in ", " to ", " into "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				oldRaw := stripLeadingTaskWord(strings.TrimSpace(rest[:idx]))
				newRaw := stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(sep):]))
				target := resolveTaskName(oldRaw, existingTasks, false)
				newSlug := slugifyTaskName(newRaw)
				if target != "" && newSlug != "" {
					newName := newSlug
					if newName == "something_else" || newName == "something" || newName == "another_task" {
						newName = target + "_v2"
					} else if isRewriteVerb && !strings.Contains(newName, target) {
						newName = target + "_" + newName
					}
					out.Op = "replace"
					out.Task = target
					out.Subtasks = []string{newName}
					out.Purpose = "Rewrite " + target + " using " + strings.ReplaceAll(newSlug, "_", " ")
					out.Reason = "voice replace"
					return out
				}
			}
		}
		// Partial mid-sentence preview: "replace auth tests" / "rewrite the ui using"
		trimmed := rest
		for _, suf := range []string{" using", " with", " for", " in", " to", " into"} {
			trimmed = strings.TrimSpace(strings.TrimSuffix(trimmed, suf))
		}
		if target := resolveTaskName(stripLeadingTaskWord(trimmed), existingTasks, false); target != "" && containsExact(existingTasks, target) {
			out.Op = "replace"
			out.Task = target
			out.Subtasks = []string{target + "_new"}
			out.Reason = "voice replace partial"
			return out
		}
	}

	// 5. Split: "split <task> into <a> and <b>" (plus partial "split <task> [into <a>]")
	if strings.HasPrefix(clean, "split ") {
		rest := stripLeadingTaskWord(strings.TrimSpace(strings.TrimPrefix(clean, "split ")))
		if idx := strings.Index(rest, " into "); idx > 0 {
			targetRaw := strings.TrimSpace(rest[:idx])
			partsRaw := strings.TrimSpace(rest[idx+len(" into "):])
			subtasks := splitNameList(partsRaw)
			if target := resolveTaskName(targetRaw, existingTasks, false); target != "" && len(subtasks) >= 1 {
				out.Op = "split"
				out.Task = target
				out.Subtasks = subtasks
				out.Reason = "voice split"
				return out
			}
		} else {
			trimmed := strings.TrimSpace(strings.TrimSuffix(rest, " into"))
			if target := resolveTaskName(stripLeadingTaskWord(trimmed), existingTasks, false); target != "" && containsExact(existingTasks, target) {
				out.Op = "split"
				out.Task = target
				out.Subtasks = []string{target + "_a", target + "_b"}
				out.Reason = "voice split partial"
				return out
			}
		}
	}

	// 6. Update metadata (witness, cost tier, read-only, purpose, paths)
	//    "add witness <w> to <task>" / "require witness <w> on <task>"
	if rest, ok := trimAnyPrefix(clean, "add witness ", "require witness ", "add verifier ", "require verifier "); ok {
		for _, sep := range []string{" to ", " on ", " for "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				wRaw := strings.TrimSpace(rest[:idx])
				tRaw := stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(sep):]))
				target := resolveTaskName(tRaw, existingTasks, false)
				witness := slugifyTaskName(wRaw)
				if target != "" && witness != "" {
					out.Op = "update"
					out.Task = target
					out.Witnesses = []string{witness}
					out.Reason = "voice add witness"
					return out
				}
			}
		}
	}
	//    "set purpose of <task> to <text>" / "change purpose of <task> to <text>"
	if rest, ok := trimAnyPrefix(clean, "set purpose of ", "change purpose of ", "update purpose of "); ok {
		if idx := strings.Index(rest, " to "); idx > 0 {
			target := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
			purpose := strings.TrimSpace(rest[idx+len(" to "):])
			if target != "" && purpose != "" {
				out.Op = "update"
				out.Task = target
				out.Purpose = purpose
				out.Reason = "voice update purpose"
				return out
			}
		}
	}
	//    "set <task> to critical|complex|standard|trivial [tier]" / "make <task> critical" / "make <task> read only"
	if rest, ok := trimAnyPrefix(clean, "set ", "make ", "mark ", "update "); ok {
		// Check "make <b> only depend on <a>" (replace_deps)
		for _, sep := range []string{" only depend on ", " only depends on ", " depend only on "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				toTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
				depRaw := strings.TrimSpace(rest[idx+len(sep):])
				var deps []string
				for _, d := range splitRawList(depRaw) {
					if r := resolveTaskName(stripLeadingTaskWord(d), existingTasks, false); r != "" {
						deps = append(deps, r)
					}
				}
				if toTask != "" && len(deps) > 0 {
					out.Op = "replace_deps"
					out.Task = toTask
					out.After = deps
					out.Reason = "voice replace_deps"
					return out
				}
			}
		}
		// Check "make <b> depend on <a>" (link)
		for _, sep := range []string{" depend on ", " depends on ", " wait for ", " after "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				toTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
				fromTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(sep):])), existingTasks, false)
				if fromTask != "" && toTask != "" && fromTask != toTask {
					out.Op = "link"
					out.Task = toTask
					out.After = []string{fromTask}
					out.Reason = "voice link"
					return out
				}
			}
		}
		// Check read-only / writable
		for _, suffix := range []string{" to read only", " read only", " to readonly", " readonly"} {
			if strings.HasSuffix(rest, suffix) {
				target := resolveTaskName(stripLeadingTaskWord(strings.TrimSuffix(rest, suffix)), existingTasks, false)
				if target != "" {
					ro := true
					out.Op = "update"
					out.Task = target
					out.ReadOnly = &ro
					out.Reason = "voice read_only"
					return out
				}
			}
		}
		for _, suffix := range []string{" to writable", " writable", " not read only", " read write"} {
			if strings.HasSuffix(rest, suffix) {
				target := resolveTaskName(stripLeadingTaskWord(strings.TrimSuffix(rest, suffix)), existingTasks, false)
				if target != "" {
					ro := false
					out.Op = "update"
					out.Task = target
					out.ReadOnly = &ro
					out.Reason = "voice writable"
					return out
				}
			}
		}
		// Check cost tier: "set <task> [cost] [tier] [to] <tier> [tier]" or "make <task> <tier>"
		trimmed := strings.TrimSuffix(strings.TrimSpace(rest), " tier")
		trimmed = strings.TrimSuffix(trimmed, " priority")
		words := strings.Fields(trimmed)
		if len(words) >= 2 {
			last := words[len(words)-1]
			if tier, ok := validCostTiers[last]; ok {
				head := strings.Join(words[:len(words)-1], " ")
				for _, tailWord := range []string{" to", " as", " cost tier", " tier", " cost", " priority"} {
					head = strings.TrimSuffix(strings.TrimSpace(head), tailWord)
				}
				target := resolveTaskName(stripLeadingTaskWord(head), existingTasks, false)
				if target != "" {
					out.Op = "update"
					out.Task = target
					out.CostTier = tier
					out.Reason = "voice cost_tier=" + tier
					return out
				}
			}
		}
	}

	// 7. Rewire / Link:
	//    "rewire <b> to only depend on <a>" | "link <a> to <b>" | "connect <a> to <b>"
	if rest, ok := trimAnyPrefix(clean, "rewire "); ok {
		for _, sep := range []string{" to only depend on ", " to depend on ", " to ", " after "} {
			if idx := strings.Index(rest, sep); idx > 0 {
				toTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
				depRaw := strings.TrimSpace(rest[idx+len(sep):])
				var deps []string
				for _, d := range splitRawList(depRaw) {
					if r := resolveTaskName(stripLeadingTaskWord(d), existingTasks, false); r != "" {
						deps = append(deps, r)
					}
				}
				if toTask != "" && len(deps) > 0 {
					out.Op = "replace_deps"
					out.Task = toTask
					out.After = deps
					out.Reason = "voice rewire"
					return out
				}
			}
		}
	}
	if rest, ok := trimAnyPrefix(clean, "link ", "connect ", "wire "); ok {
		if idx := strings.Index(rest, " to "); idx > 0 {
			fromTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[:idx])), existingTasks, false)
			toTask := resolveTaskName(stripLeadingTaskWord(strings.TrimSpace(rest[idx+len(" to "):])), existingTasks, false)
			if fromTask != "" && toTask != "" && fromTask != toTask {
				out.Op = "link"
				out.Task = toTask
				out.After = []string{fromTask}
				out.Reason = "voice link"
				return out
			}
		}
	}

	// 8. Add / Create task (optionally with trailing "as critical" / "with critical tier")
	if rest, ok := trimAnyPrefix(clean, "add ", "create ", "new ", "insert "); ok {
		rest = stripLeadingTaskWord(rest)
		var tier string
		for _, tKey := range []string{"critical", "complex", "standard", "trivial"} {
			for _, pat := range []string{" as " + tKey + " tier", " as " + tKey, " with " + tKey + " tier", " " + tKey + " tier"} {
				if strings.HasSuffix(rest, pat) {
					tier = tKey
					rest = strings.TrimSpace(strings.TrimSuffix(rest, pat))
				}
			}
		}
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
			// Strip trailing preposition during mid-sentence speech ("add security audit after")
			nameRaw = rest
			for _, suf := range []string{" depending on", " depends on", " after", " behind", " following", " between"} {
				nameRaw = strings.TrimSpace(strings.TrimSuffix(nameRaw, suf))
			}
		}
		newName := slugifyTaskName(nameRaw)
		if newName != "" {
			out.Op = "add_task"
			out.Task = newName
			out.After = deps
			out.CostTier = tier
			out.Purpose = "Voice-created task: " + strings.ReplaceAll(newName, "_", " ")
			out.Reason = "voice add"
			return out
		}
	}

	// 9. Hold / Pause task
	if rest, ok := trimAnyPrefix(clean, "hold ", "pause ", "freeze ", "block "); ok {
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "hold"
			out.Task = target
			out.Reason = "voice hold"
			return out
		}
	}

	// 10. Resume / Unhold task
	if rest, ok := trimAnyPrefix(clean, "resume ", "unhold ", "unpause ", "continue ", "release "); ok {
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "resume"
			out.Task = target
			out.Reason = "voice resume"
			return out
		}
	}

	// 11. Skip / Bypass (with optional cascade!)
	if rest, ok := trimAnyPrefix(clean, "skip ", "bypass "); ok {
		rest, cascade := stripCascadeSuffix(rest)
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "skip"
			out.Task = target
			out.Cascade = cascade
			out.Reason = "voice skip"
			return out
		}
	}

	// 12. Cancel / Kill / Drop task (with optional cascade!)
	if rest, ok := trimAnyPrefix(clean, "cancel ", "kill ", "drop ", "remove ", "delete "); ok {
		rest, cascade := stripCascadeSuffix(rest)
		if target := resolveTaskName(stripLeadingTaskWord(rest), existingTasks, false); target != "" {
			out.Op = "cancel_task"
			out.Task = target
			out.Cascade = cascade
			out.Reason = "voice cancel"
			return out
		}
	}

	return out
}

func stripCascadeSuffix(s string) (string, bool) {
	for _, suf := range []string{
		" and everything downstream",
		" and everything after it",
		" and all downstream tasks",
		" and downstream tasks",
		" and downstream",
		" with cascade",
		" cascading",
		" cascade",
	} {
		if strings.HasSuffix(s, suf) {
			return strings.TrimSpace(strings.TrimSuffix(s, suf)), true
		}
	}
	return s, false
}

func normalizeClause(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, "-", " ")
	s = reNonAlnum.ReplaceAllString(s, " ")
	s = strings.ReplaceAll(s, ",", " ")
	s = strings.ReplaceAll(s, ";", " ")
	s = reSpaces.ReplaceAllString(s, " ")
	s = strings.TrimSpace(s)
	for _, filler := range []string{"hey nectere ", "nectere ", "ok ", "okay ", "please ", "can you ", "could you ", "go ahead and ", "actually ", "now ", "also ", "then ", "uh ", "um "} {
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

func containsExact(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

// resolveTaskName matches a spoken phrase like "auth tests" or "auth test" to an
// existing task like "auth_tests", falling back to a clean slug.
func resolveTaskName(spoken string, existing []string, allowNew bool) string {
	spoken = strings.TrimSpace(spoken)
	if spoken == "" {
		return ""
	}
	wantKey := canonicalKey(spoken)
	if wantKey == "" {
		return ""
	}
	for _, name := range existing {
		if canonicalKey(name) == wantKey {
			return name
		}
	}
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
	_ = allowNew
	return slugifyTaskName(spoken)
}
