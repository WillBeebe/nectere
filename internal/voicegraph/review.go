package voicegraph

import (
	"errors"
	"slices"
	"strings"
)

// CheckSpokenDraft rejects preview-only interpretations. The interactive
// parser intentionally accepts prefixes and partial task names while typing.
func CheckSpokenDraft(edits []GraphEdit, tasks []string) error {
	if len(edits) == 0 {
		return errors.New("no speech command to review")
	}
	for _, edit := range edits {
		if edit.Source != "deterministic" || edit.Op == "noop" || edit.Op == "cancel_draft" {
			return errors.New("no clear command heard")
		}
		words := strings.Fields(normalizeClause(edit.Transcript))
		if len(words) < 2 || strings.HasSuffix(edit.Reason, " partial") {
			return errors.New("incomplete spoken command")
		}
		switch words[len(words)-1] {
		case "after", "before", "behind", "following", "between", "and", "then", "with", "using", "from", "to", "into", "on", "depending", "depends":
			return errors.New("incomplete spoken command")
		}
		switch edit.Op {
		case "hold", "resume", "skip", "cancel_task":
			name, _ := stripCascadeSuffix(strings.Join(words[1:], " "))
			if !exactSpokenTask(stripLeadingTaskWord(name), edit.Task, tasks) {
				return errors.New("say the full task name")
			}
		case "add_task":
			// A dependency must never silently disappear or bind a fuzzy match.
			if edit.Reason == "voice add" {
				text := strings.Join(words, " ")
				for _, sep := range []string{" depending on ", " depends on ", " after ", " behind ", " following "} {
					if _, tail, found := strings.Cut(text, sep); found {
						if edit.CostTier != "" {
							for _, suffix := range []string{" as " + edit.CostTier + " tier", " as " + edit.CostTier, " with " + edit.CostTier + " tier", " " + edit.CostTier + " tier"} {
								tail = strings.TrimSuffix(tail, suffix)
							}
						}
						deps := splitRawList(tail)
						if len(deps) == 0 || len(deps) != len(edit.After) {
							return errors.New("incomplete dependency list")
						}
						for i, dep := range deps {
							if !exactSpokenTask(stripLeadingTaskWord(dep), edit.After[i], tasks) {
								return errors.New("say the full dependency name")
							}
						}
						break
					}
				}
			}
		}
		if edit.Op == "add_task" || edit.Op == "insert_between" {
			tasks = append(tasks, edit.Task)
		}
	}
	return nil
}

func exactSpokenTask(spoken, target string, tasks []string) bool {
	key := canonicalKey(spoken)
	if key == "" || key != canonicalKey(target) || !containsExact(tasks, target) {
		return false
	}
	for _, task := range tasks {
		if task != target && canonicalKey(task) == key {
			return false
		}
	}
	return true
}

// SafeSpokenMatch only permits a single, reversible, fully specified action
// seen in both a preview and the independent final decode.
func SafeSpokenMatch(edits, previous []GraphEdit) bool {
	if len(edits) != 1 || len(previous) != 1 {
		return false
	}
	e, p := edits[0], previous[0]
	if p.Source != "deterministic" || normalizeClause(e.Transcript) != normalizeClause(p.Transcript) ||
		e.Op != p.Op || e.Task != p.Task || !slices.Equal(e.After, p.After) {
		return false
	}
	switch e.Op {
	case "hold":
		return strings.HasPrefix(normalizeClause(e.Transcript), "hold ")
	case "add_task":
		text := normalizeClause(e.Transcript)
		if !strings.HasPrefix(text, "add ") || e.CostTier != "" || e.Reason != "voice add" {
			return false
		}
		// Only simple names and explicit dependencies qualify. An edit with
		// another verb, a correction or an unsupported relation needs review.
		name, _, _ := strings.Cut(strings.TrimPrefix(text, "add "), " after ")
		for _, w := range strings.Fields(name) {
			if clauseLeadVerbs[w] || slices.Contains([]string{"and", "then", "no", "not", "instead", "actually", "before", "between", "except", "without"}, w) {
				return false
			}
		}
		return slugifyTaskName(name) == e.Task
	}
	return false
}
