package scriptum

import (
	"fmt"
	"strings"
)

// unifiedDiff renders one existing text file. The caller validates the
// repository-relative path (including rejecting control characters).
func unifiedDiff(path, before, after string) string {
	if before == after {
		return ""
	}
	name := func(prefix string) string {
		if !strings.ContainsAny(path, " \"\\") {
			return prefix + path
		}
		// Git understands C quoting, but not Go's Unicode escape sequences.
		escape := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
		return `"` + prefix + escape.Replace(path) + `"`
	}
	var out strings.Builder
	fmt.Fprintf(&out, "--- %s\n+++ %s\n", name("a/"), name("b/"))
	write := func(prefix byte, lines []string) {
		for _, line := range lines {
			out.WriteByte(prefix)
			out.WriteString(line)
			if !strings.HasSuffix(line, "\n") {
				out.WriteString("\n\\ No newline at end of file\n")
			}
		}
	}

	old, next := diffLines(before), diffLines(after)
	const context = 3
	for edits := lineChanges(old, next); len(edits) > 0; {
		// Merge touching context windows into a single hunk.
		first, last, n := edits[0], edits[0], 1
		for n < len(edits) && edits[n].oldStart-last.oldEnd <= 2*context {
			last = edits[n]
			n++
		}
		left, right := min(context, first.oldStart), min(context, len(old)-last.oldEnd)
		start, end := first.oldStart-left, last.oldEnd+right
		fmt.Fprintf(&out, "@@ -%s +%s @@\n", diffRange(start, end), diffRange(first.newStart-left, last.newEnd+right))
		for _, edit := range edits[:n] {
			write(' ', old[start:edit.oldStart])
			write('-', old[edit.oldStart:edit.oldEnd])
			write('+', next[edit.newStart:edit.newEnd])
			start = edit.oldEnd
		}
		write(' ', old[start:end])
		edits = edits[n:]
	}
	return out.String()
}

func diffRange(start, end int) string {
	if start == end {
		return fmt.Sprintf("%d,0", start)
	}
	return fmt.Sprintf("%d,%d", start+1, end-start)
}

func diffLines(s string) []string {
	lines := strings.SplitAfter(s, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}

type lineChange struct{ oldStart, oldEnd, newStart, newEnd int }

func lineChanges(a, b []string) []lineChange {
	// Preserve the common tail even if its lines repeat in a changed block.
	for len(a) > 0 && len(b) > 0 && a[len(a)-1] == b[len(b)-1] {
		a, b = a[:len(a)-1], b[:len(b)-1]
	}
	var changes []lineChange
	for i, j := 0, 0; i < len(a) || j < len(b); {
		if i < len(a) && j < len(b) && a[i] == b[j] {
			i++
			j++
			continue
		}
		x, y := nextMatch(a, b, i, j)
		changes = append(changes, lineChange{i, x, j, y})
		i, j = x, y
	}
	return changes
}

// Look ahead equally on both sides until a shared line appears. Each search
// advances at least one side by its search distance, avoiding a quadratic
// comparison of unrelated files. The result need not be a minimal edit script.
func nextMatch(a, b []string, i, j int) (int, int) {
	if i == len(a) || j == len(b) {
		return len(a), len(b)
	}
	seenA, seenB := make(map[string]int), make(map[string]int)
	for ; i < len(a) || j < len(b); i, j = i+1, j+1 {
		if i < len(a) {
			if k, ok := seenB[a[i]]; ok {
				return i, k
			}
			seenA[a[i]] = i
		}
		if j < len(b) {
			if k, ok := seenA[b[j]]; ok {
				return k, j
			}
			seenB[b[j]] = j
		}
	}
	return len(a), len(b)
}
