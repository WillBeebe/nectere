// Package schedtext evaluates the literal streams used for MCP scheduling
// descriptions. It lets standalone Go builds read the same Fari source as Make.
package schedtext

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Names is the complete set of required routes, in Go declaration order.
var Names = [...]string{"nodeSelectorDesc", "preferredNodeSelectorDesc", "tolerationsDesc"}

// Only accept consecutive literal parts from A, one end, then a serve of
// that exact receipt. Reject Fari features outside this static subset.
var (
	frame = regexp.MustCompile(`^([a-z][a-z0-9_]*) = a <(part|end)> "([ -!#-~]{1,128})"(?: @([a-z][a-z0-9_]*))?$`)
	serve = regexp.MustCompile(`^serve /([a-zA-Z][a-zA-Z0-9_]*) \$([a-z][a-z0-9_]*)$`)
)

// Parse returns the text each route serves, excluding the HTTP line ending.
func Parse(src string) (map[string]string, error) {
	header, body, ok := strings.Cut(src, "\n")
	if !ok || strings.TrimSpace(header) != "fari 1" || len(src) > 1<<20 || !utf8.ValidString(src) || strings.ContainsRune(src, 0) {
		return nil, fmt.Errorf("expected Fari 1 source up to 1 MiB")
	}
	routes := make(map[string]string)
	seen := make(map[string]bool)
	var text strings.Builder
	var prev string
	complete := false
	count := 1
	for i, raw := range strings.Split(body, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		count++
		if count > 256 {
			return nil, fmt.Errorf("line %d: too many instructions", i+2)
		}
		if complete {
			m := serve.FindStringSubmatch(line)
			if m == nil || m[2] != prev || routes[m[1]] != "" {
				return nil, fmt.Errorf("line %d: expected a new route serving $%s", i+2, prev)
			}
			routes[m[1]] = text.String()
			text.Reset()
			prev, complete = "", false
			continue
		}
		m := frame.FindStringSubmatch(line)
		if m == nil || seen[m[1]] || m[1] == "input" || m[4] != prev || (prev == "" && m[2] != "part") {
			return nil, fmt.Errorf("line %d: invalid literal Fari stream", i+2)
		}
		seen[m[1]] = true
		prev, complete = m[1], m[2] == "end"
		text.WriteString(m[3])
		if text.Len() > 2048 { // Two four-bit symbols per ASCII byte.
			return nil, fmt.Errorf("line %d: stream exceeds 4096 symbols", i+2)
		}
	}
	if prev != "" || len(routes) != len(Names) {
		return nil, fmt.Errorf("expected exactly %d completed scheduling routes", len(Names))
	}
	for _, name := range Names {
		if routes[name] == "" {
			return nil, fmt.Errorf("missing route /%s", name)
		}
	}
	return routes, nil
}
