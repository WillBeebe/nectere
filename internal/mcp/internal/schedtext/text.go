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

const (
	// Fari 1 (v0) static-subset limits.
	maxSourceBytesV0  = 1 << 20
	maxInstructionsV0 = 256
	maxLiteralBytesV0 = 128
	maxStreamBytesV0  = 2048 // 4,096 four-bit symbols

	// MaxSourceBytes limits a Fari 2 scheduling source (16 MiB).
	MaxSourceBytes = 16 << 20
	// MaxInstructions limits non-blank instructions in a Fari 2 source, including the header.
	MaxInstructions = 4096
	// MaxLiteralBytes limits one ASCII literal in a Fari 2 source (4,096 four-bit symbols).
	MaxLiteralBytes = 2048
	// MaxStreamBytes limits one assembled ASCII stream in a Fari 2 source (65,536 four-bit symbols).
	MaxStreamBytes = 32768
)

// Only accept consecutive literal parts from A, one end, then a serve of
// that exact receipt. Reject Fari features outside this static subset.
var (
	frame = regexp.MustCompile(`^([a-z][a-z0-9_]*) = a <(part|end)> "([ -!#-~]+)"(?: @([a-z][a-z0-9_]*))?$`)
	serve = regexp.MustCompile(`^serve /([a-zA-Z][a-zA-Z0-9_]*) \$([a-z][a-z0-9_]*)$`)
)

// Parse returns the text each route serves, excluding the HTTP line ending.
// Fari 1 sources stay at v0 bounds; Fari 2 sources use the 16x v1 bounds.
func Parse(src string) (map[string]string, error) {
	if len(src) > MaxSourceBytes || !utf8.ValidString(src) || strings.ContainsRune(src, 0) {
		return nil, fmt.Errorf("expected valid UTF-8 Fari 1 or Fari 2 source up to %d MiB", MaxSourceBytes>>20)
	}
	header, body, ok := strings.Cut(src, "\n")
	if !ok {
		return nil, fmt.Errorf("expected Fari 1 or Fari 2 source")
	}
	var maxSource, maxInstructions, maxLiteral, maxStream int
	switch strings.TrimSpace(header) {
	case "fari 1":
		maxSource, maxInstructions, maxLiteral, maxStream = maxSourceBytesV0, maxInstructionsV0, maxLiteralBytesV0, maxStreamBytesV0
	case "fari 2":
		maxSource, maxInstructions, maxLiteral, maxStream = MaxSourceBytes, MaxInstructions, MaxLiteralBytes, MaxStreamBytes
	default:
		return nil, fmt.Errorf("expected Fari 1 or Fari 2 source")
	}
	if len(src) > maxSource {
		return nil, fmt.Errorf("source exceeds %d MiB", maxSource>>20)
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
		if count > maxInstructions {
			return nil, fmt.Errorf("line %d: too many instructions (max %d)", i+2, maxInstructions)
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
		if m == nil || len(m[3]) > maxLiteral || seen[m[1]] || m[1] == "input" || m[4] != prev || (prev == "" && m[2] != "part") {
			return nil, fmt.Errorf("line %d: invalid literal Fari stream", i+2)
		}
		seen[m[1]] = true
		prev, complete = m[1], m[2] == "end"
		text.WriteString(m[3])
		if text.Len() > maxStream { // Two four-bit symbols per ASCII byte.
			return nil, fmt.Errorf("line %d: stream exceeds %d symbols", i+2, maxStream*2)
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
