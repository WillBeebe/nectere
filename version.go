// Package nectere reports the module versions used for extension compatibility.
package nectere

import (
	_ "embed"
	"runtime/debug"
	"strings"
)

//go:embed go.mod
var moduleFile string

// NexumVersion uses the linked module, including any versioned replacement.
// Generated test mains (e.g. Go 1.26 omitting deps, or Go 1.27+ with a local
// directory -modfile replacement reported as "(devel)") fall back to the
// module pin embedded from the same source tree. Non-test binaries never fall
// back and still report "(devel)" for unversioned local replacements.
func NexumVersion() string {
	const path = "github.com/WillBeebe/nexum/v3"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	isTest := strings.HasSuffix(info.Path, ".test")
	for _, d := range info.Deps {
		if d.Path == path {
			if d.Replace != nil {
				if isTest && (d.Replace.Version == "" || d.Replace.Version == "(devel)") {
					break
				}
				d = d.Replace
			}
			return strings.TrimPrefix(d.Version, "v")
		}
	}
	if isTest {
		for line := range strings.SplitSeq(moduleFile, "\n") {
			fields := strings.Fields(strings.TrimPrefix(strings.TrimSpace(line), "require "))
			if len(fields) >= 2 && fields[0] == path {
				return strings.TrimPrefix(fields[1], "v")
			}
		}
	}
	return ""
}
