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
// Go 1.26 omits dependency records from generated test mains. Only those
// binaries use the module pin compiled from the same source tree.
func NexumVersion() string {
	const path = "github.com/WillBeebe/nexum/v3"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, d := range info.Deps {
		if d.Path == path {
			if d.Replace != nil {
				d = d.Replace
			}
			return strings.TrimPrefix(d.Version, "v")
		}
	}
	if strings.HasSuffix(info.Path, ".test") {
		for line := range strings.SplitSeq(moduleFile, "\n") {
			fields := strings.Fields(strings.TrimPrefix(strings.TrimSpace(line), "require "))
			if len(fields) >= 2 && fields[0] == path {
				return strings.TrimPrefix(fields[1], "v")
			}
		}
	}
	return ""
}
