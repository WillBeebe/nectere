package mcp

import (
	_ "embed"

	"github.com/WillBeebe/nectere/v2/internal/mcp/internal/schedtext"
)

// Plain go build and go test use the same source without a generation step.
// Make replaces this loader with compiled constants through the Go overlay.
//
//go:embed node_sched_desc.fari
var schedulingSource string

var nodeSelectorDesc, preferredNodeSelectorDesc, tolerationsDesc = func() (string, string, string) {
	text, err := schedtext.Parse(schedulingSource)
	if err != nil {
		panic(err)
	}
	return text["nodeSelectorDesc"], text["preferredNodeSelectorDesc"], text["tolerationsDesc"]
}()
