// Command nectere-mesh-broker runs the Wave-2 Style #3 zero-LLM-token deterministic
// Comlink peer placement scorer (stale >90s, bucket <=2%, unverified v1 filtering,
// deterministic peerNum tie-break, and fail-closed local fallback) over NDJSON.
package main

import (
	"os"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-mesh-broker",
		execagents.NewMeshBrokerEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
