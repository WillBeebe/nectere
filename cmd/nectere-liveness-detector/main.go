// Command nectere-liveness-detector runs the Core-20 Style #3 zero-LLM-token
// O(V+E) wait-for graph cycle and stall detector over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"os"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
