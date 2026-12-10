// Command nectere-pacer runs the Core-20 Style #3 zero-LLM-token deterministic
// AIMD queue/quota throughput pacer over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"os"

	"github.com/WillBeebe/nectere/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-pacer",
		execagents.NewPacerEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
