// Command nectere-gate-witness runs the Core-20 Style #3 zero-LLM-token
// deterministic gate-witness engine over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"os"

	"github.com/WillBeebe/nectere/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-gate-witness",
		execagents.NewGateWitnessEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
