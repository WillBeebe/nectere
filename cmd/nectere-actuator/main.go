// Command nectere-actuator runs the Wave-2 Style #3 zero-LLM-token deterministic
// binding actuation executor (offline AccordBundle/WinningCommitment verification
// and idempotent MCP actuation receipts) over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"os"

	"github.com/WillBeebe/nectere/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-actuator",
		execagents.NewActuatorEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
