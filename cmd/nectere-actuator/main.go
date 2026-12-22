// Command nectere-actuator runs the Wave-2 Style #3 zero-LLM-token deterministic
// binding actuation executor (offline V3AccordExportBundle/WinningCommitment verification
// and idempotent MCP actuation receipts) over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"io"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return execagents.RunCLI(
		"nectere-actuator",
		execagents.NewActuatorEngine(),
		args,
		stdin,
		stdout,
		stderr,
	)
}
