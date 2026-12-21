// Command nectere-budget-treasurer runs the Core-20 Style #3 zero-LLM-token
// deterministic TreeBudget/WTU monitor over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"os"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-budget-treasurer",
		execagents.NewBudgetTreasurerEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
