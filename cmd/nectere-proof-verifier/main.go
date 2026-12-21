// Command nectere-proof-verifier runs the Core-20 Style #3 zero-LLM-token
// offline Nexum cryptographic proof verifier over stdin/stdout NDJSON (or --oneshot).
package main

import (
	"os"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-proof-verifier",
		execagents.NewProofVerifierEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
