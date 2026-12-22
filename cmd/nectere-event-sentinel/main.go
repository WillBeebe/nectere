// Command nectere-event-sentinel runs the Wave-2 Style #3 zero-LLM-token standing
// observer watching health, telemetry, waitfor, restarts, slow_http, and revisions
// and emitting structured hazard entries via loopback CallMCP over NDJSON.
package main

import (
	"os"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func main() {
	os.Exit(execagents.RunCLI(
		"nectere-event-sentinel",
		execagents.NewEventSentinelEngine(),
		os.Args[1:],
		os.Stdin,
		os.Stdout,
		os.Stderr,
	))
}
