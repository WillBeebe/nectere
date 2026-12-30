// Command nectere-voice (optional enhanced nectere/voice module) wires
// Nectere's public voicecli runtime to the ada-conversation capture and turn
// driver without importing any private nectere/v2 internal packages.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/WillBeebe/nectere/v2/voicecli"
	"github.com/WillBeebe/nectere/voice/driver"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(voicecli.Run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, driver.New()))
}
