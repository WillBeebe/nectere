// Command nectere-voice runs the stock Nectere voice CLI without the optional
// ada-conversation adapter. Explicit -adapter=ada-conversation requests fail
// closed with voicecli.ExitUnavailable before seeding, network, or capture;
// use the optional github.com/WillBeebe/nectere/voice build for enhanced mode.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/WillBeebe/nectere/v2/voicecli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(voicecli.Run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, nil))
}
