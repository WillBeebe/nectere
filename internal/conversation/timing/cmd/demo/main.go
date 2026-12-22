package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/conversation/timing"
)

func main() {
	if len(os.Args) > 1 {
		fmt.Fprintln(os.Stderr, "usage: faritiming")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	report, err := timing.Demo(ctx)
	cancel()
	if err == nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		err = enc.Encode(report)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
