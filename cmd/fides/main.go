// Command fides computes and verifies portable standing offline.
package main

import (
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/internal/fidescli"
)

func main() {
	if err := fidescli.Run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
