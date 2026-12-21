// Command fides computes and verifies portable standing offline.
package main

import (
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/fidescli"
)

func main() {
	if len(os.Args) == 2 {
		switch os.Args[1] {
		case "--version", "-version", "version":
			fmt.Println("fides", activeconv.BinaryVersion)
			return
		}
	}
	if err := fidescli.Run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
