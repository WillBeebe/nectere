package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/server/wakegen"
)

func main() {
	outPath := flag.String("out", "interactive_wakes_gen.go", "path to generated Go file")
	check := flag.Bool("check", false, "verify output file matches deterministic generator output without writing")
	flag.Parse()

	if *check {
		existing, err := os.ReadFile(*outPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read %s: %v\n", *outPath, err)
			os.Exit(1)
		}
		if err := wakegen.Check(existing); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	src, err := wakegen.Generate()
	if err != nil {
		fmt.Fprintf(os.Stderr, "generate %s: %v\n", *outPath, err)
		os.Exit(1)
	}
	if err := os.WriteFile(*outPath, src, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", *outPath, err)
		os.Exit(1)
	}
}
