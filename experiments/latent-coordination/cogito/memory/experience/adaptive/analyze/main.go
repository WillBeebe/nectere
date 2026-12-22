// Command analyze compares the two arms of a verified coding trial.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/adaptive/analyze/paired"
)

func run() error {
	path := flag.String("results", "-", "verified coding/score results JSON, or - for stdin")
	plan := flag.String("cases", "", "optional case manifest JSON in planned order")
	adaptive := flag.Bool("adaptive", false, "require adaptive claim receipts in both arms")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flag.Arg(0))
	}
	var results, cases []byte
	var err error
	if *path == "-" {
		results, err = io.ReadAll(os.Stdin)
	} else {
		results, err = os.ReadFile(*path)
	}
	if err != nil {
		return err
	}
	if *plan != "" {
		cases, err = os.ReadFile(*plan)
		if err != nil {
			return err
		}
	}
	r, err := paired.Analyze(results, cases)
	if err != nil {
		return err
	}
	if *adaptive && !r.Adaptive {
		return fmt.Errorf("missing adaptive decision receipts")
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
