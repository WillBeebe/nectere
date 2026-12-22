// Command nectere-crossover plans and analyzes offline model trials.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/crossover"
)

func run(args []string, in io.Reader, out io.Writer) error {
	if len(args) == 4 && args[0] == "observe" {
		return crossover.Observe(in, out, args[1], args[2], args[3])
	}
	if len(args) != 1 {
		return errors.New("usage: nectere-crossover plan | observe {live|shadow} EVIDENCE TEMPLATE | report | priorities | pressure | dissent | recognition")
	}
	var result any
	var err error
	switch args[0] {
	case "plan":
		result, err = crossover.ReadPlan(in)
	case "dissent":
		result, err = crossover.Dissent(in)
	case "recognition":
		result, err = crossover.Recognition(in)
	case "pressure":
		result, err = crossover.Pressure(in)
	case "priorities":
		result, err = crossover.Priorities(in)
	case "report":
		result, err = crossover.Analyze(in)
	default:
		return errors.New("expected plan, observe, report, priorities, pressure, dissent or recognition")
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "nectere-crossover:", err)
		os.Exit(1)
	}
}
