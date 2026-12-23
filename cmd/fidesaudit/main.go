// Command fidesaudit runs the offline Fides Gate-0 observational audit on a
// jev_shadow.db SQLite file or normalized JSONL attempt stream.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/fidesgate0"
)

func run(args []string) int {
	fs := flag.NewFlagSet("fidesaudit", flag.ContinueOnError)
	dbPath := fs.String("db", "", "Path to jev_shadow.db SQLite file (opened read-only)")
	jsonlPath := fs.String("input-jsonl", "", "Path to line-delimited JSON attempt records")
	jsonOut := fs.Bool("json", false, "Emit structured JSON report to stdout")
	minCellAttempts := fs.Int("min-cell-attempts", fidesgate0.DefaultMinCellAttempt, "Minimum valid attempts per (hook, task_family) cell")
	trainFrac := fs.Float64("train-frac", fidesgate0.DefaultTrainFrac, "Chronological training fraction (0, 1)")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	report, err := fidesgate0.RunAudit(fidesgate0.AuditOptions{
		DBPath:          *dbPath,
		JSONLPath:       *jsonlPath,
		MinCellAttempts: *minCellAttempts,
		TrainFrac:       *trainFrac,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fidesaudit: %v\n", err)
		return 2
	}
	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		fmt.Print(fidesgate0.FormatTextReport(report))
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:]))
}
