// Command quota-opt-replay runs strictly read-only, deterministic offline replay
// of quota ledger windows, decisions telemetry SQLite databases, and swarm DBs
// up to an explicit cutoff timestamp, producing a Phase 1 Go/No-Go scorecard in
// JSON and/or Markdown.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	_ "modernc.org/sqlite" // pure-Go SQLite driver registered only in CLI / tests

	"github.com/WillBeebe/nectere/v2/internal/replay"
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			*s = append(*s, trimmed)
		}
	}
	return nil
}

const cliUsage = `usage: quota-opt-replay [flags]

Strictly read-only offline replay of quota ledger windows, decisions telemetry,
usage segments, route traces, policyopt trials, and swarm DBs (?mode=ro).
Makes zero live provider calls and never mutates any input database.

Flags:
  -decisions-db PATH   Path to read-only decisions SQLite DB (optional)
  -quota-ledger PATH   Path to quota ledger JSONL file (optional)
  -swarms-dir DIR      Directory scanned for read-only swarm SQLite DBs (optional)
  -swarm-db PATH       Explicit read-only swarm SQLite DB path (repeatable or comma-separated)
  -cutoff TIMESTAMP    Explicit UTC cutoff (RFC3339, RFC3339Nano, or unix epoch; default: deterministic max input timestamp)
  -scope KEY           Optional scope key override for ledger window classification
  -format MODE         Output format: json | markdown | both (default: both with -out, json to stdout)
  -out DIR             Output directory (writes scorecard.json and/or scorecard.md inside DIR)
  -json-out PATH       Optional explicit JSON output file path
  -md-out PATH         Optional explicit Markdown output file path
  -strict              Exit non-zero (3) when Phase 1 scorecard verdict is NO_GO, E0 matrix is FAIL, or E1 readout is STOP
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("quota-opt-replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		_, _ = io.WriteString(stderr, cliUsage)
	}

	decisionsDB := fs.String("decisions-db", "", "path to read-only decisions SQLite DB")
	quotaLedger := fs.String("quota-ledger", "", "path to read-only quota ledger JSONL file")
	swarmsDir := fs.String("swarms-dir", "", "directory scanned for read-only swarm SQLite DBs")
	var swarmDBs stringSliceFlag
	fs.Var(&swarmDBs, "swarm-db", "explicit read-only swarm SQLite DB path (repeatable or comma-separated)")
	cutoffStr := fs.String("cutoff", "", "explicit UTC cutoff timestamp (RFC3339/RFC3339Nano/unix epoch)")
	scopeKey := fs.String("scope", "", "optional scope key label for ledger windows")
	format := fs.String("format", "", "output format: json | markdown | both")
	outDir := fs.String("out", "", "output directory for scorecard.json / scorecard.md")
	jsonOut := fs.String("json-out", "", "explicit JSON output file path")
	mdOut := fs.String("md-out", "", "explicit Markdown output file path")
	strict := fs.Bool("strict", false, "exit 3 when verdict is NO_GO, E0 matrix is FAIL, or E1 readout is STOP")

	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "quota-opt-replay: unexpected positional args: %v\n", fs.Args())
		return 2
	}

	cutoff, err := replay.ParseCutoff(*cutoffStr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "quota-opt-replay: %v\n", err)
		return 2
	}

	cfg := replay.Config{
		Cutoff:          cutoff,
		SwarmDBPaths:    []string(swarmDBs),
		DecisionsDBPath: strings.TrimSpace(*decisionsDB),
		QuotaLedgerPath: strings.TrimSpace(*quotaLedger),
		SwarmsDir:       strings.TrimSpace(*swarmsDir),
		ScopeKey:        strings.TrimSpace(*scopeKey),
	}
	if cfg.DecisionsDBPath == "" && cfg.QuotaLedgerPath == "" && cfg.SwarmsDir == "" && len(cfg.SwarmDBPaths) == 0 {
		_, _ = io.WriteString(stderr, "quota-opt-replay: at least one input (-decisions-db, -quota-ledger, -swarms-dir, or -swarm-db) is required\n")
		return 2
	}

	plan, err := replay.PreflightOutputs(cfg, *format, strings.TrimSpace(*outDir), strings.TrimSpace(*jsonOut), strings.TrimSpace(*mdOut))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "quota-opt-replay: %v\n", err)
		return 2
	}

	rep, err := replay.Run(context.Background(), cfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "quota-opt-replay: %v\n", err)
		return 1
	}

	if err := replay.WriteOutputs(rep, *format, strings.TrimSpace(*outDir), strings.TrimSpace(*jsonOut), strings.TrimSpace(*mdOut), stdout); err != nil {
		_, _ = fmt.Fprintf(stderr, "quota-opt-replay: %v\n", err)
		return 1
	}

	// Emit concise summary line to stdout only when stdout does not carry a report;
	// when stdout carries JSON or Markdown (e.g. -format both -md-out only), send the
	// summary to stderr so stdout remains strictly machine-parseable.
	if plan.WritesAnyFile {
		summaryDst := stdout
		if plan.StdoutCarriesReport {
			summaryDst = stderr
		}
		_, _ = fmt.Fprintf(summaryDst, "quota-opt-replay ok: verdict=%s e0=%s (%d/%d eps) e1=%s cutoff=%s windows=%d traces=%d digest=%s\n",
			rep.Scorecard.Verdict, rep.E0Matrix.Status, rep.E0Matrix.CanonicalEntryPointsCovered, 7,
			rep.E1Readout.GateStatus, rep.CutoffUTC, len(rep.Windows), rep.AAParity.TotalTraces, rep.ReportDigest[:16])
	}

	if *strict && (rep.Scorecard.Verdict == replay.VerdictNoGo || rep.E0Matrix.Status == replay.GateFail || rep.E1Readout.GateStatus == replay.E1GateStop) {
		return 3
	}
	return 0
}
