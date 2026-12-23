// Command tapertools provides read-only offline taper replay audits and taper v2
// KV-cache / cross-model A/B / escalation experiment harnesses.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/taperab"
	"github.com/WillBeebe/nectere/v2/internal/scripttools/taperreplay"
)

func run(args []string) int {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub := args[0]
		rest := args[1:]
		if sub == "replay" {
			return runReplay(rest)
		}
		return runExperiment(sub, rest)
	}
	if replayArgs, ok := extractReplayModeArgs(args); ok {
		return runReplay(replayArgs)
	}
	return runExperiment("", args)
}

func extractReplayModeArgs(args []string) ([]string, bool) {
	var lastMode string
	hasMode := false
	stripped := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			stripped = append(stripped, args[i:]...)
			break
		}
		if a == "-mode" || a == "--mode" {
			if i+1 < len(args) {
				lastMode = args[i+1]
				hasMode = true
				i++
				continue
			}
		} else if strings.HasPrefix(a, "--mode=") {
			lastMode = strings.TrimPrefix(a, "--mode=")
			hasMode = true
			continue
		} else if strings.HasPrefix(a, "-mode=") {
			lastMode = strings.TrimPrefix(a, "-mode=")
			hasMode = true
			continue
		}
		stripped = append(stripped, a)
	}
	if hasMode && lastMode == "replay" {
		return stripped, true
	}
	return nil, false
}

func runReplay(args []string) int {
	fs := flag.NewFlagSet("tapertools replay", flag.ContinueOnError)
	dbPath := fs.String("db", "", "Path to jev_shadow.db SQLite file (required)")
	jsonOut := fs.Bool("json", false, "Emit JSON report to stdout")
	expectedTreat := fs.Float64("expected-treatment-pct", 50.0, "Expected treatment allocation percentage for SRM test")
	profilePath := fs.String("profile", "", "Optional ModelProfile JSON path")
	strictCost := fs.Bool("strict-cost-valid", false, "Exclude rows with cost_valid IS NULL")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*dbPath) == "" {
		fmt.Fprintln(os.Stderr, "tapertools replay: --db is required")
		return 2
	}
	rep, err := taperreplay.AnalyzeDB(taperreplay.Options{
		DBPath:               *dbPath,
		ExpectedTreatmentPct: *expectedTreat,
		ProfilePath:          *profilePath,
		StrictCostValid:      *strictCost,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}
	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
	} else {
		fmt.Println(taperreplay.FormatReportText(rep))
	}
	return 0
}

func runExperiment(subMode string, args []string) int {
	fs := flag.NewFlagSet("tapertools", flag.ContinueOnError)
	mode := fs.String("mode", subMode, "Mode: kv-audit, kv-probe, cross-model-ab, escalation-probe, or replay")
	dryRun := fs.Bool("dry-run", false, "Output planned execution without heavy scans or live mutations")
	jsonOut := fs.Bool("json", false, "Emit JSON to stdout")
	outPath := fs.String("out", "", "Optional path to write JSON output")
	outMD := fs.String("out-md", "", "Optional path to write Markdown report (kv-audit)")
	dbPath := fs.String("db", "", "Path to jev_shadow.db (opened strictly ?mode=ro)")
	transcriptsGlob := fs.String("transcripts-glob", "", "Glob pattern for transcript.jsonl files")
	profilePath := fs.String("profile", "", "Optional ModelProfile JSON path")
	apiURL := fs.String("api-url", "", "Sidecar base HTTP URL")
	token := fs.String("token", "", "Optional bearer token for sidecar HTTP API")
	pairsRaw := fs.String("pairs", "", "Comma-separated 'from->to' pairs for kv-probe")
	contextTokens := fs.Int("context-tokens", 150000, "Context tokens for break-even estimates")
	remainingCalls := fs.Int("remaining-calls", 8, "Expected remaining calls for break-even")
	probeTranscripts := fs.String("probe-transcripts", "", "Captured probe transcript glob")
	execute := fs.Bool("execute", false, "Run live sidecar preflight checks in kv-probe")
	startModel := fs.String("start-model", "flash-lite", "Initial model for escalation-probe")
	experimentID := fs.String("experiment-id", "", "Filter experiment_id in cross-model-ab")
	abModeFilter := fs.String("ab-mode-filter", "ab", "Filter mode in cross-model-ab")
	treatmentPct := fs.Int("treatment-pct", 50, "Treatment split pct")
	allowLiteTail := fs.Bool("allow-lite-tail", false, "Allow lite tail in cross-model-ab policy patch")
	applyPolicy := fs.Bool("apply-policy", false, "POST A/B policy patch to sidecar")
	resetPolicy := fs.Bool("reset-policy", false, "POST policy reset to sidecar")
	applyActive := fs.Bool("apply-active", false, "Propagate policy update to active swarms")
	minTrials := fs.Int("min-trials", taperab.DefaultMinTrialsPerArm, "Minimum trials per arm")
	maxGen1DropPP := fs.Float64("max-gen1-drop-pp", taperab.DefaultMaxGen1DropKeepPP, "Max gen-1 drop pp for KEEP")
	minCostSavedPct := fs.Float64("min-cost-saved-pct", taperab.DefaultMinCostSavedKeepPct, "Min cost saved pct for KEEP")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *mode == "replay" {
		if replayArgs, ok := extractReplayModeArgs(args); ok {
			return runReplay(replayArgs)
		}
		return runReplay(args)
	}
	if *mode == "" {
		fmt.Fprintln(os.Stderr, "tapertools: specify subcommand (replay|kv-audit|kv-probe|cross-model-ab|escalation-probe) or --mode")
		return 2
	}

	var payload map[string]any
	var err error
	switch *mode {
	case "kv-audit":
		payload, err = taperab.RunKVAudit(taperab.KVAuditOptions{
			TranscriptsGlob: *transcriptsGlob,
			DBPath:          *dbPath,
			ProfilePath:     *profilePath,
			DryRun:          *dryRun,
		})
	case "kv-probe":
		payload, err = taperab.RunKVProbe(taperab.KVProbeOptions{
			ProfilePath:      *profilePath,
			PairsRaw:         *pairsRaw,
			ContextTokens:    *contextTokens,
			RemainingCalls:   *remainingCalls,
			ProbeTranscripts: *probeTranscripts,
			Execute:          *execute,
			DryRun:           *dryRun,
			APIURL:           *apiURL,
			Token:            *token,
		})
	case "cross-model-ab":
		payload, err = taperab.RunCrossModelAB(taperab.CrossModelABOptions{
			DBPath:          *dbPath,
			ProfilePath:     *profilePath,
			ExperimentID:    *experimentID,
			ABModeFilter:    *abModeFilter,
			TreatmentPct:    *treatmentPct,
			AllowLiteTail:   *allowLiteTail,
			ApplyPolicy:     *applyPolicy,
			ResetPolicy:     *resetPolicy,
			ApplyActive:     *applyActive,
			DryRun:          *dryRun,
			MinTrials:       *minTrials,
			MaxGen1DropPP:   *maxGen1DropPP,
			MinCostSavedPct: *minCostSavedPct,
			APIURL:          *apiURL,
			Token:           *token,
		})
	case "escalation-probe":
		payload, err = taperab.RunEscalationProbe(taperab.EscalationProbeOptions{
			DBPath:      *dbPath,
			ProfilePath: *profilePath,
			StartModel:  *startModel,
			DryRun:      *dryRun,
			APIURL:      *apiURL,
		})
	default:
		fmt.Fprintf(os.Stderr, "tapertools: unsupported mode %q\n", *mode)
		return 2
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}

	if *outPath != "" && !*dryRun {
		b, mErr := json.MarshalIndent(payload, "", "  ")
		if mErr != nil {
			fmt.Fprintf(os.Stderr, "error: marshal --out %s: %v\n", *outPath, mErr)
			return 1
		}
		if wErr := writeFileAtomic(*outPath, append(b, '\n')); wErr != nil {
			fmt.Fprintf(os.Stderr, "error: write --out %s: %v\n", *outPath, wErr)
			return 1
		}
	}
	if *outMD != "" && !*dryRun && *mode == "kv-audit" {
		if wErr := writeFileAtomic(*outMD, []byte(taperab.FormatKVAuditMarkdown(payload))); wErr != nil {
			fmt.Fprintf(os.Stderr, "error: write --out-md %s: %v\n", *outMD, wErr)
			return 1
		}
	}
	if *jsonOut || *mode != "kv-audit" || *dryRun {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(payload)
	} else {
		fmt.Print(taperab.FormatKVAuditText(payload))
	}
	return 0
}

func writeFileAtomic(path string, data []byte) error {
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		return fmt.Errorf("output path %q is a directory", path)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".tapertools-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func main() {
	os.Exit(run(os.Args[1:]))
}
