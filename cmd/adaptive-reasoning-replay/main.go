// Command adaptive-reasoning-replay runs the pure-Go, zero-SQLite, zero-LLM
// offline paired ablation suite across Nectere Adaptive Reasoning Depth,
// Per-Specialist Starter Memoria, and Targeted Cogitos (Rework v2 & Evidence Critic).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/replay/ablation"
)

func main() {
	if err := runCLI(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "adaptive-reasoning-replay: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("adaptive-reasoning-replay", flag.ContinueOnError)
	fs.SetOutput(stderr)

	format := fs.String("format", "markdown", "output format: markdown or json")
	ablationMode := fs.String("ablation", "all", "suite section to validate: all, depth, starter, cogitos, or invariants")
	resamples := fs.Int("resamples", ablation.DefaultConfig().Resamples, "root-clustered paired bootstrap resamples (default 5000)")
	seed := fs.Uint64("seed", ablation.DefaultConfig().Seed, "deterministic PRNG seed")
	outPath := fs.String("out", "", "optional output file path (writes stdout when empty)")
	timeout := fs.Duration("timeout", 120*time.Second, "suite timeout")

	if err := fs.Parse(args); err != nil {
		return err
	}
	fmtLower := strings.ToLower(strings.TrimSpace(*format))
	if fmtLower != "markdown" && fmtLower != "json" {
		return fmt.Errorf("unsupported --format %q (want markdown or json)", *format)
	}
	modeLower := strings.ToLower(strings.TrimSpace(*ablationMode))
	switch modeLower {
	case "all", "depth", "starter", "cogitos", "invariants":
	default:
		return fmt.Errorf("unsupported --ablation %q (want all, depth, starter, cogitos, or invariants)", *ablationMode)
	}
	if *resamples <= 0 {
		return fmt.Errorf("--resamples must be positive (%d)", *resamples)
	}

	ctx := context.Background()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	rep, err := ablation.RunSuite(ctx, ablation.Config{
		Resamples: *resamples,
		Seed:      *seed,
	})
	if err != nil {
		return err
	}

	var sectionPassed bool
	switch modeLower {
	case "all":
		sectionPassed = rep.AllPassed
	case "depth":
		sectionPassed = rep.DepthVsWidth.Passed
	case "starter":
		sectionPassed = rep.StarterMemoria.Passed
	case "cogitos":
		sectionPassed = rep.TargetedCogitos.Passed
	case "invariants":
		sectionPassed = rep.Invariants.Passed
	}

	var payload []byte
	if fmtLower == "json" {
		raw, mErr := json.MarshalIndent(rep, "", "  ")
		if mErr != nil {
			return fmt.Errorf("marshal json report: %w", mErr)
		}
		payload = append(raw, '\n')
	} else {
		payload = []byte(rep.RenderMarkdown())
	}

	if target := strings.TrimSpace(*outPath); target != "" {
		dir := filepath.Dir(target)
		if dir != "." && dir != "" {
			if mErr := os.MkdirAll(dir, 0o755); mErr != nil {
				return fmt.Errorf("create output directory: %w", mErr)
			}
		}
		if wErr := os.WriteFile(target, payload, 0o644); wErr != nil {
			return fmt.Errorf("write output %q: %w", target, wErr)
		}
	} else if _, wErr := io.Copy(stdout, bytes.NewReader(payload)); wErr != nil {
		return fmt.Errorf("write stdout: %w", wErr)
	}

	if !sectionPassed {
		return fmt.Errorf("ablation %q did not pass all assertions (all=%t depth=%t starter=%t cogitos=%t invariants=%t)",
			modeLower, rep.AllPassed, rep.DepthVsWidth.Passed, rep.StarterMemoria.Passed, rep.TargetedCogitos.Passed, rep.Invariants.Passed)
	}
	return nil
}
