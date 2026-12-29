package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

const maxTrialSignOffBytes = 1 << 20

func runMemoriaTrial(args []string, stdout io.Writer) error {
	flags := newExpFlagSet("exp memoria-trial", "Usage: dag-ctl exp memoria-trial --data-dir DIR [--protocol ID [--sign-off FILE] [--protocol-digest SHA256] [--as-of RFC3339] [--resamples N] [--seed N] [--cost-source NAME] [--pilot-only] [--fixture-only]]", stdout)
	dir := flags.String("data-dir", "", "local daemon data directory")
	protocol := flags.String("protocol", "", "explicit isolated trial protocol ID (omit for legacy memoria-start-v1 report)")
	signOffPath := flags.String("sign-off", "", "optional JSON file with independent pre-start TrialSignOff metadata")
	protocolDigest := flags.String("protocol-digest", "", "optional 64-hex pinned protocol digest to verify against the immutable protocol receipt")
	asOfStr := flags.String("as-of", "", "optional RFC3339 UTC evaluation timestamp, must not be in the future (defaults to now UTC)")
	resamples := flags.Int("resamples", experience.TrialEvalDefaultResamples, "paired bootstrap resamples (must be exactly 5000 for eligible_for_review)")
	seed := flags.Uint64("seed", 0, "optional diagnostic bootstrap seed (0 uses protocol-derived frozen seed; overrides mark nonfrozen_analysis)")
	costSource := flags.String("cost-source", "", "optional label documenting the metered cost source (must match signed CostSource when sign-off is provided)")
	pilotOnly := flags.Bool("pilot-only", false, "explicitly label run as pilot_only (blocks eligible_for_review)")
	fixtureOnly := flags.Bool("fixture-only", false, "explicitly label run as fixture_only (blocks eligible_for_review)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" {
		return errors.New("exp memoria-trial requires --data-dir")
	}
	if info, err := os.Stat(*dir); err != nil || !info.IsDir() {
		return errors.New("exp memoria-trial needs an existing directory")
	}
	visited := make(map[string]bool)
	flags.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	store := experience.NewStore(filepath.Join(*dir, "memoria", experience.Room))
	protoID := strings.TrimSpace(*protocol)
	if visited["protocol"] && protoID == "" {
		return errors.New("exp memoria-trial --protocol cannot be empty")
	}
	if !visited["protocol"] {
		for _, name := range []string{"sign-off", "protocol-digest", "as-of", "cost-source", "pilot-only", "fixture-only", "seed", "resamples"} {
			if visited[name] {
				return errors.New("exp memoria-trial evaluation flags require explicit --protocol")
			}
		}
		report, err := store.Report(time.Now())
		if err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(report)
	}
	if err := experience.ValidateDurationUpProtocolID(protoID); err != nil {
		return fmt.Errorf("exp memoria-trial: %w", err)
	}
	opts := experience.TrialEvalOptions{
		Resamples:              *resamples,
		Seed:                   *seed,
		ExpectedProtocolDigest: strings.TrimSpace(*protocolDigest),
		CostSource:             strings.TrimSpace(*costSource),
		PilotOnly:              *pilotOnly,
		FixtureOnly:            *fixtureOnly,
	}
	if strings.TrimSpace(*asOfStr) != "" {
		parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(*asOfStr))
		if err != nil {
			return fmt.Errorf("exp memoria-trial invalid --as-of: %w", err)
		}
		parsed = parsed.UTC()
		if parsed.After(time.Now().UTC()) {
			return errors.New("exp memoria-trial --as-of cannot be in the future")
		}
		opts.Now = parsed
	}
	if strings.TrimSpace(*signOffPath) != "" {
		so, err := loadTrialSignOffFile(strings.TrimSpace(*signOffPath))
		if err != nil {
			return err
		}
		opts.SignOff = so
	}
	report, err := store.EvaluateTrial(protoID, opts)
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(report)
}

func loadTrialSignOffFile(path string) (*experience.TrialSignOff, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("exp memoria-trial read sign-off: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("exp memoria-trial sign-off must be a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("exp memoria-trial open sign-off: %w", err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !os.SameFile(info, fi) || !fi.Mode().IsRegular() {
		return nil, errors.New("exp memoria-trial sign-off must remain a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxTrialSignOffBytes+1))
	if err != nil {
		return nil, fmt.Errorf("exp memoria-trial read sign-off: %w", err)
	}
	if len(raw) > maxTrialSignOffBytes {
		return nil, errors.New("exp memoria-trial sign-off exceeds maximum size")
	}
	so, err := experience.ParseTrialSignOffJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("exp memoria-trial invalid sign-off JSON: %w", err)
	}
	return &so, nil
}

// Read-only. Keep the originator's pin even if a publisher advances current.
func runExpMemoria(args []string, stdout io.Writer) error {
	flags := newExpFlagSet("exp memoria", "Usage: dag-ctl exp memoria --dir DIR --room ROOM --version SHA256 --history ABC", stdout)
	dir := flags.String("dir", "", "root directory of local Memoria rooms")
	room := flags.String("room", "", "population to query")
	version := flags.String("version", "", "pinned snapshot digest")
	history := flags.String("history", "", "two to six symbols from ABC")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" || *room == "" || *version == "" {
		return errors.New("exp memoria requires --dir, --room, --version and --history")
	}
	n := len(*history)
	if n < 2 || n > 6 || strings.Trim(*history, "ABC") != "" {
		return errors.New("exp memoria requires a history of two to six symbols from ABC")
	}
	root, err := os.OpenRoot(*dir)
	if err != nil {
		return err
	}
	defer root.Close()
	bank, err := memoria.Open(root.FS(), *room, *version)
	if err != nil {
		return err
	}
	forecast, err := bank.Query(int((*history)[n-2]-'A'), int((*history)[n-1]-'A'))
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(forecast)
}
