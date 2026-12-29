package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
)

const memoriaImpactTimeout = 10 * time.Second

func runMemoriaImpact(args []string, out io.Writer, deps memoriaDeps) error {
	if out == nil {
		out = io.Discard
	}
	fs := flag.NewFlagSet("memoria impact", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintln(out, "usage: dag-ctl memoria impact [--json]")
			return flag.ErrHelp
		}
		return fmt.Errorf("usage: dag-ctl memoria impact [--json]: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for memoria impact: %s (usage: dag-ctl memoria impact [--json])", strings.Join(fs.Args(), " "))
	}

	report, err := fetchMemoriaImpact(deps)
	if err != nil {
		return err
	}
	if *asJSON {
		enc, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "%s\n", enc)
		return err
	}
	_, err = fmt.Fprint(out, renderMemoriaImpactHuman(report))
	return err
}

func fetchMemoriaImpact(deps memoriaDeps) (impact.Report, error) {
	var empty impact.Report
	defaults := defaultMemoriaDeps()
	loadRT := deps.loadRuntime
	if loadRT == nil {
		loadRT = defaults.loadRuntime
	}
	newClient := deps.newHTTPClient
	if newClient == nil {
		newClient = defaults.newHTTPClient
	}

	rt, err := loadRT()
	if err != nil {
		return empty, fmt.Errorf("memoria impact unavailable: %w", err)
	}
	if rt == nil || rt.Port <= 0 {
		return empty, errors.New("memoria impact unavailable: running daemon has no sidecar port")
	}

	client := newClient()
	if client == nil {
		client = defaults.newHTTPClient()
	}
	ctx, cancel := context.WithTimeout(context.Background(), memoriaImpactTimeout)
	defer cancel()

	endpoint := fmt.Sprintf("http://127.0.0.1:%d/api/memoria/impact", rt.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return empty, err
	}
	if rt.Token != "" {
		req.Header.Set("X-Sidecar-Token", rt.Token)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return empty, fmt.Errorf("memoria impact unavailable: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return empty, fmt.Errorf("memoria impact endpoint returned unexpected redirect (%d)", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMemoriaResponseBytes+1))
	if err != nil {
		return empty, fmt.Errorf("read memoria impact response: %w", err)
	}
	if int64(len(body)) > maxMemoriaResponseBytes {
		return empty, fmt.Errorf("memoria impact response exceeded %d bytes", maxMemoriaResponseBytes)
	}

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return empty, errors.New("memoria impact unavailable: daemon returned 404 (may predate /api/memoria/impact)")
	case http.StatusServiceUnavailable:
		if msg := extractMemoriaError(body); msg != "" {
			return empty, fmt.Errorf("memoria impact unavailable: %s", msg)
		}
		return empty, errors.New("memoria impact unavailable (status 503)")
	case http.StatusUnauthorized, http.StatusForbidden:
		if msg := extractMemoriaError(body); msg != "" {
			return empty, fmt.Errorf("memoria impact unauthorized (%d): %s", resp.StatusCode, msg)
		}
		return empty, fmt.Errorf("memoria impact unauthorized (%d)", resp.StatusCode)
	default:
		if msg := extractMemoriaError(body); msg != "" {
			return empty, fmt.Errorf("memoria impact failed (%d): %s", resp.StatusCode, msg)
		}
		return empty, fmt.Errorf("memoria impact failed (status %d)", resp.StatusCode)
	}

	return decodeMemoriaImpactReport(body)
}

func decodeMemoriaImpactReport(body []byte) (impact.Report, error) {
	var report impact.Report
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return impact.Report{}, errors.New("invalid memoria impact payload: expected JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if err := dec.Decode(&report); err != nil {
		return impact.Report{}, fmt.Errorf("invalid memoria impact payload: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return impact.Report{}, errors.New("invalid memoria impact payload: trailing JSON content")
	}
	if report.Schema != impact.Schema {
		return impact.Report{}, fmt.Errorf("invalid memoria impact payload: unsupported schema %q (expected %q; daemon may predate current schema)", report.Schema, impact.Schema)
	}
	if report.Coverage == "" {
		return impact.Report{}, errors.New("invalid memoria impact payload: missing coverage field")
	}
	if len(report.Surfaces) == 0 {
		return impact.Report{}, errors.New("invalid memoria impact payload: missing surfaces")
	}
	for i, s := range report.Surfaces {
		if s.Surface == "" {
			return impact.Report{}, fmt.Errorf("invalid memoria impact payload: surface[%d] missing surface name", i)
		}
		if s.ChangedShare != nil {
			v := *s.ChangedShare
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
				return impact.Report{}, fmt.Errorf("invalid memoria impact payload: surface %q invalid changed_share %v", s.Surface, v)
			}
		}
	}
	return report, nil
}

func renderMemoriaImpactHuman(report impact.Report) string {
	var b strings.Builder
	started := formatUnixUTC(report.StartedAtUnix)
	asOf := formatUnixUTC(report.AsOfUnix)
	fmt.Fprintf(&b, "Memoria impact (%s; since daemon start; not a success rate)\n", report.Coverage)
	fmt.Fprintf(&b, "schema=%s started=%s as_of=%s complete=%t\n", report.Schema, started, asOf, report.Complete)
	if !report.Complete || report.Diagnostics != nil {
		if report.Diagnostics != nil {
			fmt.Fprintf(&b, "status: incomplete (invalid_enums=%d saturated=%d)\n",
				report.Diagnostics.InvalidEnums, report.Diagnostics.Saturated)
		} else {
			fmt.Fprintln(&b, "status: incomplete (partial snapshot)")
		}
	}
	for _, s := range report.Surfaces {
		share := "unavailable"
		if s.ChangedShare != nil {
			share = fmt.Sprintf("%.2f%%", *s.ChangedShare*100)
		}
		unit := s.Unit
		if unit == "" {
			unit = impact.UnitEvaluations
		}
		fmt.Fprintf(&b, "\n[%s] (%s)\n", s.Surface, unit)
		fmt.Fprintf(&b, "  evaluated=%d consulted=%d skipped=%d abstained=%d guarded=%d advice_only=%d\n",
			s.Evaluated, s.Consulted, s.Skipped, s.Abstained, s.Guarded, s.AdviceOnly)
		fmt.Fprintf(&b, "  outcomes: same=%d changed=%d unknown=%d changed_share=%s\n",
			s.Same, s.Changed, s.Unknown, share)
		if len(s.Reasons) == 0 {
			fmt.Fprintln(&b, "  reasons: none")
		} else {
			parts := make([]string, 0, len(s.Reasons))
			for _, rc := range s.Reasons {
				parts = append(parts, fmt.Sprintf("%s=%d", rc.Reason, rc.Count))
			}
			fmt.Fprintf(&b, "  reasons: %s\n", strings.Join(parts, " "))
		}
	}
	return b.String()
}

func formatUnixUTC(sec int64) string {
	if sec <= 0 {
		return "unknown"
	}
	return time.Unix(sec, 0).UTC().Format(time.RFC3339)
}
