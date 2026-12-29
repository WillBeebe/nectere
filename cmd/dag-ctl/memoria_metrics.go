package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
)

const (
	defaultMemoriaSince     = "24h"
	maxMemoriaSinceDays     = 30
	maxMemoriaSinceWindow   = maxMemoriaSinceDays * 24 * time.Hour
	maxMemoriaResponseBytes = 16 << 20
	memoriaRequestTimeout   = 10 * time.Second
)

type memoriaDeps struct {
	loadRuntime   func() (*mcp.RuntimeInfo, error)
	newHTTPClient func() *http.Client
}

func defaultMemoriaDeps() memoriaDeps {
	return memoriaDeps{
		loadRuntime: loadRuntime,
		newHTTPClient: func() *http.Client {
			return &http.Client{
				Timeout: memoriaRequestTimeout,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				},
			}
		},
	}
}

type memoriaMetricsHealth struct {
	EarliestMS         int64  `json:"earliest_ms,omitempty"`
	CheckpointsStopped bool   `json:"checkpoints_stopped"`
	Readable           bool   `json:"readable"`
	Stopped            bool   `json:"stopped"`
	LastCommitMS       int64  `json:"last_commit_ms,omitempty"`
	AgeMS              int64  `json:"age_ms"`
	Bytes              int64  `json:"bytes"`
	Failures           uint64 `json:"write_failures"`
	Conflicts          uint64 `json:"conflicts"`
	Deferred           uint64 `json:"deferred"`
}

type memoriaMetricsReport struct {
	m.Report
	MCPErrorRate *float64             `json:"mcp_error_rate"`
	P95Buckets   map[string]string    `json:"p95_buckets"`
	Source       string               `json:"source"`
	RootSource   string               `json:"root_source"`
	Health       memoriaMetricsHealth `json:"health"`
}

func cmdMemoria(args []string, out io.Writer) error {
	return runMemoriaWithDeps(args, out, defaultMemoriaDeps())
}

const memoriaUsage = "usage: dag-ctl memoria <metrics|impact> ...\n  dag-ctl memoria metrics [--since 24h] [--json]\n  dag-ctl memoria impact [--json]"

func runMemoriaWithDeps(args []string, out io.Writer, deps memoriaDeps) error {
	if out == nil {
		out = io.Discard
	}
	if len(args) == 0 {
		return errors.New(memoriaUsage)
	}
	switch args[0] {
	case "metrics":
		return runMemoriaMetrics(args[1:], out, deps)
	case "impact":
		return runMemoriaImpact(args[1:], out, deps)
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(out, memoriaUsage)
		return flag.ErrHelp
	default:
		return fmt.Errorf("unknown memoria subcommand %q (expected metrics or impact)", args[0])
	}
}

func runMemoriaMetrics(args []string, out io.Writer, deps memoriaDeps) error {
	fs := flag.NewFlagSet("memoria metrics", flag.ContinueOnError)
	fs.SetOutput(out)
	sinceFlag := fs.String("since", defaultMemoriaSince, "lookback window (e.g. 1h, 24h, 7d; max 30d)")
	asJSON := fs.Bool("json", false, "output JSON response")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(out, "usage: dag-ctl memoria metrics [--since 24h] [--json]")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	since, err := parseMemoriaSince(*sinceFlag)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), memoriaRequestTimeout)
	defer cancel()

	raw, rep, err := fetchMemoriaMetrics(ctx, deps, since)
	if err != nil {
		return err
	}

	if *asJSON {
		var buf bytes.Buffer
		if err := json.Indent(&buf, bytes.TrimSpace(raw), "", "  "); err != nil {
			return fmt.Errorf("format metrics JSON: %w", err)
		}
		buf.WriteByte('\n')
		_, err := out.Write(buf.Bytes())
		return err
	}

	return renderMemoriaMetricsHuman(out, since, &rep)
}

func parseMemoriaSince(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "+") || strings.HasPrefix(trimmed, "-") {
		return "", fmt.Errorf("invalid --since %q: must be > 0 and <= 30d", raw)
	}
	if strings.HasSuffix(trimmed, "d") {
		daysStr := strings.TrimSuffix(trimmed, "d")
		if daysStr == "" {
			return "", fmt.Errorf("invalid --since %q: must be > 0 and <= 30d", raw)
		}
		for i := 0; i < len(daysStr); i++ {
			if daysStr[i] < '0' || daysStr[i] > '9' {
				return "", fmt.Errorf("invalid --since %q: must be > 0 and <= 30d", raw)
			}
		}
		days, err := strconv.Atoi(daysStr)
		if err != nil || days <= 0 || days > maxMemoriaSinceDays {
			return "", fmt.Errorf("invalid --since %q: must be > 0 and <= 30d", raw)
		}
		return trimmed, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid --since %q: %w", raw, err)
	}
	if d <= 0 || d > maxMemoriaSinceWindow {
		return "", fmt.Errorf("invalid --since %q: must be > 0 and <= 30d", raw)
	}
	return trimmed, nil
}

func fetchMemoriaMetrics(ctx context.Context, deps memoriaDeps, since string) ([]byte, memoriaMetricsReport, error) {
	if deps.loadRuntime == nil || deps.newHTTPClient == nil {
		return nil, memoriaMetricsReport{}, errors.New("metrics history unavailable: runtime client not configured")
	}
	rt, err := deps.loadRuntime()
	if err != nil {
		return nil, memoriaMetricsReport{}, fmt.Errorf("metrics history unavailable: running dag-runner required (never autostarted): %w", err)
	}
	if rt == nil || rt.Port <= 0 || strings.TrimSpace(rt.Token) == "" {
		return nil, memoriaMetricsReport{}, errors.New("metrics history unavailable: running dag-runner runtime info incomplete")
	}

	endpoint := fmt.Sprintf("http://127.0.0.1:%d/api/memoria/metrics?since=%s", rt.Port, url.QueryEscape(since))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, memoriaMetricsReport{}, err
	}
	req.Header.Set("X-Sidecar-Token", rt.Token)
	req.Header.Set("Accept", "application/json")

	client := deps.newHTTPClient()
	if client == nil {
		return nil, memoriaMetricsReport{}, errors.New("metrics history unavailable: nil HTTP client")
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, memoriaMetricsReport{}, fmt.Errorf("metrics history unavailable: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxMemoriaResponseBytes+1))
	if err != nil {
		return nil, memoriaMetricsReport{}, fmt.Errorf("read metrics response: %w", err)
	}
	if len(raw) > maxMemoriaResponseBytes {
		return nil, memoriaMetricsReport{}, errors.New("metrics response exceeds max size")
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		msg := extractMemoriaError(raw)
		if msg != "" && msg != "metrics history unavailable" {
			return nil, memoriaMetricsReport{}, fmt.Errorf("metrics history unavailable: %s", msg)
		}
		return nil, memoriaMetricsReport{}, errors.New("metrics history unavailable")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := extractMemoriaError(raw)
		if msg == "" {
			msg = strings.TrimSpace(string(raw))
		}
		return nil, memoriaMetricsReport{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, msg)
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, memoriaMetricsReport{}, errors.New("invalid metrics response JSON: expected object")
	}
	var rep memoriaMetricsReport
	if err := json.Unmarshal(trimmed, &rep); err != nil {
		return nil, memoriaMetricsReport{}, fmt.Errorf("invalid metrics response JSON: %w", err)
	}
	return trimmed, rep, nil
}

func extractMemoriaError(raw []byte) string {
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(raw, &payload); err == nil {
		return strings.TrimSpace(payload.Error)
	}
	return ""
}

func hasMemoriaObservations(rep *memoriaMetricsReport) bool {
	if rep == nil {
		return false
	}
	return rep.CoveredMS > 0 ||
		rep.Roots > 0 ||
		len(rep.Values.Counters) > 0 ||
		len(rep.Values.Gauges) > 0 ||
		len(rep.Values.Histograms) > 0
}

func renderMemoriaMetricsHuman(out io.Writer, since string, rep *memoriaMetricsReport) error {
	source := strings.TrimSpace(rep.Source)
	if source == "" {
		source = "unavailable"
	}
	rootSource := strings.TrimSpace(rep.RootSource)
	if rootSource == "" {
		rootSource = "unavailable"
	}

	if !hasMemoriaObservations(rep) {
		reason := "no observations in window"
		if rep.Health.Stopped {
			reason = "writer stopped"
		} else if !rep.Health.Readable {
			reason = "ledger unreadable"
		}
		_, err := fmt.Fprintf(
			out,
			"Metrics history: unavailable (%s)\nsource=%s root_source=%s window=%s\ngaps=%d incomplete_boots=%d\nhealth: %s\n",
			reason, source, rootSource, since, rep.Gaps, rep.IncompleteBoots, formatMemoriaHealth(rep.Health),
		)
		return err
	}

	rangeStr := "unavailable"
	if rep.StartMS > 0 && rep.EndMS > 0 {
		rangeStr = fmt.Sprintf("%s..%s",
			time.UnixMilli(rep.StartMS).UTC().Format(time.RFC3339),
			time.UnixMilli(rep.EndMS).UTC().Format(time.RFC3339),
		)
	}
	covered := (time.Duration(rep.CoveredMS) * time.Millisecond).String()

	var b strings.Builder
	fmt.Fprintf(&b, "Metrics history\n")
	fmt.Fprintf(&b, "source=%s root_source=%s window=%s\n", source, rootSource, since)
	fmt.Fprintf(&b, "range=%s covered=%s\n", rangeStr, covered)
	fmt.Fprintf(&b, "gaps=%d incomplete_boots=%d\n", rep.Gaps, rep.IncompleteBoots)

	calls := rep.Values.Counters["mcp_calls"]
	errs := rep.Values.Counters["mcp_errors"]
	if calls > 0 {
		rate := (float64(errs) / float64(calls)) * 100
		if rep.MCPErrorRate != nil {
			rate = *rep.MCPErrorRate * 100
		}
		fmt.Fprintf(&b, "mcp_error_rate: %.2f%% (%d/%d calls)\n", rate, errs, calls)
	} else {
		fmt.Fprintf(&b, "mcp_error_rate: unavailable (0/0 calls)\n")
	}

	if len(rep.Values.Counters) > 0 {
		fmt.Fprintf(&b, "counters:\n")
		for _, k := range sortedMapKeys(rep.Values.Counters) {
			fmt.Fprintf(&b, "  %s: %d\n", k, rep.Values.Counters[k])
		}
	}

	if len(rep.Values.Gauges) > 0 {
		fmt.Fprintf(&b, "gauges:\n")
		for _, k := range sortedMapKeys(rep.Values.Gauges) {
			fmt.Fprintf(&b, "  %s: %d\n", k, rep.Values.Gauges[k])
		}
	}

	if len(rep.Values.Histograms) > 0 {
		fmt.Fprintf(&b, "histograms:\n")
		for _, k := range sortedMapKeys(rep.Values.Histograms) {
			buckets := rep.Values.Histograms[k]
			total, ok := m.HistogramCount(buckets)
			if !ok || total == 0 {
				fmt.Fprintf(&b, "  %s: p95=unavailable (n=0)\n", k)
				continue
			}
			p95 := strings.TrimSpace(rep.P95Buckets[k])
			if p95 == "" {
				p95 = "unavailable"
			}
			fmt.Fprintf(&b, "  %s: p95=%s (n=%d)\n", k, p95, total)
		}
	}

	fmt.Fprintf(&b, "roots: roots=%d tasks=%d accepted=%d elapsed=[%d, %d, %d, unknown=%d] rework=[0:%d, 1:%d, 2+:%d, unknown:%d]\n",
		rep.Roots, rep.Tasks, rep.Accepted,
		rep.Elapsed[0], rep.Elapsed[1], rep.Elapsed[2], rep.Elapsed[3],
		rep.Rework[0], rep.Rework[1], rep.Rework[2], rep.Rework[3],
	)
	fmt.Fprintf(&b, "health: %s\n", formatMemoriaHealth(rep.Health))

	_, err := io.WriteString(out, b.String())
	return err
}

func formatMemoriaHealth(h memoriaMetricsHealth) string {
	lastCommit := "unavailable"
	if h.LastCommitMS > 0 {
		lastCommit = fmt.Sprintf("%s (age=%dms)", time.UnixMilli(h.LastCommitMS).UTC().Format(time.RFC3339), h.AgeMS)
	}
	earliest := "unavailable"
	if h.EarliestMS > 0 {
		earliest = time.UnixMilli(h.EarliestMS).UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf("readable=%t stopped=%t checkpoints_stopped=%t earliest=%s last_commit=%s bytes=%d write_failures=%d conflicts=%d deferred=%d",
		h.Readable, h.Stopped, h.CheckpointsStopped, earliest, lastCommit, h.Bytes, h.Failures, h.Conflicts, h.Deferred)
}

func sortedMapKeys[V any](vals map[string]V) []string {
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
