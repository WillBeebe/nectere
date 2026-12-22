package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func cmdSwarmQuota(args []string, out io.Writer) error {
	const usage = "usage: dag-ctl swarm quota <swarm_id> [--json] [--since earlier.json]"
	if len(args) == 0 || args[0] == "" {
		return errors.New(usage)
	}
	fs := flag.NewFlagSet("swarm quota", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "write a quota snapshot suitable for --since")
	since := fs.String("since", "", "earlier snapshot from the same swarm and harness")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New(usage)
	}
	rt, err := loadRuntime()
	if err != nil {
		return err
	}
	report, err := readSwarmQuota(rt, args[0])
	if err != nil {
		return err
	}
	if *since != "" {
		raw, err := os.ReadFile(*since)
		if err != nil {
			return err
		}
		var previous swarm.QuotaReport
		if err := json.Unmarshal(raw, &previous); err != nil {
			return fmt.Errorf("invalid quota snapshot: %w", err)
		}
		if err := report.Compare(previous); err != nil {
			return err
		}
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(report)
	}
	_, err = fmt.Fprintln(out, report.Summary())
	return err
}

// Pin one local runtime for both calls. An explicit swarm ID has to resolve
// on that sidecar before its model catalog can be used.
func readSwarmQuota(rt *mcp.RuntimeInfo, id string) (swarm.QuotaReport, error) {
	var empty swarm.QuotaReport
	client := &http.Client{Transport: dagHTTPTransport, Timeout: dagHTTPClient.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	call := func(name string, args map[string]any, into any) error {
		raw, err := sidecarRequest(context.Background(), client, rt, http.MethodPost, "/api/mcp/call", map[string]any{"name": name, "arguments": args})
		if err != nil {
			return errors.New("quota request to local Nectere sidecar failed")
		}
		var res struct {
			IsError bool            `json:"isError"`
			Data    json.RawMessage `json:"structuredContent"`
		}
		if json.Unmarshal(raw, &res) != nil || res.IsError || json.Unmarshal(res.Data, into) != nil {
			return fmt.Errorf("%s unavailable on this sidecar", name)
		}
		return nil
	}
	var status struct {
		Swarm  *swarm.SwarmSnapshot `json:"swarm"`
		Quota  *swarm.QuotaReport   `json:"quota"`
		Tokens uint64               `json:"total_tokens"`
	}
	if err := call("nex_swarm_status", map[string]any{"swarm_id": id, "include_quota": true}, &status); err != nil {
		return empty, err
	}
	if status.Swarm == nil || status.Swarm.SwarmID != id {
		return empty, errors.New("swarm unavailable on this sidecar")
	}
	if status.Quota != nil {
		if status.Quota.SwarmID != id {
			return empty, errors.New("quota report belongs to another swarm")
		}
		return *status.Quota, nil
	}
	// Older sidecars return ordinary status without the optional report.
	// Read the raw catalog so virtual scheduling hints remain distinguishable.
	var result struct {
		Models []lsclient.ModelInfo `json:"models"`
	}
	if err := call("nex_worker_manage", map[string]any{"action": "models", "swarm_id": id}, &result); err != nil {
		result.Models = nil
	}
	report := swarm.BuildQuotaReport(status.Swarm, rt.Host, result.Models, status.Tokens, time.Now())
	if raw, err := sidecarRequest(context.Background(), client, rt, http.MethodGet, "/api/swarms/"+url.PathEscape(id)+"/usage", nil); err == nil {
		var usage swarm.UsageReport
		if json.Unmarshal(raw, &usage) == nil {
			report.IncludeUsage(usage)
		}
	}
	return report, nil
}
