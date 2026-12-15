package mcp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	computeUnconfiguredMsg   = "compute exchange is not configured; set NECTERE_COMPUTE_CONFIG"
	computeDefaultMaxWaitSec = 60
	computeHardMaxWaitSec    = 300
)

// ComputeRequest captures a validated local nex_compute dispatch request.
// Implementations MUST communicate strictly over the private compute.sock
// and never open provider.sqlite or load compute private keys.
type ComputeRequest struct {
	ConfigPath string
	Action     string
	Peer       string
	Profile    string
	RequestID  string
	Fence      int64
	Job        map[string]any
	OutDir     string
	MaxWait    time.Duration
}

// ComputeResponse holds the structured payload and summary for nex_compute.
type ComputeResponse struct {
	Data    any
	Summary string
}

// ComputeClient executes validated local nex_compute requests via compute.sock.
type ComputeClient interface {
	ExecuteCompute(ctx context.Context, req ComputeRequest) (ComputeResponse, error)
}

func (e *Executor) dispatchCompute(ctx context.Context, args map[string]any) (any, string, error) {
	cfgPath := strings.TrimSpace(e.ComputeConfigPath)
	if cfgPath == "" {
		return nil, "", errors.New(computeUnconfiguredMsg)
	}

	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	if action == "" {
		return nil, "", errors.New("action is required for nex_compute")
	}

	maxWaitSec, err := parseComputeMaxWaitSec(args)
	if err != nil {
		return nil, "", err
	}

	req := ComputeRequest{
		ConfigPath: cfgPath,
		Action:     action,
		Peer:       strings.TrimSpace(strArg(args, "peer")),
		Profile:    strings.TrimSpace(strArg(args, "profile")),
		RequestID:  strings.TrimSpace(strArg(args, "request_id")),
		OutDir:     strings.TrimSpace(strArg(args, "out_dir")),
		MaxWait:    time.Duration(maxWaitSec) * time.Second,
	}
	if req.OutDir != "" && action != "fetch" && action != "run" {
		return nil, "", errors.New("out_dir is only supported for action=fetch and action=run")
	}

	switch action {
	case "paired", "availability", "profiles", "balances", "offer", "run":
	case "reserve":
		rawJob, ok := args["job"]
		if !ok || rawJob == nil {
			return nil, "", errors.New("job is required for action=reserve")
		}
		jobMap, ok := rawJob.(map[string]any)
		if !ok {
			return nil, "", errors.New("job must be an object for action=reserve")
		}
		req.Job = jobMap
	case "start":
		if req.RequestID == "" {
			return nil, "", errors.New("request_id is required for action=start")
		}
		fence := intArg(args, "fence")
		if fence <= 0 {
			return nil, "", errors.New("fence must be positive for action=start")
		}
		req.Fence = int64(fence)
	case "status", "release", "report":
		if req.RequestID == "" {
			return nil, "", fmt.Errorf("request_id is required for action=%s", action)
		}
	case "fetch":
		if req.RequestID == "" {
			return nil, "", errors.New("request_id is required for action=fetch")
		}
		if req.OutDir == "" {
			return nil, "", errors.New("out_dir is required for action=fetch")
		}
	default:
		return nil, "", fmt.Errorf("unsupported nex_compute action %q", action)
	}

	if e.ComputeClient == nil {
		return nil, "", errors.New(computeUnconfiguredMsg)
	}
	res, err := e.ComputeClient.ExecuteCompute(ctx, req)
	if err != nil {
		return res.Data, "", err
	}
	summary := strings.TrimSpace(res.Summary)
	if summary == "" {
		summary = fmt.Sprintf("nex_compute `%s` ok", action)
	}
	return res.Data, summary, nil
}

func parseComputeMaxWaitSec(args map[string]any) (int, error) {
	raw, exists := args["max_wait_sec"]
	if !exists || raw == nil {
		return computeDefaultMaxWaitSec, nil
	}
	v := intArg(args, "max_wait_sec")
	if v <= 0 || v > computeHardMaxWaitSec {
		return 0, fmt.Errorf("max_wait_sec must be between 1 and %d", computeHardMaxWaitSec)
	}
	return v, nil
}
