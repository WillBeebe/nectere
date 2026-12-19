// Package recheck connects Vestigium's dependency graph to Nectere pipelines.
package recheck

import (
	"context"
	"time"
)

// Binding is supplied by the operator, never by the evidence graph.
type Binding struct {
	PipelineID    string            `json:"pipeline_id,omitempty"`
	PipelinePath  string            `json:"pipeline_path,omitempty"`
	Node          string            `json:"node"`
	Inputs        map[string]string `json:"inputs,omitempty"`
	WorkspaceURIs []string          `json:"workspace_uris,omitempty"`
	TTL           string            `json:"ttl"`
}

type Receipt struct{ RunID, Digest, TaskID, ResultHash string }
type Execute func(context.Context, string, Binding) (Receipt, error)
type Request func(context.Context, string, string, any) ([]byte, error)

type Item struct {
	ClaimID     string   `json:"claim_id"`
	Status      string   `json:"status"` // planned, refreshed, failed, blocked, unbound, superseded
	RunID       string   `json:"run_id,omitempty"`
	Digest      string   `json:"digest,omitempty"`
	TaskID      string   `json:"task_id,omitempty"`
	ResultHash  string   `json:"result_hash,omitempty"`
	BlockedBy   []string `json:"blocked_by,omitempty"`
	Reason      string   `json:"reason,omitempty"`
	NextRetryAt string   `json:"next_retry_at,omitempty"`
}
type Report struct {
	Items []Item `json:"items"`
}

type Clock func() time.Time
