package recheck

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nexum/v3/nex"
)

const maxRunIDLength = 128

var (
	errInvalidBinding     = errors.New("invalid pipeline binding")
	errStartRequestFailed = errors.New("starting run failed")
	errPollRequestFailed  = errors.New("polling run failed")
)

type startRunRequest struct {
	PipelineID    string            `json:"pipeline_id,omitempty"`
	PipelinePath  string            `json:"pipeline_path,omitempty"`
	Inputs        map[string]string `json:"inputs,omitempty"`
	WorkspaceURIs []string          `json:"workspace_uris,omitempty"`
}

type runEnvelope struct {
	Run *runSnapshot `json:"run"`
}

type runSnapshot struct {
	RunID  string                          `json:"run_id"`
	Status string                          `json:"status"`
	Nodes  map[string]*engine.NodeRunState `json:"nodes"`
}

// PipelineExecutor starts one approved run and follows its ID to completion.
// Never retry an ambiguous POST or propagate sidecar error bodies to reports.
func PipelineExecutor(request Request, poll time.Duration) Execute {
	if poll <= 0 {
		poll = 250 * time.Millisecond
	}
	return func(ctx context.Context, _ string, binding Binding) (Receipt, error) {
		if request == nil || ctx == nil {
			return Receipt{}, errors.New("missing request or context")
		}
		if err := ctx.Err(); err != nil {
			return Receipt{}, err
		}
		start, err := buildStartRunRequest(binding)
		if err != nil {
			return Receipt{}, err
		}
		raw, err := request(ctx, http.MethodPost, "/api/runs", start)
		if err != nil {
			return Receipt{}, sanitizeRequestError(ctx, err, errStartRequestFailed)
		}
		var receipt Receipt
		for {
			var env runEnvelope
			if err := json.Unmarshal(raw, &env); err != nil || env.Run == nil || !isValidRunID(env.Run.RunID) {
				return receipt, errors.New("malformed run response")
			}
			run := env.Run
			if receipt.RunID != "" && receipt.RunID != run.RunID {
				return receipt, errors.New("run ID mismatch")
			}
			receipt.RunID = run.RunID
			if err := ctx.Err(); err != nil {
				return receipt, err
			}
			switch run.Status {
			case engine.RunStatusPending, engine.RunStatusRunning, engine.RunStatusCancelling:
			case engine.RunStatusCompleted:
				node := run.Nodes[binding.Node]
				if err := verifyNode(binding.Node, node); err != nil {
					return receipt, err
				}
				receipt.Digest = node.HandoffDigest
				receipt.TaskID = node.Finalized.TaskID
				receipt.ResultHash = nex.Hash(node.Finalized.Result)
				return receipt, nil
			case engine.RunStatusFailed, engine.RunStatusCancelled:
				return receipt, errors.New("run failed or cancelled")
			default:
				return receipt, errors.New("unknown run status")
			}
			select {
			case <-ctx.Done():
				return receipt, ctx.Err()
			case <-time.After(poll):
			}
			if err := ctx.Err(); err != nil {
				return receipt, err
			}
			raw, err = request(ctx, http.MethodGet, "/api/runs/"+url.PathEscape(receipt.RunID), nil)
			if err != nil {
				return receipt, sanitizeRequestError(ctx, err, errPollRequestFailed)
			}
		}
	}
}

// ValidateTarget checks the same routing fields for offline plans and live requests.
func (binding Binding) ValidateTarget() error {
	hasID := binding.PipelineID != ""
	hasPath := binding.PipelinePath != ""
	if hasID == hasPath {
		return errInvalidBinding
	}
	if hasID && !isValidTokenField(binding.PipelineID) {
		return errInvalidBinding
	}
	if hasPath && !isValidTokenField(binding.PipelinePath) {
		return errInvalidBinding
	}
	if !isValidTokenField(binding.Node) {
		return errInvalidBinding
	}

	return nil
}

func buildStartRunRequest(binding Binding) (startRunRequest, error) {
	if err := binding.ValidateTarget(); err != nil {
		return startRunRequest{}, err
	}
	req := startRunRequest{
		PipelineID:   binding.PipelineID,
		PipelinePath: binding.PipelinePath,
	}
	if len(binding.Inputs) > 0 {
		req.Inputs = maps.Clone(binding.Inputs)
	}
	if len(binding.WorkspaceURIs) > 0 {
		req.WorkspaceURIs = slices.Clone(binding.WorkspaceURIs)
	}
	return req, nil
}

func sanitizeRequestError(ctx context.Context, err error, fallback error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return fallback
	}
}

func isValidTokenField(s string) bool {
	if s == "" || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func isValidRunID(id string) bool {
	if id == "" || len(id) > maxRunIDLength || strings.Contains(id, "..") {
		return false
	}
	for i := 0; i < len(id); i++ {
		ch := id[i]
		isAlphaNum := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
		isPunct := ch == '-' || ch == '_' || ch == '.'
		if i == 0 && !isAlphaNum {
			return false
		}
		if !isAlphaNum && !isPunct {
			return false
		}
	}
	return true
}
