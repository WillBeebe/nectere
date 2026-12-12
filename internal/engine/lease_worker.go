package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/leaseworker"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) runLeaseWorkerNode(ctx context.Context, runID string, node schema.NodeSpec,
	workspaceURIs []string, ledger *nexumledger.RunLedger, goal, acceptance string,
	deps []nexumledger.PinnedDep, gateDeps []nex.TaskGateDependency, inputs []nex.NamedArtifact) (runErr error) {
	var final *nexumledger.FinalizedNode
	var output, assessment string
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		st := m.runs[runID]
		ns := st.Nodes[node.ID]
		now := time.Now().UTC()
		ns.FinishedAt = &now
		st.UpdatedAt = now
		if runErr == nil {
			ns.Status = NodeStatusCompleted
		} else {
			ns.Status = NodeStatusFailed
			if ctx.Err() != nil {
				ns.Status = NodeStatusCancelled
			}
			ns.Error = runErr.Error()
		}
		if final != nil {
			ns.Finalized = final
			ns.NexumHead = final.Head
			ns.HandoffDigest = final.Digest
			ns.Outcome = string(final.Outcome)
			ns.Output = output
			ns.Assessment = assessment
		}
		m.persistLocked(st)
	}()

	spec, workspace, err := m.resolveWorker(node.LeaseWorker, workspaceURIs)
	if err != nil {
		return fmt.Errorf("resolve lease_worker %q: %w", node.LeaseWorker, err)
	}
	grant := spec.Digest(workspace)
	ttl := time.Duration(min(spec.TimeoutSeconds, node.TimeoutSeconds)) * time.Second
	for index := 0; ; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		attempt, err := ledger.RegisterAndClaimWorkerTask(node.ID, goal, acceptance, deps, gateDeps, uint64(index), grant, ttl)
		if err != nil {
			return err
		}
		m.mu.Lock()
		st := m.runs[runID]
		ns := st.Nodes[node.ID]
		ns.Attempts = index + 1
		ns.NexumTaskID = attempt.Task.ID()
		ns.NexumProtocolID = attempt.Lease.ProtocolID
		ns.WorkerGrantDigest = grant
		st.NexumPlanHead = ledger.PlanHead()
		st.UpdatedAt = time.Now().UTC()
		m.persistLocked(st)
		m.mu.Unlock()

		output, err = m.executeLeaseWorker(ctx, spec, workspace, attempt.WorkerDeadline, func() error {
			return ledger.CheckWorkerLease(attempt, grant)
		})
		if err == nil && !utf8.ValidString(output) {
			err = errors.New("worker text output must be valid UTF-8")
		}
		if err == nil {
			assessment = "Worker exited successfully within the configured grant"
			final, err = ledger.CompleteWorkerAttempt(ctx, attempt, grant, nex.TaskAccepted, output, assessment, inputs)
			if err == nil {
				return nil
			}
		}
		// A failed or cancelled process cannot publish its stdout. Record an
		// empty rejected return before allowing the next generation to claim.
		output = ""
		assessment = err.Error()
		rejected, closeErr := ledger.CompleteAttempt(attempt, nex.TaskRejected, "", assessment, inputs)
		if closeErr != nil {
			return errors.Join(err, fmt.Errorf("reject failed worker attempt: %w", closeErr))
		}
		if index >= node.MaxRetries || ctx.Err() != nil {
			final = rejected
			return err
		}
	}
}

func (m *Manager) resolveWorker(profile string, workspaceURIs []string) (leaseworker.Spec, string, error) {
	spec, workspace, err := leaseworker.Resolve(profile, workspaceURIs)
	if err != nil {
		return leaseworker.Spec{}, "", err
	}
	for _, authorityDir := range []string{m.dataDir, strings.TrimSpace(os.Getenv("PLUGIN_DATA"))} {
		if authorityDir == "" {
			continue
		}
		dataDir, err := filepath.Abs(authorityDir)
		if err == nil {
			dataDir, err = filepath.EvalSymlinks(dataDir)
		}
		if err != nil {
			return leaseworker.Spec{}, "", fmt.Errorf("resolve Nectere data directory: %w", err)
		}
		sep := string(filepath.Separator)
		workspacePrefix := strings.TrimSuffix(workspace, sep) + sep
		dataPrefix := strings.TrimSuffix(dataDir, sep) + sep
		if strings.HasPrefix(workspacePrefix, dataPrefix) || strings.HasPrefix(dataPrefix, workspacePrefix) {
			return leaseworker.Spec{}, "", errors.New("worker workspace and Nectere data directory must be disjoint")
		}
	}
	return spec, workspace, nil
}

func (m *Manager) executeLeaseWorker(ctx context.Context, spec leaseworker.Spec, workspace string, deadline time.Time, checkLease func() error) (string, error) {
	if err := checkLease(); err != nil {
		return "", err
	}
	deadlineCtx, cancelDeadline := context.WithDeadline(ctx, deadline)
	defer cancelDeadline()
	workCtx, stop := context.WithCancelCause(deadlineCtx)
	if err := workCtx.Err(); err != nil {
		stop(err)
		return "", err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(min(m.pollInterval, 250*time.Millisecond))
		defer ticker.Stop()
		for {
			select {
			case <-workCtx.Done():
				return
			case <-ticker.C:
				if err := checkLease(); err != nil {
					stop(err)
					return
				}
			}
		}
	}()
	output, err := m.runWorker(workCtx, spec, workspace, deadline)
	cause := context.Cause(workCtx)
	stop(nil)
	<-done
	if cause != nil {
		return "", cause
	}
	return output, err
}
