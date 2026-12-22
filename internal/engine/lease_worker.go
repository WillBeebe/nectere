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

	"github.com/WillBeebe/nectere/v2/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) runLeaseWorkerNode(ctx context.Context, runID string, node schema.NodeSpec,
	workspaceURIs []string, ledger *nexumledger.RunLedger, goal, acceptance string,
	deps []nexumledger.PinnedDep, gateDeps []nex.TaskGateDependency, inputs []nex.NamedArtifact) (runErr error) {
	var final *nexumledger.FinalizedNode
	var output, assessment, fabricaResID, fabricaTranscriptDigest string
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		st := m.runs[runID]
		ns := st.Nodes[node.ID]
		now := time.Now().UTC()
		ns.FinishedAt = &now
		st.UpdatedAt = now
		if fabricaResID != "" {
			ns.FabricaReservationID = fabricaResID
		}
		if fabricaTranscriptDigest != "" {
			ns.FabricaTranscriptDigest = fabricaTranscriptDigest
		}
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
	observer, err := m.observerConfig(spec)
	if err != nil {
		return err
	}
	if observer != nil {
		release, err := m.holdObservedWorkspace(workspace)
		if err != nil {
			return err
		}
		defer release()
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
		// A new claim supersedes the previous lease even if admission fails.
		fabricaResID, fabricaTranscriptDigest = "", ""
		var (
			runtimeGrant leaseworker.RuntimeGrant
			fabGrant     *fabricaadmit.Grant
			leaseRef     fabricaadmit.LeaseRef
			fabReleased  bool
		)
		admitter := m.FabricaAdmitter()
		if admitter != nil {
			leaseRef = fabricaadmit.LeaseRef{
				GoalID:      attempt.Lease.GoalID,
				TaskID:      attempt.Lease.TaskID,
				ProtocolID:  attempt.Lease.ProtocolID,
				Generation:  attempt.Lease.Generation,
				WorkerID:    attempt.Lease.WorkerID,
				GrantDigest: grant,
			}
			fg, fErr := admitter.Reserve(fabricaadmit.ReserveInput{
				Owner:        runID,
				Profile:      node.LeaseWorker,
				RunID:        runID,
				NodeID:       node.ID,
				Lease:        leaseRef,
				Spec:         &spec,
				TTL:          ttl,
				AllocateUnit: true,
			})
			if fErr != nil {
				err = fmt.Errorf("fabrica reserve: %w", fErr)
			} else {
				fabGrant = &fg
				runtimeGrant = fg.RuntimeGrant
				fabricaResID = fg.Reservation.ID
			}
		}
		releaseFabrica := func() error {
			if admitter == nil || fabGrant == nil || fabReleased {
				return nil
			}
			fabReleased = true
			tr, rErr := admitter.Release(fabGrant.Reservation.ID, fabGrant.Reservation.FenceToken, leaseRef)
			if rErr == nil {
				fabricaTranscriptDigest = tr.Digest
			}
			return rErr
		}
		m.mu.Lock()
		st := m.runs[runID]
		ns := st.Nodes[node.ID]
		ns.Attempts = index + 1
		ns.NexumTaskID = attempt.Task.ID()
		ns.NexumProtocolID = attempt.Lease.ProtocolID
		ns.WorkerGrantDigest = grant
		ns.FabricaReservationID = fabricaResID
		ns.FabricaTranscriptDigest = ""
		st.NexumPlanHead = ledger.PlanHead()
		st.UpdatedAt = time.Now().UTC()
		m.persistLocked(st)
		m.mu.Unlock()

		var observation *workerObserver
		var captureErr error
		if err == nil {
			check := func() error {
				if observation != nil {
					select {
					case <-observation.done:
						return errors.New("Conspectus observer exited before worker completion")
					default:
					}
				}
				if lErr := ledger.CheckWorkerLease(attempt, grant); lErr != nil {
					return lErr
				}
				if admitter != nil && fabGrant != nil {
					return admitter.Check(fabGrant.Reservation.ID, fabGrant.Reservation.FenceToken, leaseRef)
				}
				return nil
			}
			if observer != nil {
				if err = check(); err == nil {
					observation, captureErr = observer.start(ctx, runID, attempt, spec, fabGrant)
					err = captureErr
					if observation != nil {
						m.recordObservation(runID, node.ID, observation.record)
					}
				}
			}
			if err == nil {
				output, err = m.executeLeaseWorkerWithGrant(ctx, spec, workspace, attempt.WorkerDeadline, runtimeGrant, check)
			}
			if err == nil && !utf8.ValidString(output) {
				err = errors.New("worker text output must be valid UTF-8")
			}
			if observation != nil {
				if err == nil {
					err = check()
				}
				event := "complete"
				if ctx.Err() != nil {
					event = "cancelled"
				} else if err != nil {
					event = "failed"
				}
				captureErr = observation.finish(event)
				if captureErr != nil {
					err = errors.Join(err, captureErr)
				} else {
					m.recordObservation(runID, node.ID, observation.record)
				}
			}
			if relErr := releaseFabrica(); err == nil && relErr != nil {
				err = fmt.Errorf("fabrica release: %w", relErr)
			}
		}
		if err == nil {
			assessment = "Worker exited successfully within the configured grant"
			if observation != nil {
				assessment = observation.record.assessment()
			}
			final, err = ledger.CompleteWorkerAttempt(ctx, attempt, grant, nex.TaskAccepted, output, assessment, inputs)
			if err == nil {
				return nil
			}
		}
		// A failed or cancelled process cannot publish its stdout. Record an
		// empty rejected return before allowing the next generation to claim.
		output = ""
		assessment = err.Error()
		if observation != nil && captureErr == nil {
			assessment = observation.record.assessment() + " " + assessment
		}
		rejected, closeErr := ledger.CompleteAttempt(attempt, nex.TaskRejected, "", assessment, inputs)
		if closeErr != nil {
			return errors.Join(err, fmt.Errorf("reject failed worker attempt: %w", closeErr))
		}
		if captureErr != nil || index >= node.MaxRetries || ctx.Err() != nil {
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
	authorityDirs := []string{m.dataDir, strings.TrimSpace(os.Getenv("PLUGIN_DATA"))}
	if a := m.FabricaAdmitter(); a != nil {
		authorityDirs = append(authorityDirs, filepath.Dir(a.StatePath()), a.InventoryPath())
	}
	for _, authorityDir := range authorityDirs {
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
	return m.executeLeaseWorkerWithGrant(ctx, spec, workspace, deadline, leaseworker.RuntimeGrant{}, checkLease)
}

func (m *Manager) executeLeaseWorkerWithGrant(ctx context.Context, spec leaseworker.Spec, workspace string, deadline time.Time, grant leaseworker.RuntimeGrant, checkLease func() error) (string, error) {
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
	var output string
	var err error
	switch {
	case m.runWorkerWithGrant != nil:
		output, err = m.runWorkerWithGrant(workCtx, spec, workspace, deadline, grant)
	case m.runWorker != nil:
		output, err = m.runWorker(workCtx, spec, workspace, deadline)
	default:
		output, err = leaseworker.RunWithGrant(workCtx, spec, workspace, deadline, grant)
	}
	cause := context.Cause(workCtx)
	stop(nil)
	<-done
	if cause != nil {
		return "", cause
	}
	return output, err
}
