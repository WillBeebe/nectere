package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
	"github.com/WillBeebe/nexum/v3/nex"
)

func sha256HexString(domain, v string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(v))
	return hex.EncodeToString(h.Sum(nil))
}

func resourceVectorFromSpec(spec leaseworker.Spec) (contract.ResourceVector, error) {
	if err := spec.Validate(); err != nil {
		return contract.ResourceVector{}, err
	}
	if int64(spec.CPUPercent) > math.MaxInt64/10 {
		return contract.ResourceVector{}, contract.ErrOverflow
	}
	const mib = int64(1 << 20)
	if spec.MemoryBytes > math.MaxInt64-(mib-1) {
		return contract.ResourceVector{}, contract.ErrOverflow
	}
	memMiB := (spec.MemoryBytes + mib - 1) / mib
	var accels []contract.AcceleratorReq
	if len(spec.Accelerators) > 0 {
		accels = make([]contract.AcceleratorReq, len(spec.Accelerators))
		for i, a := range spec.Accelerators {
			accels[i] = contract.AcceleratorReq{
				Model:      a.Model,
				Count:      a.Count,
				MinVRAMMiB: a.MinVRAMMiB,
			}
		}
	}
	vec := contract.ResourceVector{
		CPUMilli:     int64(spec.CPUPercent) * 10,
		MemoryMiB:    memMiB,
		Accelerators: accels,
	}
	if err := vec.Validate(); err != nil {
		return contract.ResourceVector{}, err
	}
	return vec, nil
}

func (m *Manager) resolvePoolClock(owner contract.PoolOwner) (contract.Clock, error) {
	if clk := m.PoolClock(); clk != nil {
		return clk, nil
	}
	if cp, ok := owner.(interface{ Clock() contract.Clock }); ok {
		if clk := cp.Clock(); clk != nil {
			return clk, nil
		}
	}
	return supervisor.NewHostClock()
}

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
			poolGrant    *contract.ComputeGrant
			poolCursor   uint64
			canonExecKey string
			poolClk      contract.Clock
			fabReleased  bool
			fabFence     uint64
		)
		owner := m.PoolOwner()
		if owner != nil {
			var status contract.PoolStatusSnapshot
			var vec contract.ResourceVector
			var profDigest string
			poolClk, err = m.resolvePoolClock(owner)
			if err == nil {
				status, err = owner.Status(ctx)
			}
			if err == nil {
				vec, err = resourceVectorFromSpec(spec)
			}
			if err == nil {
				prof := contract.ResourceProfile{
					ProfileID:       node.LeaseWorker,
					ProfileRevision: 1,
					WorkClass:       contract.WorkClassLeaseWorker,
					Vector:          vec,
					MaxRuntime:      ttl,
					ZeroPriced:      true,
				}
				profDigest, err = prof.CanonicalDigest()
			}
			if err == nil {
				nowUTC := poolClk.NowUTC()
				nowBoot := poolClk.BootElapsed()
				if nowUTC.IsZero() || nowBoot < 0 {
					err = contract.ErrClockJumpDetected
				} else {
					workerID := strings.TrimSpace(attempt.Lease.WorkerID)
					if workerID == "" {
						workerID = "engine"
					}
					goalID := strings.TrimSpace(attempt.Lease.GoalID)
					if goalID == "" {
						goalID = runID
					}
					hardStopUTC := nowUTC.Add(ttl)
					if !attempt.WorkerDeadline.IsZero() && attempt.WorkerDeadline.After(nowUTC) && attempt.WorkerDeadline.Before(hardStopUTC) {
						hardStopUTC = attempt.WorkerDeadline.UTC()
					}
					remDur := hardStopUTC.Sub(nowUTC)
					if remDur <= 0 {
						remDur = ttl
						hardStopUTC = nowUTC.Add(ttl)
					}
					execKey := contract.ExecutionKey{
						Authority: contract.CallerAuthority{
							PoolID:            status.PoolID,
							PoolIncarnation:   status.PoolIncarnation,
							RunnerID:          "engine-" + runID,
							OperatorPrincipal: workerID,
							RootSwarmID:       runID,
							SwarmID:           goalID,
							AuthKind:          contract.AuthTaskLease,
							TaskID:            attempt.Lease.TaskID,
							LeaseID:           attempt.Lease.ProtocolID,
							LeaseGeneration:   attempt.Lease.Generation,
							ProtocolID:        attempt.Lease.ProtocolID,
							WorkerID:          workerID,
							GrantDigest:       grant,
						},
						InvocationID: fmt.Sprintf("lw:%s:%s:%s:g%d", runID, node.ID, attempt.Lease.ProtocolID, attempt.Lease.Generation),
						Attempt:      uint64(index + 1),
					}
					canonExecKey, _ = execKey.CanonicalKey()
					execReq := contract.ExecutionRequest{
						SchemaVersion:        contract.SchemaVersion,
						Key:                  execKey,
						RecipeDigest:         grant,
						InputSnapshotDigest:  grant,
						ProfileID:            node.LeaseWorker,
						ProfileRevision:      1,
						ProfileDigest:        profDigest,
						Vector:               vec,
						MaxRuntime:           ttl,
						LatestStartUTC:       hardStopUTC,
						HardStopUTC:          hardStopUTC,
						BootDeadline:         nowBoot + remDur,
						PermittedScopeDigest: sha256HexString("nectere/permitted-scope/v1", workspace),
						WorkClass:            contract.WorkClassLeaseWorker,
						PriorityBand:         contract.PriorityNormal,
					}
					sub, sErr := owner.Submit(ctx, execReq)
					if sErr != nil {
						err = fmt.Errorf("fabrica reserve: %w", sErr)
					} else if sub.State != contract.ExecHeld || sub.Grant == nil {
						_, _ = owner.Cancel(context.Background(), execKey.Authority, execKey, contract.ReasonWaitingCapacity)
						err = fmt.Errorf("fabrica reserve: capacity unavailable (state=%s reason=%s)", sub.State, sub.Reason)
					} else {
						poolGrant = sub.Grant
						poolCursor = sub.EventCursor
						fabricaResID = sub.Grant.ReservationID
						fabFence = sub.Grant.FenceToken
						runtimeGrant = leaseworker.RuntimeGrant{
							Unit:           sub.Grant.ScopeName,
							VisibleDevices: slices.Clone(sub.Grant.VisibleDevices),
						}
					}
				}
			} else {
				err = fmt.Errorf("fabrica reserve: %w", err)
			}
		}
		releaseFabrica := func(outcomeErr error) error {
			if owner == nil || poolGrant == nil || fabReleased {
				return nil
			}
			fabReleased = true
			termReason := contract.TerminationSucceeded
			disp := contract.ReasonOK
			if ctx.Err() != nil {
				termReason = contract.TerminationCancelled
				disp = contract.ReasonSponsorRevoked
			} else if outcomeErr != nil {
				termReason = contract.TerminationFailed
				disp = contract.ReasonUnknownResult
			}
			nowUTC := time.Now().UTC()
			nowBoot := time.Duration(0)
			if poolClk != nil {
				if t := poolClk.NowUTC(); !t.IsZero() {
					nowUTC = t
				}
				if b := poolClk.BootElapsed(); b >= 0 {
					nowBoot = b
				}
			}
			relCtx, relCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer relCancel()
			rcpt, rErr := owner.CloseHold(relCtx, contract.CloseHoldRequest{
				Caller:            contract.CallerSupervisor,
				Key:               poolGrant.Key,
				OwnerEpoch:        poolGrant.OwnerEpoch,
				ReservationID:     poolGrant.ReservationID,
				FenceToken:        poolGrant.FenceToken,
				TerminationReason: termReason,
				Disposition:       disp,
				Usage:             contract.ObservedResourceUsage{Known: false},
				ScopeEvidence: &contract.ScopeEmptyEvidence{
					ScopeName:          poolGrant.ScopeName,
					BootID:             poolGrant.BootID,
					LaunchGateSealed:   true,
					ScopeEmpty:         true,
					RemainingProcs:     0,
					VerifiedAtUTC:      nowUTC,
					VerifiedAtBoot:     nowBoot,
					VerificationMethod: "engine_lease_worker",
				},
			})
			if rErr == nil {
				raw, mErr := json.Marshal(rcpt)
				if mErr == nil {
					sum := sha256.Sum256(raw)
					fabricaTranscriptDigest = hex.EncodeToString(sum[:])
				} else {
					fabricaTranscriptDigest = sha256HexString("nectere/pool-receipt/v1", rcpt.ReceiptID)
				}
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
				if owner != nil && poolGrant != nil {
					if poolClk != nil {
						if now := poolClk.NowUTC(); !now.IsZero() && now.After(poolGrant.StopByUTC) {
							return errors.New("pool grant stop deadline exceeded")
						}
					}
					if batch, wErr := owner.Watch(ctx, poolGrant.Key.Authority.PoolID, poolCursor); wErr != nil {
						return wErr
					} else {
						poolCursor = batch.NextSeq
						for _, ev := range batch.Events {
							if ev.ExecutionKey == canonExecKey && (ev.State == contract.ExecDraining || ev.State == contract.ExecClosed || ev.State == contract.ExecQuarantined) {
								return fmt.Errorf("pool hold invalidated (%s: %s)", ev.State, ev.Reason)
							}
						}
					}
				}
				return nil
			}
			if observer != nil {
				if err = check(); err == nil {
					observation, captureErr = observer.start(ctx, runID, attempt, spec, fabricaResID, fabFence)
					err = captureErr
					if observation != nil {
						m.recordObservation(runID, node.ID, observation.record)
					}
				}
			}
			if err == nil && owner != nil && poolGrant != nil {
				auth, aErr := owner.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
					Caller:        contract.CallerSupervisor,
					Key:           poolGrant.Key,
					OwnerEpoch:    poolGrant.OwnerEpoch,
					ReservationID: poolGrant.ReservationID,
					FenceToken:    poolGrant.FenceToken,
					ScopeName:     poolGrant.ScopeName,
					BootID:        poolGrant.BootID,
				})
				if aErr != nil {
					err = fmt.Errorf("fabrica authorize start: %w", aErr)
				} else if !auth.Authorized {
					err = fmt.Errorf("fabrica start denied: %s", auth.Reason)
				} else {
					authGrant := auth.Grant
					poolGrant = &authGrant
					runtimeGrant = leaseworker.RuntimeGrant{
						Unit:           authGrant.ScopeName,
						VisibleDevices: slices.Clone(authGrant.VisibleDevices),
					}
					if uErr := owner.ReportScopeState(ctx, contract.ScopeStateUpdate{
						Caller:         contract.CallerSupervisor,
						Key:            poolGrant.Key,
						OwnerEpoch:     poolGrant.OwnerEpoch,
						ReservationID:  poolGrant.ReservationID,
						FenceToken:     poolGrant.FenceToken,
						ScopeName:      poolGrant.ScopeName,
						State:          contract.ExecRunning,
						Reason:         contract.ReasonOK,
						ObservedAtUTC:  poolClk.NowUTC(),
						ObservedAtBoot: poolClk.BootElapsed(),
					}); uErr != nil {
						err = fmt.Errorf("fabrica report running: %w", uErr)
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
			if relErr := releaseFabrica(err); err == nil && relErr != nil {
				err = fmt.Errorf("fabrica release: %w", relErr)
			}
		} else if relErr := releaseFabrica(err); relErr != nil {
			err = errors.Join(err, fmt.Errorf("fabrica release: %w", relErr))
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
	authorityDirs = append(authorityDirs, m.PoolStateDirs()...)
	if owner := m.PoolOwner(); owner != nil {
		if sp, ok := owner.(interface{ PoolStatePaths() []string }); ok {
			authorityDirs = append(authorityDirs, sp.PoolStatePaths()...)
		}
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
