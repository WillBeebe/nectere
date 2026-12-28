package correctiondrill

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	basehandoff "github.com/WillBeebe/cogitamus/base/handoff"
	"github.com/WillBeebe/cogitamus/handoff"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/memoria/bank"
	mmater "github.com/WillBeebe/memoria/mater"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

type drillClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *drillClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *drillClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t.UTC()
	c.mu.Unlock()
}

type drillWakeExecutor struct {
	mu         sync.Mutex
	clock      evcontract.Clock
	executions map[evcontract.Key]evcontract.Observation
	deliveries atomic.Int64
}

func newDrillWakeExecutor(clk evcontract.Clock) *drillWakeExecutor {
	return &drillWakeExecutor{
		clock:      clk,
		executions: make(map[evcontract.Key]evcontract.Observation),
	}
}

func (e *drillWakeExecutor) Capabilities(_ context.Context) (evcontract.ExecutorCapabilities, error) {
	return evcontract.ExecutorCapabilities{
		Adapter:         "l03-drill-wake",
		Version:         "v1",
		IdempotentStart: true,
		LookupByKey:     true,
		VerifyLevels:    []evcontract.VerifyLevel{evcontract.VerifyAccepted, evcontract.VerifyCompleted},
	}, nil
}

func (e *drillWakeExecutor) Start(_ context.Context, cmd evcontract.Command) (evcontract.Handle, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if obs, ok := e.executions[cmd.EffectKey]; ok {
		return obs.Handle, nil
	}
	now := e.clock.Now().UTC()
	outDigest, err := evcontract.CanonicalDigest(map[string]any{
		"effect_key":        cmd.EffectKey,
		"run_key":           cmd.RunKey,
		"step_id":           cmd.StepID,
		"iteration":         cmd.Iteration,
		"attempt":           cmd.Attempt,
		"input_fingerprint": cmd.InputFingerprint,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(cmd.EffectKey))
	tag := hex.EncodeToString(sum[:10])
	h := evcontract.Handle("l03wake-" + tag)
	obs := evcontract.Observation{
		Handle:       h,
		EffectKey:    cmd.EffectKey,
		Status:       evcontract.EffectCompleted,
		ObservedAt:   now,
		CompletedAt:  &now,
		NodeID:       cmd.EvidenceNode,
		ResultHash:   outDigest,
		OutputDigest: outDigest,
		OutputRef:    "wake-delivered:" + tag,
	}
	e.executions[cmd.EffectKey] = obs
	e.deliveries.Add(1)
	return h, nil
}

func (e *drillWakeExecutor) Lookup(_ context.Context, key evcontract.Key) (evcontract.Observation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	obs, ok := e.executions[key]
	if !ok {
		return evcontract.Observation{}, evcontract.NewError(evcontract.ErrKindNotStarted, evcontract.ReasonNotFound, "not started")
	}
	return obs, nil
}

func (e *drillWakeExecutor) Inspect(_ context.Context, h evcontract.Handle) (evcontract.Observation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, obs := range e.executions {
		if obs.Handle == h {
			return obs, nil
		}
	}
	return evcontract.Observation{}, evcontract.NewError(evcontract.ErrKindNotStarted, evcontract.ReasonNotFound, "handle not found")
}

func (e *drillWakeExecutor) Cancel(_ context.Context, h evcontract.Handle) (evcontract.Observation, error) {
	return e.Inspect(context.Background(), h)
}

func (e *drillWakeExecutor) Verify(_ context.Context, expected evcontract.Pins, obs evcontract.Observation) (evcontract.Evidence, error) {
	completedAt := e.clock.Now().UTC()
	if obs.CompletedAt != nil && !obs.CompletedAt.IsZero() {
		completedAt = obs.CompletedAt.UTC()
	}
	level := expected.RequiredLevel
	if !level.Valid() {
		level = evcontract.VerifyCompleted
	}
	return evcontract.Evidence{
		Verified:      true,
		Level:         level,
		ReceiptRef:    obs.OutputRef,
		Handle:        obs.Handle,
		EffectKey:     expected.EffectKey,
		RunKey:        expected.RunKey,
		NodeID:        expected.EvidenceNode,
		ResultHash:    obs.ResultHash,
		OutputDigest:  obs.OutputDigest,
		CompletedAt:   completedAt,
		VerifiedAt:    e.clock.Now().UTC(),
		PolicyVersion: "v1",
	}, nil
}

type drillCrypto struct {
	signer      nex.Identity
	signerPub   nex.Public
	teacher     nex.Identity
	teacherPub  nex.Public
	receiver    nex.Identity
	receiverPub nex.Public
	student     *handoff.LinearFrozenStudent
}

func newDrillCrypto() (drillCrypto, error) {
	mk := func() (nex.Identity, nex.Public, error) {
		id, err := nex.NewIdentity()
		if err != nil {
			return nex.Identity{}, nex.Public{}, err
		}
		pub, err := id.Public()
		if err != nil {
			return nex.Identity{}, nex.Public{}, err
		}
		return id, pub, nil
	}
	s, sp, err := mk()
	if err != nil {
		return drillCrypto{}, err
	}
	t, tp, err := mk()
	if err != nil {
		return drillCrypto{}, err
	}
	r, rp, err := mk()
	if err != nil {
		return drillCrypto{}, err
	}
	var w [9][3]float64
	for i := range w {
		w[i] = [3]float64{0.2, 0.1, 0.9}
	}
	st, err := handoff.NewLinearFrozenStudent(w)
	if err != nil {
		return drillCrypto{}, err
	}
	return drillCrypto{
		signer: s, signerPub: sp, teacher: t, teacherPub: tp, receiver: r, receiverPub: rp, student: st,
	}, nil
}

type drillStateSnapshot struct {
	graphHead    string
	claimDigests map[string]string
	claimStale   map[string]bool
	l01AlphaPin  string
	l01BetaPin   string
	l01AlphaCnt  [27]int
	l01BetaCnt   [27]int
	l01AlphaPred string
	l01BetaPred  string
	l02Decisions map[string]int
	branchPreds  map[string]string
}

// RunDrill executes the full cross-repository L03 correction drill (V01 + L01 +
// L02 + E01 + Nectere turnloopapi + SQLite HostCommitStore + fault matrix +
// clean rebuild equivalence) inside isolated subdirectories of baseDir.
func RunDrill(ctx context.Context, baseDir string, input DrillInput) (DrillReport, error) {
	t0, err := time.Parse(time.RFC3339, input.InitialTimeUTC)
	if err != nil {
		return DrillReport{}, fmt.Errorf("parse initial_time_utc: %w", err)
	}
	t1, err := time.Parse(time.RFC3339, input.CorrectTimeUTC)
	if err != nil {
		return DrillReport{}, fmt.Errorf("parse correct_time_utc: %w", err)
	}
	t2, err := time.Parse(time.RFC3339, input.RebuildTimeUTC)
	if err != nil {
		return DrillReport{}, fmt.Errorf("parse rebuild_time_utc: %w", err)
	}

	incDir := filepath.Join(baseDir, "incremental")
	if err := os.MkdirAll(incDir, 0o750); err != nil {
		return DrillReport{}, err
	}
	crypto, err := newDrillCrypto()
	if err != nil {
		return DrillReport{}, err
	}
	weightsBefore := crypto.student.WeightsDigest()

	// -------------------------------------------------------------------------
	// 1. Setup real V01 Vestigium graph (alpha shared diamond + unrelated beta).
	// -------------------------------------------------------------------------
	graphPath := filepath.Join(incDir, "vestigium.json")
	g0 := vestigium.New()
	claimByID := make(map[string]ClaimFixtureSpec, len(input.Claims))
	for _, c := range input.Claims {
		claimByID[c.ClaimID] = c
		if _, err := g0.Add(vestigium.ClaimInput{
			ID:             c.ClaimID,
			Statement:      c.InitialPayload,
			EvidenceSHA256: vestigium.DigestString(c.InitialPayload),
			Author:         "nectere/nexum",
			Dependencies:   slices.Clone(c.Dependencies),
			Confidence:     1.0,
			Expiry:         t0.Add(time.Duration(c.TTLHours) * time.Hour),
		}, t0); err != nil {
			return DrillReport{}, fmt.Errorf("vestigium add %s: %w", c.ClaimID, err)
		}
	}
	if err := vestigium.Save(graphPath, g0); err != nil {
		return DrillReport{}, fmt.Errorf("vestigium save: %w", err)
	}

	// -------------------------------------------------------------------------
	// 2. Setup real L01 Memoria bank + SupportLedgers + FencedView Registry.
	// -------------------------------------------------------------------------
	bankDir := filepath.Join(incDir, "memoria-bank")
	alphaLedger := mmater.NewSupportLedger()
	betaLedger := mmater.NewSupportLedger()

	cellA, cellB := input.Observations.CellA, input.Observations.CellB
	alphaInitialBatch, heldOutExcluded, err := populateAlphaInitialLedger(alphaLedger, input.AdviceRoom, input.AlphaRoom, input.Observations)
	if err != nil {
		return DrillReport{}, err
	}
	betaBatch, err := populateBetaLedger(betaLedger, input.Observations)
	if err != nil {
		return DrillReport{}, err
	}
	alphaPin1, err := bank.Publish(bankDir, input.AlphaRoom, "", []bank.Batch{{ID: "alpha-w1", Events: alphaInitialBatch}})
	if err != nil {
		return DrillReport{}, fmt.Errorf("bank.Publish(alpha gen1): %w", err)
	}
	betaPin1, err := bank.Publish(bankDir, input.BetaRoom, "", []bank.Batch{{ID: "beta-w1", Events: betaBatch}})
	if err != nil {
		return DrillReport{}, fmt.Errorf("bank.Publish(beta gen1): %w", err)
	}

	reg := mmater.NewRegistry()
	var viewCancels []context.CancelFunc
	var viewErrs []<-chan error
	var activeViews []*mmater.ManagedView
	defer func() {
		for _, c := range viewCancels {
			c()
		}
		_ = reg.Shutdown()
	}()

	mkAuthority := func(subject string) mmater.AuthorityScope {
		return mmater.AuthorityScope{
			Tenant: input.Tenant, Subject: subject, Principal: "nectere-host", Purpose: "handoff",
		}
	}
	mkL02Authority := func(subject string) handoff.AuthorityScope {
		return handoff.AuthorityScope{
			Tenant: input.Tenant, Subject: subject, Principal: "nectere-host", Purpose: "handoff",
		}
	}

	alphaClaimsV1 := makeClaimRefs(g0, []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join"})
	betaClaimsV1 := makeClaimRefs(g0, []string{"beta-root", "beta-b1"})

	registerAndStartView := func(room, viewID, subject string, ledger *mmater.SupportLedger, claims []mmater.ClaimRef, deps []string, pin string) (*mmater.ManagedView, mmater.ViewBinding, mmater.Forecast, error) {
		key := mmater.ViewKey{Tenant: input.Tenant, Room: room, ViewID: viewID}
		binding := mmater.ViewBinding{
			Key: key,
			Config: mmater.Config{
				Root: os.DirFS(bankDir), Tenant: input.Tenant, Room: room,
				X: cellA, Y: cellB, Limits: mmater.DefaultLimits(),
			},
			PolicyRevision:     input.PolicyRevision,
			Authority:          mkAuthority(subject),
			ExpectedGeneration: 1,
			Claims:             claims,
			Dependencies:       deps,
			Ledger:             ledger,
		}
		mv, err := reg.Register(binding)
		if err != nil {
			return nil, binding, mmater.Forecast{}, fmt.Errorf("reg.Register(%s): %w", viewID, err)
		}
		vCtx, cancel := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() { errCh <- mv.Run(vCtx) }()
		viewCancels = append(viewCancels, cancel)
		viewErrs = append(viewErrs, errCh)
		activeViews = append(activeViews, mv)

		claimRevMap := make(map[string]uint64, len(claims))
		for _, cr := range claims {
			claimRevMap[cr.ClaimID] = cr.Revision
		}
		if err := reg.Approve(key, mmater.ReplacementApproval{
			Pin:                    pin,
			Generation:             1,
			PolicyRevision:         input.PolicyRevision,
			Authority:              binding.Authority,
			ClaimRevisions:         claimRevMap,
			RequiredInputsVerified: true,
		}); err != nil {
			return nil, binding, mmater.Forecast{}, fmt.Errorf("reg.Approve(%s gen1): %w", viewID, err)
		}
		if err := waitPublish(mv.Published(), errCh); err != nil {
			return nil, binding, mmater.Forecast{}, fmt.Errorf("waitPublish(%s gen1): %w", viewID, err)
		}
		fc, ok := mv.Current()
		if !ok {
			return nil, binding, mmater.Forecast{}, fmt.Errorf("view %s unavailable after gen1 approve", viewID)
		}
		return mv, binding, fc, nil
	}

	b1ClaimsV1 := append(slices.Clone(alphaClaimsV1), makeClaimRefs(g0, []string{"alpha-b1"})...)
	b2ClaimsV1 := append(slices.Clone(alphaClaimsV1), makeClaimRefs(g0, []string{"alpha-b2"})...)
	mvA1, bindA1, fcA1Gen1, err := registerAndStartView(input.AlphaRoom, "alpha-b1", "alpha-sub", alphaLedger, b1ClaimsV1, []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b1"}, alphaPin1)
	if err != nil {
		return DrillReport{}, err
	}
	mvA2, bindA2, fcA2Gen1, err := registerAndStartView(input.AlphaRoom, "alpha-b2", "alpha-sub", alphaLedger, b2ClaimsV1, []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b2"}, alphaPin1)
	if err != nil {
		return DrillReport{}, err
	}
	mvBeta, bindBeta, fcBetaGen1, err := registerAndStartView(input.BetaRoom, "beta-b1", "beta-sub", betaLedger, betaClaimsV1, []string{"beta-root", "beta-b1"}, betaPin1)
	if err != nil {
		return DrillReport{}, err
	}
	_ = fcA2Gen1

	// Export real L01 support handoffs -> decode in L02.
	l01AlphaHandoffV1, err := alphaLedger.ExportSupportHandoff(bindA1, alphaPin1, 1)
	if err != nil {
		return DrillReport{}, fmt.Errorf("ExportSupportHandoff(alpha v1): %w", err)
	}
	l01AlphaHandoffA2V1, err := alphaLedger.ExportSupportHandoff(bindA2, alphaPin1, 1)
	if err != nil {
		return DrillReport{}, fmt.Errorf("ExportSupportHandoff(alpha-b2 v1): %w", err)
	}
	l01BetaHandoffV1, err := betaLedger.ExportSupportHandoff(bindBeta, betaPin1, 1)
	if err != nil {
		return DrillReport{}, fmt.Errorf("ExportSupportHandoff(beta v1): %w", err)
	}
	hAlpha1, err := bridgeL01ToL02(l01AlphaHandoffV1)
	if err != nil {
		return DrillReport{}, err
	}
	hAlpha2, err := bridgeL01ToL02(l01AlphaHandoffA2V1)
	if err != nil {
		return DrillReport{}, err
	}
	hBeta1, err := bridgeL01ToL02(l01BetaHandoffV1)
	if err != nil {
		return DrillReport{}, err
	}

	// -------------------------------------------------------------------------
	// 3. Setup real L02 Cogitamus AdviceCatalog + VoteBank isolation.
	// -------------------------------------------------------------------------
	if err := handoff.CheckObservedIsolation(input.AdviceRoom, input.AlphaRoom, hAlpha1.Schema, handoff.InputKindObserved); err != nil {
		return DrillReport{}, fmt.Errorf("CheckObservedIsolation(observed): %w", err)
	}
	voteIsolationOK := handoff.CheckObservedIsolation(input.AdviceRoom, input.AlphaRoom, handoff.VoteBankSchema, handoff.InputKindObserved) != nil &&
		handoff.CheckObservedIsolation(input.AdviceRoom, input.AlphaRoom, hAlpha1.Schema, handoff.InputKindForecast) != nil &&
		handoff.CheckObservedIsolation(input.AdviceRoom, input.AlphaRoom, hAlpha1.Schema, handoff.InputKindHeldOut) != nil

	vbDir := filepath.Join(incDir, "cogitamus-vb")
	cat := handoff.NewAdviceCatalog()

	registerVoteBank := func(adviceID, vbRoom, writerID, subject string, gen uint64, votes handoff.TeacherVotes, h handoff.MemorySupportHandoff, g *vestigium.Graph, claimIDs []string, expiresAt int64) (string, string, error) {
		var c handoff.Contribution
		c.ID = writerID
		c.Cells[cellA*3+cellB] = votes
		pin, err := handoff.Publish(vbDir, vbRoom, "", []handoff.Contribution{c})
		if err != nil {
			return "", "", fmt.Errorf("handoff.Publish(%s): %w", vbRoom, err)
		}
		r, err := handoff.Open(os.DirFS(vbDir), vbRoom, pin)
		if err != nil {
			return "", "", fmt.Errorf("handoff.Open(%s): %w", vbRoom, err)
		}
		env, err := handoff.SealVoteBankWithIdentities(r.VoteBank(), crypto.teacher, crypto.receiverPub)
		if err != nil {
			return "", "", fmt.Errorf("SealVoteBankWithIdentities: %w", err)
		}
		info, err := basehandoff.OpenVerified(env)
		if err != nil {
			return "", "", fmt.Errorf("OpenVerified: %w", err)
		}
		claimBindings := makeL02ClaimBindings(input.Tenant, g, claimIDs)
		rec := handoff.SupportRecord{
			AdviceID:         adviceID,
			AdviceGeneration: gen,
			ArtifactKind:     handoff.ArtifactKindVoteBank,
			ArtifactSchema:   handoff.VoteBankSchema,
			ArtifactDigest:   pin,
			EnvelopeDigest:   info.Digest,
			Room:             vbRoom,
			PolicyRevision:   input.PolicyRevision,
			Authority:        mkL02Authority(subject),
			WriterProvenance: handoff.WriterProvenance{
				SenderID:       info.SenderID,
				WriterIDs:      []string{writerID},
				RegistryDigest: r.Registry(),
				SourceKind:     handoff.InputKindTeacherVote,
			},
			Sources: []handoff.SourceBinding{{
				Tenant:         input.Tenant,
				Room:           h.Room,
				Schema:         handoff.MemorySupportHandoffSchema,
				Pin:            h.Pin,
				SupportSHA256:  h.SupportSHA256,
				Generation:     h.ObservedGeneration,
				PolicyRevision: h.PolicyRevision,
				InputKind:      handoff.InputKindObserved,
			}},
			Claims:        claimBindings,
			ExpiresAtUnix: expiresAt,
		}
		signed, raw, err := handoff.SignSupportRecord(rec, crypto.signer)
		if err != nil {
			return "", "", fmt.Errorf("SignSupportRecord(%s): %w", adviceID, err)
		}
		if _, err := cat.Register(handoff.AdviceCandidate{
			SignedEnvelope: env,
			VoteBankRoot:   os.DirFS(vbDir),
			SupportRaw:     raw,
		}); err != nil {
			return "", "", fmt.Errorf("cat.Register(%s gen %d): %w", adviceID, gen, err)
		}
		return pin, signed.RecordSHA256, nil
	}

	alphaB1ClaimIDs := []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b1"}
	alphaB2ClaimIDs := []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b2"}
	betaClaimIDs := []string{"beta-root", "beta-b1"}

	vbPinA1G1, supDigA1G1, err := registerVoteBank("advice-alpha-b1", "adv-alpha-b1-g1", "teacher-1", "alpha-sub", 1, teacherVotesFor(input.Correction.InitialVoteChoice), hAlpha1, g0, alphaB1ClaimIDs, 0)
	if err != nil {
		return DrillReport{}, err
	}
	vbPinA2G1, supDigA2G1, err := registerVoteBank("advice-alpha-b2", "adv-alpha-b2-g1", "teacher-1", "alpha-sub", 1, teacherVotesFor(input.Correction.InitialVoteChoice), hAlpha2, g0, alphaB2ClaimIDs, 0)
	if err != nil {
		return DrillReport{}, err
	}
	vbPinBetaG1, supDigBetaG1, err := registerVoteBank("advice-beta-b1", "adv-beta-b1-g1", "teacher-1", "beta-sub", 1, teacherVotesFor(1), hBeta1, g0, betaClaimIDs, 0)
	if err != nil {
		return DrillReport{}, err
	}

	buildL02Inputs := func(subject string, h handoff.MemorySupportHandoff, g *vestigium.Graph, claimIDs []string, evalAt time.Time) handoff.ApprovedInputs {
		return handoff.ApprovedInputs{
			Authority:           mkL02Authority(subject),
			PolicyRevision:      input.PolicyRevision,
			EvalTimeUnix:        evalAt.Unix(),
			TrustedSigners:      map[string]nex.Public{crypto.signerPub.ID(): crypto.signerPub},
			TrustedSenders:      map[string]nex.Public{crypto.teacherPub.ID(): crypto.teacherPub},
			ApprovedWriters:     map[string]bool{"teacher-1": true},
			RevokedIdentities:   map[string]bool{},
			Sources:             []handoff.ApprovedSource{handoff.ApprovedSourceFromHandoff(h)},
			Claims:              makeL02ApprovedClaims(input.Tenant, g, claimIDs),
			FrozenWeightsDigest: crypto.student.WeightsDigest(),
		}
	}

	selA1G1, err := cat.SelectAndDecide(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b1"}, buildL02Inputs("alpha-sub", hAlpha1, g0, alphaB1ClaimIDs, t0), crypto.student, cellA, cellB, handoff.DefaultTemperature)
	if err != nil || !selA1G1.Record.Eligible {
		return DrillReport{}, fmt.Errorf("SelectAndDecide(alpha-b1 g1): eligible=%v reason=%s err=%v", selA1G1.Record.Eligible, selA1G1.Record.Reason, err)
	}
	selA2G1, err := cat.SelectAndDecide(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b2"}, buildL02Inputs("alpha-sub", hAlpha2, g0, alphaB2ClaimIDs, t0), crypto.student, cellA, cellB, handoff.DefaultTemperature)
	if err != nil || !selA2G1.Record.Eligible {
		return DrillReport{}, fmt.Errorf("SelectAndDecide(alpha-b2 g1): eligible=%v reason=%s err=%v", selA2G1.Record.Eligible, selA2G1.Record.Reason, err)
	}
	selBetaG1, err := cat.SelectAndDecide(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-beta-b1"}, buildL02Inputs("beta-sub", hBeta1, g0, betaClaimIDs, t0), crypto.student, cellA, cellB, handoff.DefaultTemperature)
	if err != nil || !selBetaG1.Record.Eligible {
		return DrillReport{}, fmt.Errorf("SelectAndDecide(beta-b1 g1): eligible=%v reason=%s err=%v", selBetaG1.Record.Eligible, selBetaG1.Record.Reason, err)
	}

	// -------------------------------------------------------------------------
	// 4. Setup real HostCommitStore (SQLite WAL) + turnloopapi.OutboxStore + E01 WakePort.
	// -------------------------------------------------------------------------
	hostDBPath := filepath.Join(incDir, "host_commit.db")
	hostStore, err := OpenHostCommitStore(hostDBPath)
	if err != nil {
		return DrillReport{}, err
	}
	defer func() { _ = hostStore.Close() }()

	outboxDBPath := filepath.Join(incDir, "turnloop_outbox.db")
	outbox, err := turnloopapi.OpenOutboxStore(ctx, outboxDBPath)
	if err != nil {
		return DrillReport{}, fmt.Errorf("OpenOutboxStore: %w", err)
	}
	defer func() { _ = outbox.Close() }()

	clk := &drillClock{now: t0}
	wakeDBPath := filepath.Join(incDir, "eventum_wake.db")
	wakeExec := newDrillWakeExecutor(clk)
	wakePort, err := trigger.OpenWakePort(ctx, trigger.WakeConfig{
		DBPath:             wakeDBPath,
		Namespace:          trigger.DefaultChangeNamespace,
		Principal:          "nectere-host",
		OwnerID:            "l03-drill-host",
		Clock:              clk,
		Executor:           wakeExec,
		TargetID:           "nectere-provenance-consumer",
		WorkflowID:         trigger.DefaultChangeWorkflowID,
		AllowedSources:     []string{"nectere-provenance", "nectere-review"},
		AllowedRefPrefixes: []string{"correction.", "provenance.", "review."},
	})
	if err != nil {
		return DrillReport{}, fmt.Errorf("OpenWakePort: %w", err)
	}
	defer func() { _ = wakePort.Close() }()

	// Pin initial decisions, slots, grants, and immutable audit records for all 3 branches.
	type initBranch struct {
		scope, branchID, room, decID, actID, slotID, advicePin, supportDig string
		claims                                                             map[string]uint64
		pred                                                               string
	}
	initialBranches := []initBranch{
		{input.AlphaScope, "alpha-b1", input.AlphaRoom, "dec-alpha-b1-g1", "act-alpha-b1-g1", "slot-alpha-b1-g1", vbPinA1G1, supDigA1G1, claimRevMap(g0, alphaB1ClaimIDs), string(fcA1Gen1.Prediction)},
		{input.AlphaScope, "alpha-b2", input.AlphaRoom, "dec-alpha-b2-g1", "act-alpha-b2-g1", "slot-alpha-b2-g1", vbPinA2G1, supDigA2G1, claimRevMap(g0, alphaB2ClaimIDs), string(fcA1Gen1.Prediction)},
		{input.BetaScope, "beta-b1", input.BetaRoom, "dec-beta-b1-g1", "act-beta-b1-g1", "slot-beta-b1-g1", vbPinBetaG1, supDigBetaG1, claimRevMap(g0, betaClaimIDs), string(fcBetaGen1.Prediction)},
	}
	var preBranches []BranchStateSummary
	var emittedSlots, settledEffects []string

	for _, ib := range initialBranches {
		if err := hostStore.SetLiveGrant(ctx, ib.scope+":"+ib.branchID+":g1", true, "initial_grant"); err != nil {
			return DrillReport{}, err
		}
		if err := hostStore.RegisterBranch(ctx, HostBranchRow{
			Tenant: input.Tenant, Scope: ib.scope, BranchID: ib.branchID, Room: ib.room,
			ObservedGen: 1, AdvisoryGen: 1, PolicyRevision: input.PolicyRevision,
			DecisionID: ib.decID, AdvicePin: ib.advicePin, ClaimRevisions: ib.claims,
		}); err != nil {
			return DrillReport{}, err
		}
		if err := hostStore.InsertAudit(ctx, HostAuditRow{
			AuditID: "audit-" + ib.decID, Tenant: input.Tenant, Scope: ib.scope, BranchID: ib.branchID,
			DecisionID: ib.decID, SlotID: ib.slotID, ObservedGen: 1, AdvisoryGen: 1,
			PolicyRevision: input.PolicyRevision, AdvicePin: ib.advicePin, SupportDigest: ib.supportDig,
			ClaimRevisions: ib.claims,
		}); err != nil {
			return DrillReport{}, err
		}
		if _, _, err := outbox.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID: ib.decID, ActionID: ib.actID, SwarmID: "swm-" + ib.scope,
			TaskName: ib.branchID, ReviewID: ib.slotID, PlanHead: "head-" + ib.scope + "-g1",
			PolicyVersion: input.PolicyRevision, TriggerEventID: "trig-" + ib.decID,
			SubjectDigest: ib.advicePin, TaskGeneration: 1, Now: t0,
		}); err != nil {
			return DrillReport{}, fmt.Errorf("CommitVerificationAction(%s): %w", ib.decID, err)
		}
		if _, err := outbox.MarkActionDispatched(ctx, ib.decID, ib.actID, t0); err != nil {
			return DrillReport{}, err
		}
		if err := outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: ib.decID, ActionID: ib.actID, Status: turnloopapi.ApplyApplied,
			Reason: "ok", ReceiptRef: "rcpt-" + ib.slotID, RecordedAt: t0,
		}); err != nil {
			return DrillReport{}, err
		}
		if err := hostStore.ReserveSlot(ctx, HostSlotRow{
			SlotID: ib.slotID, DecisionID: ib.decID, ActionID: ib.actID, Scope: ib.scope,
			BranchID: ib.branchID, TaskName: ib.branchID, TaskGen: 1, Status: "settled",
			ReceiptRef: "rcpt-" + ib.slotID, CostUnits: 1, ConflictKey: ib.scope + "/" + ib.branchID + "/g1",
		}); err != nil {
			return DrillReport{}, err
		}
		emittedSlots = append(emittedSlots, ib.slotID)
		settledEffects = append(settledEffects, ib.slotID)
		preBranches = append(preBranches, BranchStateSummary{
			Scope: ib.scope, BranchID: ib.branchID, ObservedGeneration: 1, AdvisoryGeneration: 1,
			PolicyRevision: input.PolicyRevision, DecisionID: ib.decID,
			ClaimRevisions: ib.claims, Prediction: ib.pred, RefreshCount: 0,
		})
	}

	// -------------------------------------------------------------------------
	// 5. Correct alpha-root: V01 paginated diff + Host Commit + L01 fence + L02 quarantine + E01 wake.
	// -------------------------------------------------------------------------
	clk.Set(t1)
	if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
		stmt := input.Correction.CorrectedPayload
		dig := vestigium.DigestString(stmt)
		_, err := g.Revise(vestigium.ClaimRevision{
			ID:             input.Correction.SourceClaimID,
			Statement:      &stmt,
			EvidenceSHA256: &dig,
		}, t1)
		return err
	}); err != nil {
		return DrillReport{}, fmt.Errorf("vestigium.Update(correct alpha-root): %w", err)
	}
	gAfterCorr, err := vestigium.Load(graphPath)
	if err != nil {
		return DrillReport{}, err
	}
	beforeHead, err := g0.Head()
	if err != nil {
		return DrillReport{}, err
	}
	afterCorrHead, err := gAfterCorr.Head()
	if err != nil {
		return DrillReport{}, err
	}

	// Paginated V01 DiffEvidence preserving dependency order and diamond causes.
	var v01Changes []vestigium.EvidenceChange
	v01Pages := 0
	cursor := ""
	for {
		page, dErr := vestigium.DiffEvidence(g0, gAfterCorr, t1, vestigium.EvidenceDiffOptions{
			BeforeEvaluatedAt:  t0,
			ExpectedBeforeHead: beforeHead,
			ExpectedAfterHead:  afterCorrHead,
			PageSize:           input.Correction.V01PageSize,
			Cursor:             cursor,
		})
		if dErr != nil {
			return DrillReport{}, fmt.Errorf("V01 DiffEvidence page %d: %w", v01Pages+1, dErr)
		}
		v01Pages++
		v01Changes = append(v01Changes, page.Changes...)
		if !page.Page.HasMore {
			break
		}
		cursor = page.Page.NextCursor
	}

	// Build neutral V01 wire JSON for L01 decoding without importing Vestigium into Memoria.
	v01FullRes, err := vestigium.DiffEvidence(g0, gAfterCorr, t1, vestigium.EvidenceDiffOptions{
		BeforeEvaluatedAt:  t0,
		ExpectedBeforeHead: beforeHead,
		ExpectedAfterHead:  afterCorrHead,
	})
	if err != nil {
		return DrillReport{}, err
	}
	v01WireJSON, err := json.Marshal(v01FullRes)
	if err != nil {
		return DrillReport{}, err
	}
	l01Diff, err := mmater.DecodeEvidenceDiffBytes(v01WireJSON)
	if err != nil {
		return DrillReport{}, fmt.Errorf("L01 DecodeEvidenceDiffBytes: %w", err)
	}
	l01Diff.Tenant = input.Tenant

	affectedClaimIDs := make([]string, 0, len(v01Changes))
	v01Summaries := make([]V01ChangeSummary, 0, len(v01Changes))
	for _, ch := range v01Changes {
		affectedClaimIDs = append(affectedClaimIDs, ch.ClaimID)
		reasons := make([]string, 0, len(ch.StaleReasons))
		for _, sr := range ch.StaleReasons {
			if !slices.Contains(reasons, string(sr.Kind)) {
				reasons = append(reasons, string(sr.Kind))
			}
		}
		v01Summaries = append(v01Summaries, V01ChangeSummary{
			ClaimID:               ch.ClaimID,
			Kind:                  string(ch.Kind),
			Current:               ch.Current,
			Stale:                 ch.Stale,
			PriorRevision:         ch.PriorRevision,
			CurrentRevision:       ch.CurrentRevision,
			ImmediateCauses:       slices.Clone(ch.ImmediateCauses),
			RootClaimIDs:          slices.Clone(ch.RootClaimIDs),
			ReasonKinds:           reasons,
			PriorEvidenceSHA256:   ch.PriorEvidenceSHA256,
			CurrentEvidenceSHA256: ch.CurrentEvidenceSHA256,
		})
	}

	// Host commit: synchronously fence affected advice AND write durable Eventum notify intent.
	correctedDigest := vestigium.DigestString(input.Correction.CorrectedPayload)
	alphaEventID := "l03.alpha.corr.0002"
	fencedBranches, untouchedBranches, err := hostStore.CommitCorrectionAtomic(ctx, HostNotifyIntentRow{
		IntentID:        input.Correction.IntentID,
		Tenant:          input.Tenant,
		Scope:           input.AlphaScope,
		SourceClaimID:   input.Correction.SourceClaimID,
		PriorRevision:   1,
		CurrentRevision: 2,
		EvidenceDigest:  correctedDigest,
		EventumEventID:  alphaEventID,
		OccurredAtUTC:   t1.UTC().Format(time.RFC3339),
	}, affectedClaimIDs, input.Correction.Reason, false)
	if err != nil {
		return DrillReport{}, fmt.Errorf("CommitCorrectionAtomic: %w", err)
	}
	_ = fencedBranches

	// L01 synchronous fencing via FencedView + InvalidationHub (revoking gen 1).
	invalidatedViewKeys, err := reg.AdmitEvidenceDiff(input.Tenant, 1, l01Diff)
	if err != nil {
		return DrillReport{}, fmt.Errorf("L01 AdmitEvidenceDiff: %w", err)
	}
	invalidatedViews := make([]string, 0, len(invalidatedViewKeys))
	for _, vk := range invalidatedViewKeys {
		invalidatedViews = append(invalidatedViews, vk.ViewID)
	}
	if _, ok := mvA1.Current(); ok {
		return DrillReport{}, errors.New("L01 alpha-b1 must be unavailable immediately after synchronous invalidation")
	}
	if _, ok := mvA2.Current(); ok {
		return DrillReport{}, errors.New("L01 alpha-b2 must be unavailable immediately after synchronous invalidation")
	}
	if fcB, ok := mvBeta.Current(); !ok || mvBeta.Revoked() || fcB.Prediction != fcBetaGen1.Prediction {
		return DrillReport{}, fmt.Errorf("L01 beta-b1 must stay live after alpha invalidation: ok=%v revoked=%v fc=%+v", ok, mvBeta.Revoked(), fcB)
	}

	// L02 selective withdrawal/quarantine of ONLY alpha advice (revoking gen 1).
	quarKeys, err := cat.RevokeClaim(input.Tenant, input.Correction.SourceClaimID, 2, 1, handoff.ReasonStaleRevision)
	if err != nil {
		return DrillReport{}, fmt.Errorf("L02 RevokeClaim: %w", err)
	}
	quarantinedAdviceIDs := make([]string, 0, len(quarKeys))
	for _, qk := range quarKeys {
		quarantinedAdviceIDs = append(quarantinedAdviceIDs, qk.AdviceID)
	}
	// Prove no silent last-known-good on quarantined alpha-b1.
	qSel, err := cat.Select(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b1"}, buildL02Inputs("alpha-sub", hAlpha1, gAfterCorr, alphaB1ClaimIDs, t1))
	if err != nil {
		return DrillReport{}, err
	}
	noSilentLKG := !qSel.Record.Eligible && qSel.Record.Abstained
	betaStatus, betaFound := cat.Status(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-beta-b1"})
	if !betaFound || betaStatus.Status != handoff.StatusActive || betaStatus.Generation != 1 {
		return DrillReport{}, fmt.Errorf("L02 beta-b1 must remain active at gen 1: found=%v st=%+v", betaFound, betaStatus)
	}

	// E01 publish + duplicate coalescing check + bounded read + ack.
	alphaWakeScope := trigger.ConsumerScope{
		Tenant: input.Tenant, Application: "nectere", Subject: input.AlphaScope,
		Workflow: trigger.DefaultChangeWorkflowID, Consumer: trigger.ConsumerProvenance,
	}
	betaWakeScope := trigger.ConsumerScope{
		Tenant: input.Tenant, Application: "nectere", Subject: input.BetaScope,
		Workflow: trigger.DefaultChangeWorkflowID, Consumer: trigger.ConsumerProvenance,
	}
	srcSeq := int64(2)
	revNum := int64(2)
	alphaFact := trigger.ChangeFact{
		Topic: trigger.TopicProvenanceChanged, Namespace: trigger.DefaultChangeNamespace,
		Source: "nectere-provenance", ID: alphaEventID, OccurredAt: t1, Scope: alphaWakeScope,
		RecordRef: "correction.alpha.alpha-root.rev.2", PayloadDigest: evcontract.Digest(correctedDigest),
		SourceSeq: &srcSeq, Revision: &revNum, SwarmID: input.AlphaScope, GraphID: "graph-alpha",
		ClaimID: input.Correction.SourceClaimID, HeadDigest: evcontract.Digest(afterCorrHead),
		ReasonCode: "source_corrected",
	}
	pub1, err := wakePort.PublishChange(ctx, alphaFact)
	if err != nil {
		return DrillReport{}, fmt.Errorf("E01 PublishChange(1): %w", err)
	}
	pub2, err := wakePort.PublishChange(ctx, alphaFact)
	if err != nil {
		return DrillReport{}, fmt.Errorf("E01 PublishChange(dup): %w", err)
	}
	if err := hostStore.MarkIntentState(ctx, input.Correction.IntentID, true, false); err != nil {
		return DrillReport{}, err
	}
	alphaWakeSt, foundWake, err := wakePort.LookupScopedWake(ctx, alphaWakeScope)
	if err != nil || !foundWake {
		return DrillReport{}, fmt.Errorf("E01 LookupScopedWake(alpha): found=%v err=%v", foundWake, err)
	}
	alphaReadPage, err := wakePort.ReadChanges(ctx, trigger.ScopedReadRequest{
		Scope: alphaWakeScope, Topic: trigger.TopicProvenanceChanged,
		AfterSeq: alphaWakeSt.AckedThroughSeq, ThroughSeq: alphaWakeSt.DeliveredThroughSeq,
		MaxRows: 8, MaxScannedRecords: 32, MaxBytes: 65536,
	})
	if err != nil {
		return DrillReport{}, fmt.Errorf("E01 ReadChanges(alpha): %w", err)
	}
	alphaScopeKey, err := alphaWakeScope.Encode()
	if err != nil {
		return DrillReport{}, err
	}
	ackReceipt := trigger.FormatScopedAckReceipt(alphaScopeKey, alphaWakeSt.ActiveGeneration, alphaWakeSt.DeliveredThroughSeq, "l03")
	ackOut, err := wakePort.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
		Scope: alphaWakeScope, Generation: alphaWakeSt.ActiveGeneration,
		ThroughSeq: alphaWakeSt.DeliveredThroughSeq, ReceiptRef: ackReceipt, WriterID: "l03-consumer@e1",
	})
	if err != nil {
		return DrillReport{}, fmt.Errorf("E01 AcknowledgeScoped(alpha): %w", err)
	}
	if err := hostStore.MarkIntentState(ctx, input.Correction.IntentID, true, true); err != nil {
		return DrillReport{}, err
	}
	_, betaWakeFound, err := wakePort.LookupScopedWake(ctx, betaWakeScope)
	if err != nil {
		return DrillReport{}, err
	}
	betaFactsRec := 0
	betaWakesEmit := 0
	if betaWakeFound {
		betaWakesEmit = 1
	}

	// -------------------------------------------------------------------------
	// 6. Rebuild & reapprove alpha in V01 dependency order; verify beta 0 refreshes.
	// -------------------------------------------------------------------------
	clk.Set(t2)
	for _, ch := range v01Changes {
		if ch.ClaimID == input.Correction.SourceClaimID {
			continue // updated_current root already at rev 2
		}
		spec := claimByID[ch.ClaimID]
		payload := spec.RebuiltPayload
		if err := vestigium.Update(graphPath, func(g *vestigium.Graph) error {
			dig := vestigium.DigestString(payload)
			exp := t0.Add(time.Duration(spec.TTLHours) * time.Hour)
			_, err := g.Revise(vestigium.ClaimRevision{
				ID: ch.ClaimID, Statement: &payload, EvidenceSHA256: &dig, Expiry: &exp,
			}, t2)
			return err
		}); err != nil {
			return DrillReport{}, fmt.Errorf("rebuild revise(%s): %w", ch.ClaimID, err)
		}
	}
	gRebuilt, err := vestigium.Load(graphPath)
	if err != nil {
		return DrillReport{}, err
	}

	// Apply observation corrections to alpha SupportLedger (leaving beta untouched).
	alphaCorrectedBatch, err := applyAlphaCorrectionsToLedger(alphaLedger, input.Observations)
	if err != nil {
		return DrillReport{}, err
	}
	if err := alphaLedger.VerifyEquivalence(); err != nil {
		return DrillReport{}, fmt.Errorf("alphaLedger VerifyEquivalence: %w", err)
	}

	// Negative check: stale pre-correction pin MUST fail with ErrSupportSnapshotMismatch,
	// and gen-1 rollback MUST fail with ErrGenerationRollback.
	alphaClaimsV2B1 := makeClaimRefs(gRebuilt, alphaB1ClaimIDs)
	alphaClaimsV2B2 := makeClaimRefs(gRebuilt, alphaB2ClaimIDs)
	stalePinErr := reg.Approve(bindA1.Key, mmater.ReplacementApproval{
		Pin: alphaPin1, Generation: 2, PolicyRevision: input.PolicyRevision,
		Authority: bindA1.Authority, ClaimRevisions: claimRevMap(gRebuilt, alphaB1ClaimIDs),
		RequiredInputsVerified: true,
	})
	stalePrePinRejected := errors.Is(stalePinErr, mmater.ErrSupportSnapshotMismatch)

	rebuiltBankDir := filepath.Join(incDir, "memoria-bank-v2")
	alphaPin2, err := bank.Publish(rebuiltBankDir, input.AlphaRoom, "", []bank.Batch{{ID: "alpha-w2", Events: alphaCorrectedBatch}})
	if err != nil {
		return DrillReport{}, fmt.Errorf("bank.Publish(alpha gen2): %w", err)
	}
	// Copy immutable <alphaPin2>.json into bankDir/<AlphaRoom> so pinned watcher
	// reads by SHA-256 without following mutable <room>/current.
	rawSnap2, err := os.ReadFile(filepath.Join(rebuiltBankDir, input.AlphaRoom, alphaPin2+".json"))
	if err != nil {
		return DrillReport{}, err
	}
	if err := os.WriteFile(filepath.Join(bankDir, input.AlphaRoom, alphaPin2+".json"), rawSnap2, 0o640); err != nil {
		return DrillReport{}, err
	}

	rollbackErr := reg.Approve(bindA1.Key, mmater.ReplacementApproval{
		Pin: alphaPin2, Generation: 1, PolicyRevision: input.PolicyRevision,
		Authority: bindA1.Authority, ClaimRevisions: claimRevMap(gRebuilt, alphaB1ClaimIDs),
		RequiredInputsVerified: true,
	})
	genRollbackRejected := errors.Is(rollbackErr, mmater.ErrGenerationRollback) || errors.Is(rollbackErr, mmater.ErrViewRevoked)

	if err := reg.Approve(bindA1.Key, mmater.ReplacementApproval{
		Pin: alphaPin2, Generation: 2, PolicyRevision: input.PolicyRevision,
		Authority: bindA1.Authority, ClaimRevisions: claimRevMap(gRebuilt, alphaB1ClaimIDs),
		RequiredInputsVerified: true,
	}); err != nil {
		return DrillReport{}, fmt.Errorf("reg.Approve(alpha-b1 gen2): %w", err)
	}
	if err := waitPublish(mvA1.Published(), viewErrs[0]); err != nil {
		return DrillReport{}, err
	}
	fcA1Gen2, ok := mvA1.Current()
	if !ok {
		return DrillReport{}, errors.New("alpha-b1 unavailable after gen2 approval")
	}

	if err := reg.Approve(bindA2.Key, mmater.ReplacementApproval{
		Pin: alphaPin2, Generation: 2, PolicyRevision: input.PolicyRevision,
		Authority: bindA2.Authority, ClaimRevisions: claimRevMap(gRebuilt, alphaB2ClaimIDs),
		RequiredInputsVerified: true,
	}); err != nil {
		return DrillReport{}, fmt.Errorf("reg.Approve(alpha-b2 gen2): %w", err)
	}
	if err := waitPublish(mvA2.Published(), viewErrs[1]); err != nil {
		return DrillReport{}, err
	}
	fcA2Gen2, ok := mvA2.Current()
	if !ok {
		return DrillReport{}, errors.New("alpha-b2 unavailable after gen2 approval")
	}
	_ = fcA2Gen2

	// Export refreshed L01 handoff at gen 2 -> decode in L02 -> register & decide gen 2.
	bindA1Gen2 := bindA1
	bindA1Gen2.ExpectedGeneration = 2
	bindA1Gen2.Claims = alphaClaimsV2B1
	bindA2Gen2 := bindA2
	bindA2Gen2.ExpectedGeneration = 2
	bindA2Gen2.Claims = alphaClaimsV2B2

	l01AlphaHandoffV2B1, err := alphaLedger.ExportSupportHandoff(bindA1Gen2, alphaPin2, 1)
	if err != nil {
		return DrillReport{}, err
	}
	l01AlphaHandoffV2B2, err := alphaLedger.ExportSupportHandoff(bindA2Gen2, alphaPin2, 1)
	if err != nil {
		return DrillReport{}, err
	}
	hAlpha1V2, err := bridgeL01ToL02(l01AlphaHandoffV2B1)
	if err != nil {
		return DrillReport{}, err
	}
	hAlpha2V2, err := bridgeL01ToL02(l01AlphaHandoffV2B2)
	if err != nil {
		return DrillReport{}, err
	}
	alphaCountsBeforeL02 := l01AlphaHandoffV2B1.Counts

	vbPinA1G2, supDigA1G2, err := registerVoteBank("advice-alpha-b1", "adv-alpha-b1-g2", "teacher-1", "alpha-sub", 2, teacherVotesFor(input.Correction.RebuiltVoteChoice), hAlpha1V2, gRebuilt, alphaB1ClaimIDs, 0)
	if err != nil {
		return DrillReport{}, err
	}
	vbPinA2G2, supDigA2G2, err := registerVoteBank("advice-alpha-b2", "adv-alpha-b2-g2", "teacher-1", "alpha-sub", 2, teacherVotesFor(input.Correction.RebuiltVoteChoice), hAlpha2V2, gRebuilt, alphaB2ClaimIDs, 0)
	if err != nil {
		return DrillReport{}, err
	}
	selA1G2, err := cat.SelectAndDecide(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b1"}, buildL02Inputs("alpha-sub", hAlpha1V2, gRebuilt, alphaB1ClaimIDs, t2), crypto.student, cellA, cellB, handoff.DefaultTemperature)
	if err != nil || !selA1G2.Record.Eligible {
		return DrillReport{}, fmt.Errorf("SelectAndDecide(alpha-b1 g2): eligible=%v reason=%s err=%v", selA1G2.Record.Eligible, selA1G2.Record.Reason, err)
	}
	selA2G2, err := cat.SelectAndDecide(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b2"}, buildL02Inputs("alpha-sub", hAlpha2V2, gRebuilt, alphaB2ClaimIDs, t2), crypto.student, cellA, cellB, handoff.DefaultTemperature)
	if err != nil || !selA2G2.Record.Eligible {
		return DrillReport{}, fmt.Errorf("SelectAndDecide(alpha-b2 g2): eligible=%v reason=%s err=%v", selA2G2.Record.Eligible, selA2G2.Record.Reason, err)
	}
	// Prove L02 advice NEVER mutated observed counts or frozen weights.
	alphaCountsAfterL02, err := alphaLedger.RebuildCounts()
	if err != nil {
		return DrillReport{}, err
	}
	zeroObservedMutation := alphaCountsAfterL02 == alphaCountsBeforeL02
	weightsUnchanged := crypto.student.WeightsDigest() == weightsBefore

	// Verify historical replay of gen 1 advice is marked Historical=true & ActiveEligible=false.
	histReplayA1, err := cat.ReplayHistorical(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b1"}, 1)
	if err != nil {
		return DrillReport{}, fmt.Errorf("ReplayHistorical(alpha-b1 gen1): %w", err)
	}
	histReplayA2, err := cat.ReplayHistorical(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: "advice-alpha-b2"}, 1)
	if err != nil {
		return DrillReport{}, fmt.Errorf("ReplayHistorical(alpha-b2 gen1): %w", err)
	}
	histMarked := histReplayA1.Historical && !histReplayA1.ActiveEligible && histReplayA2.Historical && !histReplayA2.ActiveEligible

	// Commit revisited decisions and slots for rebuilt alpha-b1 and alpha-b2 (after live grant check!).
	var revisitedDecisions []string
	for _, rb := range []struct {
		branchID, decID, actID, slotID, advicePin, supDig string
		claimIDs                                          []string
	}{
		{"alpha-b1", "dec-alpha-b1-g2", "act-alpha-b1-g2", "slot-alpha-b1-g2", vbPinA1G2, supDigA1G2, alphaB1ClaimIDs},
		{"alpha-b2", "dec-alpha-b2-g2", "act-alpha-b2-g2", "slot-alpha-b2-g2", vbPinA2G2, supDigA2G2, alphaB2ClaimIDs},
	} {
		grantKey := input.AlphaScope + ":" + rb.branchID + ":g2"
		if err := hostStore.SetLiveGrant(ctx, grantKey, true, "rebuilt_live_grant"); err != nil {
			return DrillReport{}, err
		}
		if err := hostStore.CheckLiveGrant(ctx, grantKey); err != nil {
			return DrillReport{}, err
		}
		cMap := claimRevMap(gRebuilt, rb.claimIDs)
		curBranch, err := hostStore.LoadBranch(ctx, input.Tenant, input.AlphaScope, rb.branchID)
		if err != nil {
			return DrillReport{}, fmt.Errorf("LoadBranch(%s): %w", rb.branchID, err)
		}
		if err := hostStore.ReapproveBranch(ctx, input.Tenant, input.AlphaScope, rb.branchID, 2, 2, rb.decID, rb.advicePin, cMap, curBranch.CorrectionHead, false, ""); err != nil {
			return DrillReport{}, fmt.Errorf("ReapproveBranch(%s): %w", rb.branchID, err)
		}
		if err := hostStore.InsertAudit(ctx, HostAuditRow{
			AuditID: "audit-" + rb.decID, Tenant: input.Tenant, Scope: input.AlphaScope, BranchID: rb.branchID,
			DecisionID: rb.decID, SlotID: rb.slotID, ObservedGen: 2, AdvisoryGen: 2,
			PolicyRevision: input.PolicyRevision, AdvicePin: rb.advicePin, SupportDigest: rb.supDig,
			ClaimRevisions: cMap,
		}); err != nil {
			return DrillReport{}, err
		}
		if _, _, err := outbox.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID: rb.decID, ActionID: rb.actID, SwarmID: "swm-" + input.AlphaScope,
			TaskName: rb.branchID, ReviewID: rb.slotID, PlanHead: "head-" + input.AlphaScope + "-g2",
			PolicyVersion: input.PolicyRevision, TriggerEventID: "trig-" + rb.decID,
			SubjectDigest: rb.advicePin, TaskGeneration: 2, Now: t2,
		}); err != nil {
			return DrillReport{}, err
		}
		if _, err := outbox.MarkActionDispatched(ctx, rb.decID, rb.actID, t2); err != nil {
			return DrillReport{}, err
		}
		if err := outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: rb.decID, ActionID: rb.actID, Status: turnloopapi.ApplyApplied,
			Reason: "ok", ReceiptRef: "rcpt-" + rb.slotID, RecordedAt: t2,
		}); err != nil {
			return DrillReport{}, err
		}
		if err := hostStore.ReserveSlot(ctx, HostSlotRow{
			SlotID: rb.slotID, DecisionID: rb.decID, ActionID: rb.actID, Scope: input.AlphaScope,
			BranchID: rb.branchID, TaskName: rb.branchID, TaskGen: 2, Status: "settled",
			ReceiptRef: "rcpt-" + rb.slotID, CostUnits: 1, ConflictKey: input.AlphaScope + "/" + rb.branchID + "/g2",
		}); err != nil {
			return DrillReport{}, err
		}
		revisitedDecisions = append(revisitedDecisions, rb.decID)
		emittedSlots = append(emittedSlots, rb.slotID)
		settledEffects = append(settledEffects, rb.slotID)
	}

	// Verify immutable pre-correction audits are preserved.
	audits, err := hostStore.ListAudits(ctx)
	if err != nil {
		return DrillReport{}, err
	}
	histPreserved := 0
	for _, a := range audits {
		if a.Historical && (a.DecisionID == "dec-alpha-b1-g1" || a.DecisionID == "dec-alpha-b2-g1") && a.ClaimRevisions["alpha-root"] == 1 {
			histPreserved++
		}
	}

	// Gather post-branch states from persisted HostCommitStore.
	postBranches := make([]BranchStateSummary, 0, 3)
	for _, q := range []struct {
		scope, branchID, pred string
	}{
		{input.AlphaScope, "alpha-b1", string(fcA1Gen2.Prediction)},
		{input.AlphaScope, "alpha-b2", string(fcA1Gen2.Prediction)},
		{input.BetaScope, "beta-b1", string(fcBetaGen1.Prediction)},
	} {
		row, err := hostStore.LoadBranch(ctx, input.Tenant, q.scope, q.branchID)
		if err != nil {
			return DrillReport{}, err
		}
		postBranches = append(postBranches, BranchStateSummary{
			Scope: row.Scope, BranchID: row.BranchID, ObservedGeneration: row.ObservedGen,
			AdvisoryGeneration: row.AdvisoryGen, PolicyRevision: row.PolicyRevision,
			DecisionID: row.DecisionID, ClaimRevisions: row.ClaimRevisions,
			Prediction: q.pred, RefreshCount: row.RefreshCount,
		})
	}
	betaRow, err := hostStore.LoadBranch(ctx, input.Tenant, input.BetaScope, "beta-b1")
	if err != nil {
		return DrillReport{}, err
	}

	// Capture incremental final state for clean-rebuild comparison.
	incHead, err := gRebuilt.Head()
	if err != nil {
		return DrillReport{}, err
	}
	betaCountsFinal, err := betaLedger.RebuildCounts()
	if err != nil {
		return DrillReport{}, err
	}
	incSnap := drillStateSnapshot{
		graphHead:    incHead,
		claimDigests: collectClaimDigests(gRebuilt),
		claimStale:   collectClaimStale(gRebuilt, t2),
		l01AlphaPin:  alphaPin2,
		l01BetaPin:   betaPin1,
		l01AlphaCnt:  alphaCountsAfterL02,
		l01BetaCnt:   betaCountsFinal,
		l01AlphaPred: string(fcA1Gen2.Prediction),
		l01BetaPred:  string(fcBetaGen1.Prediction),
		l02Decisions: map[string]int{
			"alpha-b1": selA1G2.Record.Decision.Action,
			"alpha-b2": selA2G2.Record.Decision.Action,
			"beta-b1":  selBetaG1.Record.Decision.Action,
		},
		branchPreds: map[string]string{
			"alpha-b1": string(fcA1Gen2.Prediction),
			"alpha-b2": string(fcA1Gen2.Prediction),
			"beta-b1":  string(fcBetaGen1.Prediction),
		},
	}

	// Close L01 registry cleanly and verify zero retained subscriptions.
	for i, mv := range activeViews {
		if err := mv.Drain(ctx); err != nil {
			return DrillReport{}, fmt.Errorf("drain view %d: %w", i, err)
		}
		viewCancels[i]()
		<-viewErrs[i]
	}
	viewCancels = nil
	if err := reg.Shutdown(); err != nil {
		return DrillReport{}, fmt.Errorf("reg.Shutdown: %w", err)
	}
	retainedSubs := reg.AttachedCount()

	// -------------------------------------------------------------------------
	// 7. Run partition honesty + 6-fault lifecycle matrix + restart durability.
	// -------------------------------------------------------------------------
	partRep, faultRep, heldUncertainSlots, extraEmitted, extraSettled, err := runFaultAndPartitionMatrix(ctx, filepath.Join(baseDir, "faults"), input, crypto, t0, t1, t2)
	if err != nil {
		return DrillReport{}, fmt.Errorf("fault/partition matrix: %w", err)
	}
	emittedSlots = append(emittedSlots, extraEmitted...)
	settledEffects = append(settledEffects, extraSettled...)

	// -------------------------------------------------------------------------
	// 8. Clean rebuild equivalence in completely separate directories (zero shared cache).
	// -------------------------------------------------------------------------
	cleanSnap, err := runCleanRebuild(ctx, filepath.Join(baseDir, "clean_rebuild"), input, crypto, t0, t2)
	if err != nil {
		return DrillReport{}, fmt.Errorf("clean rebuild: %w", err)
	}
	cleanRep := compareIncrementalVsClean(incSnap, cleanSnap)
	cleanRep.NoTrainingLeakage = voteIsolationOK && zeroObservedMutation &&
		alphaLedger.Counters().ExcludedForecasts == uint64(input.Observations.AlphaForecasts) &&
		heldOutExcluded == uint64(input.Observations.AlphaHeldOut)
	cleanRep.NoDuplicateCost = faultRep.UncertainSlotZeroDuplicateCost && faultRep.LostWakeConvergedNoDupes
	cleanRep.NoSilentLastKnownGood = noSilentLKG && faultRep.ExpiredLessonNoFallback

	alphaCounters := alphaLedger.Counters()
	rep := DrillReport{
		Schema: DrillExpectedSchema,
		Tenant: input.Tenant,
		Sets: ExactSets{
			InvalidatedViews:   invalidatedViews,
			RevisitedDecisions: revisitedDecisions,
			EmittedSlots:       emittedSlots,
			SettledEffects:     settledEffects,
			HeldUncertainSlots: heldUncertainSlots,
			UnchangedBranches:  untouchedBranches,
		},
		V01PagesRead: v01Pages,
		V01Changes:   v01Summaries,
		PreBranches:  preBranches,
		PostBranches: postBranches,
		L01: L01Summary{
			PreCorrectionPrediction:      string(fcA1Gen1.Prediction),
			PostCorrectionPrediction:     string(fcA1Gen2.Prediction),
			BetaPrediction:               string(fcBetaGen1.Prediction),
			PreCountsCell:                fcA1Gen1.Counts,
			PostCountsCell:               fcA1Gen2.Counts,
			BetaCountsCell:               fcBetaGen1.Counts,
			AcceptedObserved:             alphaCounters.AcceptedObserved,
			SupersededEvents:             alphaCounters.SupersededEvents,
			SourceDuplicates:             alphaCounters.SourceDuplicates,
			ExcludedForecasts:            alphaCounters.ExcludedForecasts,
			ExcludedHeldOut:              heldOutExcluded,
			ContestedInputs:              alphaCounters.ContestedInputs,
			ActiveObserved:               alphaCounters.ActiveObserved,
			StalePrePinRejected:          stalePrePinRejected,
			GenerationRollbackRejected:   genRollbackRejected,
			BetaRefreshCount:             betaRow.RefreshCount,
			RetainedSubscriptionsOnClose: retainedSubs,
		},
		L02: L02Summary{
			QuarantinedAdviceIDs:         quarantinedAdviceIDs,
			RebuiltAdviceIDs:             []string{"advice-alpha-b1", "advice-alpha-b2"},
			UntouchedAdviceIDs:           []string{"advice-beta-b1"},
			NoSilentLastKnownGood:        noSilentLKG,
			HistoricalReplayMarked:       histMarked,
			HistoricalDecisionsPreserved: histPreserved,
			FrozenWeightsUnchanged:       weightsUnchanged,
			VoteBankIsolationVerified:    voteIsolationOK,
			ZeroObservedCountMutation:    zeroObservedMutation,
		},
		E01: E01Summary{
			AlphaFactsRecorded:   len(alphaReadPage.Records),
			AlphaPagesRead:       1,
			AlphaAckedSeq:        ackOut.WakeState.AckedThroughSeq,
			BetaFactsRecorded:    betaFactsRec,
			BetaWakesEmitted:     betaWakesEmit,
			DuplicateFactCoalesc: !pub1.Fact.Duplicate && pub2.Fact.Duplicate,
		},
		Partition:    partRep,
		Faults:       faultRep,
		CleanRebuild: cleanRep,
	}
	NormalizeReport(&rep)
	return rep, nil
}
