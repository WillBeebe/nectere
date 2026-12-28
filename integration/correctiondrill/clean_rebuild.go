package correctiondrill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	basehandoff "github.com/WillBeebe/cogitamus/base/handoff"
	"github.com/WillBeebe/cogitamus/handoff"
	"github.com/WillBeebe/memoria/bank"
	mmater "github.com/WillBeebe/memoria/mater"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

func runCleanRebuild(ctx context.Context, cleanDir string, input DrillInput, crypto drillCrypto, t0, t2 time.Time) (drillStateSnapshot, error) {
	if err := os.MkdirAll(cleanDir, 0o750); err != nil {
		return drillStateSnapshot{}, err
	}
	g := vestigium.New()
	for _, c := range input.Claims {
		payload := c.InitialPayload
		if c.ClaimID == input.Correction.SourceClaimID {
			payload = input.Correction.CorrectedPayload
		} else if c.RebuiltPayload != "" {
			payload = c.RebuiltPayload
		}
		if _, err := g.Add(vestigium.ClaimInput{
			ID:             c.ClaimID,
			Statement:      payload,
			EvidenceSHA256: vestigium.DigestString(payload),
			Author:         "nectere/nexum",
			Dependencies:   slices.Clone(c.Dependencies),
			Confidence:     1.0,
			Expiry:         t0.Add(time.Duration(c.TTLHours) * time.Hour),
		}, t2); err != nil {
			return drillStateSnapshot{}, err
		}
	}

	bankDir := filepath.Join(cleanDir, "memoria-bank")
	alphaLedger := mmater.NewSupportLedger()
	betaLedger := mmater.NewSupportLedger()
	alphaBatch, err := populateAlphaFinalCleanLedger(alphaLedger, input.Observations)
	if err != nil {
		return drillStateSnapshot{}, err
	}
	betaBatch, err := populateBetaLedger(betaLedger, input.Observations)
	if err != nil {
		return drillStateSnapshot{}, err
	}
	alphaPin, err := bank.Publish(bankDir, input.AlphaRoom, "", []bank.Batch{{ID: "alpha-w2", Events: alphaBatch}})
	if err != nil {
		return drillStateSnapshot{}, err
	}
	betaPin, err := bank.Publish(bankDir, input.BetaRoom, "", []bank.Batch{{ID: "beta-w1", Events: betaBatch}})
	if err != nil {
		return drillStateSnapshot{}, err
	}

	reg := mmater.NewRegistry()
	defer func() { _ = reg.Shutdown() }()

	runCleanView := func(room, viewID, subject string, ledger *mmater.SupportLedger, claimIDs []string, pin string) (mmater.Forecast, mmater.ViewBinding, error) {
		key := mmater.ViewKey{Tenant: input.Tenant, Room: room, ViewID: viewID}
		claims := makeClaimRefs(g, claimIDs)
		b := mmater.ViewBinding{
			Key: key,
			Config: mmater.Config{
				Root: os.DirFS(bankDir), Tenant: input.Tenant, Room: room,
				X: input.Observations.CellA, Y: input.Observations.CellB, Limits: mmater.DefaultLimits(),
			},
			PolicyRevision: input.PolicyRevision,
			Authority: mmater.AuthorityScope{
				Tenant: input.Tenant, Subject: subject, Principal: "nectere-host", Purpose: "handoff",
			},
			ExpectedGeneration: 1,
			Claims:             claims,
			Dependencies:       claimIDs,
			Ledger:             ledger,
		}
		mv, err := reg.Register(b)
		if err != nil {
			return mmater.Forecast{}, b, err
		}
		vCtx, cancel := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() { errCh <- mv.Run(vCtx) }()
		defer func() {
			_ = mv.Drain(ctx)
			cancel()
			<-errCh
		}()
		if err := reg.Approve(key, mmater.ReplacementApproval{
			Pin: pin, Generation: 1, PolicyRevision: input.PolicyRevision,
			Authority: b.Authority, ClaimRevisions: claimRevMap(g, claimIDs), RequiredInputsVerified: true,
		}); err != nil {
			return mmater.Forecast{}, b, err
		}
		if err := waitPublish(mv.Published(), errCh); err != nil {
			return mmater.Forecast{}, b, err
		}
		fc, ok := mv.Current()
		if !ok {
			return mmater.Forecast{}, b, fmt.Errorf("clean view %s unavailable", viewID)
		}
		return fc, b, nil
	}

	alphaB1ClaimIDs := []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b1"}
	alphaB2ClaimIDs := []string{"alpha-root", "alpha-left", "alpha-right", "alpha-join", "alpha-b2"}
	betaClaimIDs := []string{"beta-root", "beta-b1"}

	fcA1, bindA1, err := runCleanView(input.AlphaRoom, "alpha-b1", "alpha-sub", alphaLedger, alphaB1ClaimIDs, alphaPin)
	if err != nil {
		return drillStateSnapshot{}, err
	}
	fcA2, bindA2, err := runCleanView(input.AlphaRoom, "alpha-b2", "alpha-sub", alphaLedger, alphaB2ClaimIDs, alphaPin)
	if err != nil {
		return drillStateSnapshot{}, err
	}
	fcBeta, bindBeta, err := runCleanView(input.BetaRoom, "beta-b1", "beta-sub", betaLedger, betaClaimIDs, betaPin)
	if err != nil {
		return drillStateSnapshot{}, err
	}

	// Rebuild L02 catalog cleanly at the same final head.
	vbDir := filepath.Join(cleanDir, "cogitamus-vb")
	cat := handoff.NewAdviceCatalog()
	decideClean := func(adviceID, vbRoom, subject string, ledger *mmater.SupportLedger, b mmater.ViewBinding, pin string, choice int, claimIDs []string) (int, error) {
		rawH, err := ledger.ExportSupportHandoff(b, pin, 1)
		if err != nil {
			return -1, err
		}
		h, err := bridgeL01ToL02(rawH)
		if err != nil {
			return -1, err
		}
		var c handoff.Contribution
		c.ID = "teacher-1"
		c.Cells[input.Observations.CellA*3+input.Observations.CellB] = teacherVotesFor(choice)
		vbPin, err := handoff.Publish(vbDir, vbRoom, "", []handoff.Contribution{c})
		if err != nil {
			return -1, err
		}
		r, err := handoff.Open(os.DirFS(vbDir), vbRoom, vbPin)
		if err != nil {
			return -1, err
		}
		env, err := handoff.SealVoteBankWithIdentities(r.VoteBank(), crypto.teacher, crypto.receiverPub)
		if err != nil {
			return -1, err
		}
		info, err := basehandoff.OpenVerified(env)
		if err != nil {
			return -1, err
		}
		rec := handoff.SupportRecord{
			AdviceID: adviceID, AdviceGeneration: 1, ArtifactKind: handoff.ArtifactKindVoteBank,
			ArtifactSchema: handoff.VoteBankSchema, ArtifactDigest: vbPin, EnvelopeDigest: info.Digest,
			Room: vbRoom, PolicyRevision: input.PolicyRevision,
			Authority: handoff.AuthorityScope{Tenant: input.Tenant, Subject: subject, Principal: "nectere-host", Purpose: "handoff"},
			WriterProvenance: handoff.WriterProvenance{
				SenderID: info.SenderID, WriterIDs: []string{"teacher-1"}, RegistryDigest: r.Registry(), SourceKind: handoff.InputKindTeacherVote,
			},
			Sources: []handoff.SourceBinding{{
				Tenant: input.Tenant, Room: h.Room, Schema: handoff.MemorySupportHandoffSchema,
				Pin: h.Pin, SupportSHA256: h.SupportSHA256, Generation: h.ObservedGeneration,
				PolicyRevision: h.PolicyRevision, InputKind: handoff.InputKindObserved,
			}},
			Claims: makeL02ClaimBindings(input.Tenant, g, claimIDs),
		}
		_, raw, err := handoff.SignSupportRecord(rec, crypto.signer)
		if err != nil {
			return -1, err
		}
		if _, err := cat.Register(handoff.AdviceCandidate{SignedEnvelope: env, VoteBankRoot: os.DirFS(vbDir), SupportRaw: raw}); err != nil {
			return -1, err
		}
		res, err := cat.SelectAndDecide(handoff.AdviceKey{Tenant: input.Tenant, AdviceID: adviceID}, handoff.ApprovedInputs{
			Authority:           rec.Authority,
			PolicyRevision:      input.PolicyRevision,
			EvalTimeUnix:        t2.Unix(),
			TrustedSigners:      map[string]nex.Public{crypto.signerPub.ID(): crypto.signerPub},
			TrustedSenders:      map[string]nex.Public{crypto.teacherPub.ID(): crypto.teacherPub},
			ApprovedWriters:     map[string]bool{"teacher-1": true},
			RevokedIdentities:   map[string]bool{},
			Sources:             []handoff.ApprovedSource{handoff.ApprovedSourceFromHandoff(h)},
			Claims:              makeL02ApprovedClaims(input.Tenant, g, claimIDs),
			FrozenWeightsDigest: crypto.student.WeightsDigest(),
		}, crypto.student, input.Observations.CellA, input.Observations.CellB, handoff.DefaultTemperature)
		if err != nil || !res.Record.Eligible {
			return -1, fmt.Errorf("clean SelectAndDecide(%s): eligible=%v reason=%s err=%v", adviceID, res.Record.Eligible, res.Record.Reason, err)
		}
		return res.Record.Decision.Action, nil
	}

	cA1, err := decideClean("advice-alpha-b1", "clean-a1", "alpha-sub", alphaLedger, bindA1, alphaPin, input.Correction.RebuiltVoteChoice, alphaB1ClaimIDs)
	if err != nil {
		return drillStateSnapshot{}, err
	}
	cA2, err := decideClean("advice-alpha-b2", "clean-a2", "alpha-sub", alphaLedger, bindA2, alphaPin, input.Correction.RebuiltVoteChoice, alphaB2ClaimIDs)
	if err != nil {
		return drillStateSnapshot{}, err
	}
	cBeta, err := decideClean("advice-beta-b1", "clean-beta", "beta-sub", betaLedger, bindBeta, betaPin, 1, betaClaimIDs)
	if err != nil {
		return drillStateSnapshot{}, err
	}

	head, err := g.Head()
	if err != nil {
		return drillStateSnapshot{}, err
	}
	aCnt, err := alphaLedger.RebuildCounts()
	if err != nil {
		return drillStateSnapshot{}, err
	}
	bCnt, err := betaLedger.RebuildCounts()
	if err != nil {
		return drillStateSnapshot{}, err
	}
	return drillStateSnapshot{
		graphHead:    head,
		claimDigests: collectClaimDigests(g),
		claimStale:   collectClaimStale(g, t2),
		l01AlphaPin:  alphaPin,
		l01BetaPin:   betaPin,
		l01AlphaCnt:  aCnt,
		l01BetaCnt:   bCnt,
		l01AlphaPred: string(fcA1.Prediction),
		l01BetaPred:  string(fcBeta.Prediction),
		l02Decisions: map[string]int{"alpha-b1": cA1, "alpha-b2": cA2, "beta-b1": cBeta},
		branchPreds:  map[string]string{"alpha-b1": string(fcA1.Prediction), "alpha-b2": string(fcA2.Prediction), "beta-b1": string(fcBeta.Prediction)},
	}, nil
}

func compareIncrementalVsClean(inc, clean drillStateSnapshot) CleanRebuildSummary {
	out := CleanRebuildSummary{
		EvidenceHeadMatches: true,
		ClaimDigestsMatch:   true,
		L01CountsMatch:      inc.l01AlphaCnt == clean.l01AlphaCnt && inc.l01BetaCnt == clean.l01BetaCnt,
		L01PinMatches:       inc.l01AlphaPin == clean.l01AlphaPin && inc.l01BetaPin == clean.l01BetaPin,
		L02ActiveMatches:    true,
		BranchStatesMatch:   true,
	}
	// Compare every claim's evidence digest and non-stale state (revisions differ
	// between incremental rev=2 and fresh rev=1 by design, while evidence digests,
	// staleness, L01 counts/pins, and L02 active decisions MUST be identical!).
	if len(inc.claimDigests) != len(clean.claimDigests) {
		out.ClaimDigestsMatch = false
		out.EvidenceHeadMatches = false
		out.FirstMismatchIfAny = fmt.Sprintf("claim count incremental=%d clean=%d", len(inc.claimDigests), len(clean.claimDigests))
		return out
	}
	for id, dig := range inc.claimDigests {
		if clean.claimDigests[id] != dig || inc.claimStale[id] != clean.claimStale[id] {
			out.ClaimDigestsMatch = false
			out.EvidenceHeadMatches = false
			out.FirstMismatchIfAny = fmt.Sprintf("claim %s digest/stale mismatch", id)
			return out
		}
	}
	if !out.L01CountsMatch {
		out.FirstMismatchIfAny = "L01 reconstructed counts mismatch"
		return out
	}
	if !out.L01PinMatches {
		out.FirstMismatchIfAny = fmt.Sprintf("L01 pin mismatch: inc=(%s,%s) clean=(%s,%s)", inc.l01AlphaPin, inc.l01BetaPin, clean.l01AlphaPin, clean.l01BetaPin)
		return out
	}
	for k, v := range inc.l02Decisions {
		if clean.l02Decisions[k] != v {
			out.L02ActiveMatches = false
			out.FirstMismatchIfAny = fmt.Sprintf("L02 decision %s mismatch: inc=%d clean=%d", k, v, clean.l02Decisions[k])
			return out
		}
	}
	for k, v := range inc.branchPreds {
		if clean.branchPreds[k] != v {
			out.BranchStatesMatch = false
			out.FirstMismatchIfAny = fmt.Sprintf("branch prediction %s mismatch: inc=%q clean=%q", k, v, clean.branchPreds[k])
			return out
		}
	}
	return out
}

func populateAlphaInitialLedger(l *mmater.SupportLedger, adviceRoom, alphaRoom string, obs ObservationInputSpec) ([12]bank.Event, uint64, error) {
	var evs [12]bank.Event
	idx := 0
	for i := 0; i < obs.AlphaInitialA; i++ {
		ev := mmater.ObservationEvent{
			EventID: fmt.Sprintf("alpha-obs-a-%d", i), Kind: mmater.KindObserved,
			A: obs.CellA, B: obs.CellB, Outcome: 0, Revision: 1, SourceClaim: "alpha-root",
		}
		if _, err := l.Ingest(ev); err != nil {
			return evs, 0, err
		}
		evs[idx] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 0}
		idx++
	}
	for i := 0; i < obs.AlphaInitialC; i++ {
		ev := mmater.ObservationEvent{
			EventID: fmt.Sprintf("alpha-obs-c-%d", i), Kind: mmater.KindObserved,
			A: obs.CellA, B: obs.CellB, Outcome: 2, Revision: 1, SourceClaim: "alpha-root",
		}
		if _, err := l.Ingest(ev); err != nil {
			return evs, 0, err
		}
		evs[idx] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 2}
		idx++
	}
	// Source duplicates (counted explicitly, zero double count).
	for i := 0; i < obs.AlphaDuplicates; i++ {
		if _, err := l.Ingest(mmater.ObservationEvent{
			EventID: "alpha-obs-a-0", Kind: mmater.KindObserved,
			A: obs.CellA, B: obs.CellB, Outcome: 0, Revision: 1, SourceClaim: "alpha-root",
		}); err != nil {
			return evs, 0, err
		}
	}
	// Excluded forecasts (counted explicitly, never enter observed counts).
	for i := 0; i < obs.AlphaForecasts; i++ {
		if _, err := l.Ingest(mmater.ObservationEvent{
			EventID: fmt.Sprintf("alpha-forecast-%d", i), Kind: mmater.KindForecast,
			A: obs.CellA, B: obs.CellB, Outcome: 1, Revision: 1, SourceClaim: "alpha-root",
		}); err != nil {
			return evs, 0, err
		}
	}
	// Held-out evaluation observations are gated via L02's CheckObservedIsolation
	// and explicitly excluded before SupportLedger ingestion (never leak into training/observed counts).
	var heldOutExcluded uint64
	for i := 0; i < obs.AlphaHeldOut; i++ {
		if err := handoff.CheckObservedIsolation(adviceRoom, alphaRoom, handoff.MemorySupportHandoffSchema, handoff.InputKindHeldOut); errors.Is(err, handoff.ErrSchemaIsolation) {
			heldOutExcluded++
			continue
		}
		return evs, heldOutExcluded, fmt.Errorf("held-out isolation gate failed to exclude sample %d", i)
	}
	return evs, heldOutExcluded, nil
}

func applyAlphaCorrectionsToLedger(l *mmater.SupportLedger, obs ObservationInputSpec) ([12]bank.Event, error) {
	for i := 0; i < obs.AlphaCorrectCToA; i++ {
		if _, err := l.Ingest(mmater.ObservationEvent{
			EventID: fmt.Sprintf("alpha-corr-%d", i), Kind: mmater.KindCorrection,
			A: obs.CellA, B: obs.CellB, Outcome: 0, Revision: 2,
			SupersedesID: fmt.Sprintf("alpha-obs-c-%d", i), SourceClaim: "alpha-root",
		}); err != nil {
			return [12]bank.Event{}, err
		}
	}
	var out [12]bank.Event
	idx := 0
	totalA := obs.AlphaInitialA + obs.AlphaCorrectCToA
	totalC := obs.AlphaInitialC - obs.AlphaCorrectCToA
	for i := 0; i < totalA; i++ {
		out[idx] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 0}
		idx++
	}
	for i := 0; i < totalC; i++ {
		out[idx] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 2}
		idx++
	}
	return out, nil
}

func populateAlphaFinalCleanLedger(l *mmater.SupportLedger, obs ObservationInputSpec) ([12]bank.Event, error) {
	var out [12]bank.Event
	idx := 0
	totalA := obs.AlphaInitialA + obs.AlphaCorrectCToA
	totalC := obs.AlphaInitialC - obs.AlphaCorrectCToA
	for i := 0; i < totalA; i++ {
		if _, err := l.Ingest(mmater.ObservationEvent{
			EventID: fmt.Sprintf("clean-a-%d", i), Kind: mmater.KindObserved,
			A: obs.CellA, B: obs.CellB, Outcome: 0, Revision: 1, SourceClaim: "alpha-root",
		}); err != nil {
			return out, err
		}
		out[idx] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 0}
		idx++
	}
	for i := 0; i < totalC; i++ {
		if _, err := l.Ingest(mmater.ObservationEvent{
			EventID: fmt.Sprintf("clean-c-%d", i), Kind: mmater.KindObserved,
			A: obs.CellA, B: obs.CellB, Outcome: 2, Revision: 1, SourceClaim: "alpha-root",
		}); err != nil {
			return out, err
		}
		out[idx] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 2}
		idx++
	}
	return out, nil
}

func populateBetaLedger(l *mmater.SupportLedger, obs ObservationInputSpec) ([12]bank.Event, error) {
	var out [12]bank.Event
	for i := 0; i < obs.BetaInitialB; i++ {
		if _, err := l.Ingest(mmater.ObservationEvent{
			EventID: fmt.Sprintf("beta-obs-b-%d", i), Kind: mmater.KindObserved,
			A: obs.CellA, B: obs.CellB, Outcome: 1, Revision: 1, SourceClaim: "beta-root",
		}); err != nil {
			return out, err
		}
		out[i] = bank.Event{A: obs.CellA, B: obs.CellB, Outcome: 1}
	}
	return out, nil
}

func makeClaimRefs(g *vestigium.Graph, ids []string) []mmater.ClaimRef {
	out := make([]mmater.ClaimRef, 0, len(ids))
	for _, id := range ids {
		c, ok := g.Get(id)
		if !ok {
			continue
		}
		out = append(out, mmater.ClaimRef{
			ClaimID: c.ID, Revision: c.Revision, Digest: c.EvidenceSHA256, Required: true,
		})
	}
	slices.SortFunc(out, func(a, b mmater.ClaimRef) int { return strings.Compare(a.ClaimID, b.ClaimID) })
	return out
}

func makeL02ClaimBindings(tenant string, g *vestigium.Graph, ids []string) []handoff.ClaimBinding {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	out := make([]handoff.ClaimBinding, 0, len(sorted))
	for _, id := range sorted {
		c, ok := g.Get(id)
		if !ok {
			continue
		}
		out = append(out, handoff.ClaimBinding{
			Tenant: tenant, ClaimID: c.ID, Revision: c.Revision, EvidenceDigest: c.EvidenceSHA256,
		})
	}
	return out
}

func makeL02ApprovedClaims(tenant string, g *vestigium.Graph, ids []string) []handoff.ApprovedClaim {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	out := make([]handoff.ApprovedClaim, 0, len(sorted))
	for _, id := range sorted {
		c, ok := g.Get(id)
		if !ok {
			continue
		}
		out = append(out, handoff.ApprovedClaim{
			Tenant: tenant, ClaimID: c.ID, Revision: c.Revision, EvidenceDigest: c.EvidenceSHA256,
		})
	}
	return out
}

func claimRevMap(g *vestigium.Graph, ids []string) map[string]uint64 {
	m := make(map[string]uint64, len(ids))
	for _, id := range ids {
		if c, ok := g.Get(id); ok {
			m[id] = c.Revision
		}
	}
	return m
}

func bridgeL01ToL02(rec mmater.SupportHandoffRecord) (handoff.MemorySupportHandoff, error) {
	raw, err := json.Marshal(rec)
	if err != nil {
		return handoff.MemorySupportHandoff{}, err
	}
	return handoff.DecodeMemorySupportHandoff(raw)
}

func teacherVotesFor(choice int) handoff.TeacherVotes {
	var v handoff.TeacherVotes
	if choice >= 0 && choice < 3 {
		v[choice] = 10
	}
	return v
}

func waitPublish(ch <-chan struct{}, errCh <-chan error) error {
	select {
	case <-ch:
		return nil
	case err := <-errCh:
		return fmt.Errorf("watcher exited early: %w", err)
	case <-time.After(5 * time.Second):
		return errors.New("timed out waiting for L01 projection publish")
	}
}

func collectClaimDigests(g *vestigium.Graph) map[string]string {
	m := make(map[string]string, g.Len())
	for _, c := range g.List() {
		m[c.ID] = c.EvidenceSHA256
	}
	return m
}

func collectClaimStale(g *vestigium.Graph, now time.Time) map[string]bool {
	m := make(map[string]bool, g.Len())
	sum, err := g.SummaryAt(now)
	if err != nil {
		return m
	}
	for _, st := range sum {
		m[st.Claim.ID] = st.Stale || st.Expired || st.Revoked
	}
	return m
}
