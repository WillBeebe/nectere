package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nexum/v3/nex"
)

func hedgeDecisionResp(sound, done, takeProbs []float64, noneProb float64) decisions.CreateDecisionResponse {
	answers := make(map[string]decisions.Answer, 2*len(sound)+1)
	for i := range sound {
		answers[fmt.Sprintf("sound_%d", i)] = decisions.Answer{
			Confidence:    max(sound[i], 1-sound[i]),
			Applicability: 1.0,
			Noul: &decisions.NoulAnswer{
				Value:            sound[i] >= 0.5,
				Noul:             sound[i],
				TrueProbability:  sound[i],
				FalseProbability: 1 - sound[i],
			},
		}
		answers[fmt.Sprintf("done_%d", i)] = decisions.Answer{
			Confidence:    max(done[i], 1-done[i]),
			Applicability: 1.0,
			Noul: &decisions.NoulAnswer{
				Value:            done[i] >= 0.5,
				Noul:             done[i],
				TrueProbability:  done[i],
				FalseProbability: 1 - done[i],
			},
		}
	}
	if len(sound) == 1 {
		fit := takeProbs[0]
		answers["any_fit"] = decisions.Answer{
			Confidence:    max(fit, 1-fit),
			Applicability: 1.0,
			Noul: &decisions.NoulAnswer{
				Value:            fit >= 0.5,
				Noul:             fit,
				TrueProbability:  fit,
				FalseProbability: 1 - fit,
			},
		}
	} else {
		probs := make(map[string]float64, len(takeProbs)+1)
		bestChoice := "take_0"
		bestProb := -1.0
		for i, p := range takeProbs {
			optID := decisions.TakeOptionID(i)
			probs[optID] = p
			if p > bestProb {
				bestProb = p
				bestChoice = optID
			}
		}
		probs["none_of_the_above"] = noneProb
		if noneProb > bestProb {
			bestChoice = "none_of_the_above"
		}
		answers["best"] = decisions.Answer{
			Confidence:    max(bestProb, noneProb),
			Applicability: 1.0,
			Choice: &decisions.ChoiceAnswer{
				Choice:        bestChoice,
				Probabilities: probs,
			},
		}
	}
	return decisions.CreateDecisionResponse{
		Answers: answers,
		Usage:   &decisions.Usage{TotalInputTokens: 64},
	}
}

func TestManager_EvaluateHedgeRound_LocalRemoteModelOverrideAndIsolation(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	mgr := h.mgr

	var seenModel atomic.Value
	var failLocal atomic.Bool
	var blockLocal atomic.Bool
	localRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			seenModel.Store(req.Model)
			if failLocal.Load() {
				return decisions.CreateDecisionResponse{}, errors.New("local down")
			}
			if blockLocal.Load() {
				return decisions.CreateDecisionResponse{
					PromptFeedback: &decisions.PromptFeedback{BlockReason: "SAFETY"},
				}, nil
			}
			return hedgeDecisionResp([]float64{0.82, 0.65}, []float64{0.85, 0.40}, []float64{0.62, 0.28}, 0.10), nil
		},
	}, nil)

	var remoteCalls atomic.Int32
	remoteEval := &mockRemoteDecisionEval{
		fn: func(_ context.Context, peer string, spec decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			remoteCalls.Add(1)
			if spec.Hook != decisions.HookHedgeRound {
				return decisions.SyncDecisionResult{}, "", fmt.Errorf("unexpected hook %q", spec.Hook)
			}
			if peer == "" {
				peer = "peer-hedge-1"
			}
			return decisions.SyncDecisionResult{
				Response:   hedgeDecisionResp([]float64{0.91, 0.55}, []float64{0.88, 0.30}, []float64{0.75, 0.15}, 0.10),
				DecisionID: "rem-hedge-1",
				UsedModel:  spec.Request.Model,
			}, peer, nil
		},
	}

	mgr.SetDecisionsRunner(localRunner)
	mgr.SetRemoteDecisionEvaluator(remoteEval)

	baseReq := HedgeRoundEvalRequest{
		SwarmID: "swm-live-1",
		Model:   "models/custom-hedge-judge",
		Input: decisions.HedgeRoundInput{
			Question: "Which patch fixes the race?",
			Takes: []decisions.HedgeTake{
				{Voice: "v0", Text: "Use atomic store/load"},
				{Voice: "v1", Text: "Add sleep"},
			},
		},
	}

	// 1) Local-first with optional model override.
	resLocal, err := mgr.EvaluateHedgeRound(ctx, baseReq)
	noErr(t, err, "EvaluateHedgeRound local")
	wantTrue(t, resLocal.Eval.OK && resLocal.Eval.Source == "decisions", "local source: %+v", resLocal.Eval)
	wantEq(t, seenModel.Load().(string), "models/custom-hedge-judge", "model override")
	wantTrue(t, resLocal.Marks.BestIndex == 0 && math.Abs(resLocal.Marks.NoneProb-0.10) < 1e-9, "marks: %+v", resLocal.Marks)
	wantEq(t, remoteCalls.Load(), int32(0), "remote must not run on local success")

	// 2) Direct EvaluateDecision with HookHedgeRound also succeeds.
	spec, err := decisions.BuildHedgeRoundPrompt(baseReq.Input)
	noErr(t, err, "BuildHedgeRoundPrompt")
	directRes, err := mgr.EvaluateDecision(ctx, DecisionEvalRequest{
		Spec:    &spec,
		Hook:    decisions.HookHedgeRound,
		SwarmID: "swm-live-1",
	})
	noErr(t, err, "EvaluateDecision(hedge_round)")
	wantTrue(t, directRes.OK && directRes.Hook == decisions.HookHedgeRound && directRes.PredictedLabel == "take_0", "direct eval: %+v", directRes)

	// 3) Local failure falls back to remote decisions_api peer.
	failLocal.Store(true)
	resRem, err := mgr.EvaluateHedgeRound(ctx, baseReq)
	noErr(t, err, "EvaluateHedgeRound remote")
	wantTrue(t, resRem.Eval.OK && resRem.Eval.Source == "remote:peer-hedge-1" && resRem.Marks.BestIndex == 0, "remote eval: %+v", resRem)
	wantEq(t, remoteCalls.Load(), int32(1), "remote call count")

	// 4) LocalOnly fails closed when local fails.
	loReq := baseReq
	loReq.LocalOnly = true
	if _, err := mgr.EvaluateHedgeRound(ctx, loReq); !errors.Is(err, ErrFariHedgeJudge) {
		t.Fatalf("expected ErrFariHedgeJudge on LocalOnly failure, got %v", err)
	}

	// 5) Blocked response fails closed.
	failLocal.Store(false)
	blockLocal.Store(true)
	if _, err := mgr.EvaluateHedgeRound(ctx, loReq); !errors.Is(err, ErrFariHedgeJudge) {
		t.Fatalf("expected ErrFariHedgeJudge on blocked prompt, got %v", err)
	}
	blockLocal.Store(false)

	// 6) Traffic isolation: replay/stress swarm must never touch live runner or remote peer.
	beforeRemote := remoteCalls.Load()
	replayReq := baseReq
	replayReq.SwarmID = "swm-replay-99"
	if _, err := mgr.EvaluateHedgeRound(ctx, replayReq); !errors.Is(err, ErrFariHedgeJudge) {
		t.Fatalf("expected fail-closed on isolated replay without isolated runner, got %v", err)
	}
	wantEq(t, remoteCalls.Load(), beforeRemote, "isolated replay must not invoke remote peer")

	isoRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return hedgeDecisionResp([]float64{0.88, 0.70}, []float64{0.84, 0.50}, []float64{0.70, 0.20}, 0.10), nil
		},
	}, nil)
	mgr.SetIsolatedDecisionsRunner(isoRunner)
	resIso, err := mgr.EvaluateHedgeRound(ctx, replayReq)
	noErr(t, err, "EvaluateHedgeRound isolated runner")
	wantTrue(t, resIso.Eval.OK && resIso.Marks.BestIndex == 0, "isolated runner marks: %+v", resIso.Marks)
	wantEq(t, remoteCalls.Load(), beforeRemote, "isolated replay with isoRunner must not invoke remote peer")
}

func TestRunFariHedge_GrantAndBranchingAndReceiptBinding(t *testing.T) {
	ctx := context.Background()

	// Level 1 (root): 3 voices, lead is close (split -> defer keep=2).
	// Level 2: 2 child rounds anchored on take 1 and take 2; round 2 hits done >= 80 -> grant!
	res, err := RunFariHedge(ctx, FariHedgeConfig{
		Question: "Design safe backoff",
		Arms:     3,
		Keep:     2,
		Depth:    3,
		AskVoice: func(_ context.Context, req FariHedgeVoiceRequest) (string, error) {
			return fmt.Sprintf("proposal d=%d v=%d base=%q", req.Depth, req.VoiceIndex, req.BaseTake), nil
		},
		Judge: func(_ context.Context, in decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			if in.Depth == 1 {
				// Close lead (<25%), not done (<80%), low nobody (<50%) -> defer keep (split top 2).
				return decisions.HedgeRoundMarks{
					SoundProbs: []float64{0.75, 0.72, 0.30}, // take 2 (<40%) is denied by HedgePolicyScreen!
					DoneProbs:  []float64{0.55, 0.50, 0.20},
					TakeProbs:  []float64{0.46, 0.44, 0.02},
					NoneProb:   0.08,
				}, nil
			}
			// Level 2: child from voice 0 achieves done=0.88 -> grant!
			if strings.Contains(in.Takes[0].Base, "v=0") {
				return decisions.HedgeRoundMarks{
					SoundProbs: []float64{0.92, 0.65, 0.60},
					DoneProbs:  []float64{0.88, 0.40, 0.35},
					TakeProbs:  []float64{0.78, 0.12, 0.05},
					NoneProb:   0.05,
				}, nil
			}
			return decisions.HedgeRoundMarks{
				SoundProbs: []float64{0.70, 0.65, 0.60},
				DoneProbs:  []float64{0.60, 0.40, 0.35},
				TakeProbs:  []float64{0.55, 0.25, 0.10},
				NoneProb:   0.10,
			}, nil
		},
	})
	noErr(t, err, "RunFariHedge split->grant")

	wantEq(t, res.Ruling, "grant", "final ruling")
	wantEq(t, res.LevelsUsed, 2, "levels used")
	wantEq(t, res.RoundsRun, 3, "rounds run (1 root + 2 beam children)")
	wantEq(t, res.ReservedTickets, (1+2*(3-1))*(3+1), "reserved tickets")
	wantEq(t, res.UsedTickets, 3*(3+1), "used tickets")
	wantTrue(t, res.TreeRoot != "" && len(res.TreeRoot) == 64, "tree root SHA-256")
	wantTrue(t, res.WinningTake != nil && strings.Contains(res.Answer, "d=2"), "winning answer: %q", res.Answer)

	// Verify round 1 take 2 was denied by compiled HedgePolicyScreen and child rounds bind to parent receipt.
	r0 := res.Rounds[0]
	wantTrue(t, r0.Takes[2].Denied && r0.Survivors == 2, "expected take 2 denied: %+v", r0.Takes[2])
	wantEq(t, r0.Ruling, "defer", "root ruling")
	wantEq(t, r0.RulingValue, "keep", "root ruling value")
	wantEq(t, r0.ParentReceipt, "", "root parent receipt empty")

	for _, child := range res.Rounds[1:] {
		wantEq(t, child.AnchorKind, "take", "child anchor kind")
		wantTrue(t, child.ParentReceipt != "" && len(child.ParentReceipt) == 64, "child parent receipt")
		wantTrue(t, child.JudgeExchange != nil && child.JudgeExchange.StreamRoot != "", "judge exchange signed")
		// Child's base take receipt must match child.ParentReceipt.
		var matchedParent bool
		for _, tk := range r0.Takes {
			if tk.ID == child.BaseTakeID && tk.Receipt == child.ParentReceipt {
				matchedParent = true
			}
		}
		wantTrue(t, matchedParent, "child round %d ParentReceipt did not match base take receipt", child.ID)
	}
}

func TestRunFariHedge_EscalationLadderAndLadderExhaustionFailClosed(t *testing.T) {
	ctx := context.Background()

	// 1) Ladder escalation with EscalateModel succeeds on tier 1.
	var seenMu sync.Mutex
	var seenTiers []int
	var seenModels []string
	resEsc, err := RunFariHedge(ctx, FariHedgeConfig{
		Question:  "Hard question",
		Arms:      2,
		Keep:      1,
		Depth:     2,
		BaseModel: "flash-next",
		EscalateModel: func(tier int, current string) (string, bool) {
			if tier == 1 && current == "flash-next" {
				return "pro-next", true
			}
			return "", false
		},
		AskVoice: func(_ context.Context, req FariHedgeVoiceRequest) (string, error) {
			seenMu.Lock()
			seenTiers = append(seenTiers, req.Tier)
			seenModels = append(seenModels, req.Model)
			seenMu.Unlock()
			return fmt.Sprintf("tier=%d model=%s voice=%d", req.Tier, req.Model, req.VoiceIndex), nil
		},
		Judge: func(_ context.Context, in decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			if in.Tier == 0 {
				// nobody >= 50% -> escalate "next-tier"
				return decisions.HedgeRoundMarks{
					SoundProbs: []float64{0.60, 0.55},
					DoneProbs:  []float64{0.30, 0.25},
					TakeProbs:  []float64{0.20, 0.20},
					NoneProb:   0.60,
				}, nil
			}
			return decisions.HedgeRoundMarks{
				SoundProbs: []float64{0.92, 0.80},
				DoneProbs:  []float64{0.90, 0.70},
				TakeProbs:  []float64{0.80, 0.15},
				NoneProb:   0.05,
			}, nil
		},
	})
	noErr(t, err, "RunFariHedge escalate->grant")
	wantEq(t, resEsc.Ruling, "grant", "escalated ruling")
	seenMu.Lock()
	gotTiers := slices.Clone(seenTiers)
	gotModels := slices.Clone(seenModels)
	seenMu.Unlock()
	wantTrue(t, slices.Contains(gotTiers, 1) && slices.Contains(gotModels, "pro-next"),
		"expected tier=1 with escalated model pro-next, got tiers=%v models=%v", gotTiers, gotModels)
	wantEq(t, resEsc.Rounds[1].ParentReceipt, resEsc.Rounds[0].Receipt, "widened round binds to parent round receipt")

	// 2) Ladder exhaustion (no higher tier configured) fails closed!
	resExh, err := RunFariHedge(ctx, FariHedgeConfig{
		Question: "Hard question with no ladder",
		Arms:     2,
		Keep:     1,
		Depth:    3,
		AskVoice: func(_ context.Context, req FariHedgeVoiceRequest) (string, error) {
			return "weak answer", nil
		},
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{
				SoundProbs: []float64{0.20, 0.15}, // both denied by floor=40% -> survivors=0 -> widen
				DoneProbs:  []float64{0.10, 0.10},
				TakeProbs:  []float64{0.20, 0.10},
				NoneProb:   0.70,
			}, nil
		},
	})
	if !errors.Is(err, ErrFariHedgeLadderExhausted) {
		t.Fatalf("expected ErrFariHedgeLadderExhausted, got %v (res=%+v)", err, resExh)
	}
	wantEq(t, resExh.Ruling, "escalate", "exhausted ruling")
	wantEq(t, resExh.Value, "caller", "exhausted value")
	wantTrue(t, resExh.Rounds[0].LadderExhausted && resExh.TreeRoot != "", "ladder exhausted metadata missing")
}

func TestRunFariHedge_VoiceErrorsNonFatal_JudgeFailClosed_WireUncatchable_PayloadsAndBudget(t *testing.T) {
	ctx := context.Background()

	// 1) Voice timeout/error is non-fatal when another voice succeeds.
	resVoice, err := RunFariHedge(ctx, FariHedgeConfig{
		Question:     "Resilience check",
		Arms:         3,
		Keep:         1,
		Depth:        1,
		VoiceTimeout: 30 * time.Millisecond,
		AskVoice: func(vctx context.Context, req FariHedgeVoiceRequest) (string, error) {
			switch req.VoiceIndex {
			case 0:
				return "", errors.New("voice 0 transient failure")
			case 1:
				<-vctx.Done()
				return "", vctx.Err()
			default:
				return "solid answer from voice 2", nil
			}
		},
		Judge: func(_ context.Context, in decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			// Only 1 surviving voice reached the judge!
			if len(in.Takes) != 1 {
				return decisions.HedgeRoundMarks{}, fmt.Errorf("expected 1 take after 2 voice failures, got %d", len(in.Takes))
			}
			return decisions.HedgeRoundMarks{
				SoundProbs: []float64{0.90},
				DoneProbs:  []float64{0.85},
				TakeProbs:  []float64{0.90},
				NoneProb:   0.10,
			}, nil
		},
	})
	noErr(t, err, "partial voice errors/timeouts must be non-fatal")
	wantEq(t, resVoice.Ruling, "grant", "surviving voice granted")
	wantEq(t, resVoice.Answer, "solid answer from voice 2", "surviving voice answer")
	wantTrue(t, resVoice.Rounds[0].Takes[0].Error != "" && resVoice.Rounds[0].Takes[1].TimedOut, "expected voice 0 error and voice 1 timeout recorded")

	// 2) Judge failure is fail-closed.
	_, judgeErr := RunFariHedge(ctx, FariHedgeConfig{
		Question: "Judge error check",
		Arms:     2,
		AskVoice: func(_ context.Context, req FariHedgeVoiceRequest) (string, error) { return "ok", nil },
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{}, errors.New("judge unreachable")
		},
	})
	if !errors.Is(judgeErr, ErrFariHedgeJudge) {
		t.Fatalf("expected ErrFariHedgeJudge, got %v", judgeErr)
	}

	// 3) Wire / signature tampering is uncatchable.
	_, wireErr := RunFariHedge(ctx, FariHedgeConfig{
		Question: "Wire tamper check",
		Arms:     2,
		AskVoice: func(_ context.Context, _ FariHedgeVoiceRequest) (string, error) { return "ok", nil },
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{
				SoundProbs: []float64{0.9, 0.9}, DoneProbs: []float64{0.9, 0.9}, TakeProbs: []float64{0.5, 0.4}, NoneProb: 0.1,
			}, nil
		},
		wireFilter: func(role string, _ int, raw []byte) ([]byte, error) {
			if role == "voice:reply" {
				// Flip a byte in the signature / JSON envelope.
				tampered := slices.Clone(raw)
				tampered[len(tampered)-4] ^= 0x01
				return tampered, nil
			}
			return raw, nil
		},
	})
	if !errors.Is(wireErr, ErrFariHedgeWire) {
		t.Fatalf("expected uncatchable ErrFariHedgeWire on tampered envelope, got %v", wireErr)
	}

	// Mismatched/invalid ConductorKey also produces uncatchable ErrFariHedgeWire.
	badKey := nex.Identity{}
	if _, keyErr := RunFariHedge(ctx, FariHedgeConfig{
		Question:     "Bad key",
		Arms:         1,
		ConductorKey: &badKey,
		AskVoice:     func(_ context.Context, _ FariHedgeVoiceRequest) (string, error) { return "ok", nil },
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{}, nil
		},
	}); !errors.Is(keyErr, ErrFariHedgeWire) {
		t.Fatalf("expected ErrFariHedgeWire on invalid key, got %v", keyErr)
	}

	// 4) Payload boundary: exact 4096 UTF-8 bytes direct vs >4096 bytes SHA-256 digest commitment.
	exact4096 := strings.Repeat("Δ", fari.MaxTokensV1/2)
	over4096 := strings.Repeat("x", fari.MaxTokensV1+250)
	wantOverSum := sha256.Sum256([]byte(over4096))
	wantOverDigest := "sha256:" + hex.EncodeToString(wantOverSum[:])

	resBound, err := RunFariHedge(ctx, FariHedgeConfig{
		Question: "Check 4096 byte boundary",
		Arms:     2,
		Keep:     1,
		Depth:    1,
		AskVoice: func(_ context.Context, req FariHedgeVoiceRequest) (string, error) {
			if req.VoiceIndex == 0 {
				return exact4096, nil
			}
			return over4096, nil
		},
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{
				SoundProbs: []float64{0.85, 0.90},
				DoneProbs:  []float64{0.82, 0.88},
				TakeProbs:  []float64{0.35, 0.55},
				NoneProb:   0.10,
			}, nil
		},
	})
	noErr(t, err, "RunFariHedge 4096-byte boundary")
	ex0 := resBound.Rounds[0].Takes[0].Exchange
	ex1 := resBound.Rounds[0].Takes[1].Exchange
	wantTrue(t, !ex0.ReplyCommitted, "exact 4096 bytes should NOT require commitment-only")
	wantTrue(t, ex1.ReplyCommitted && ex1.ReplyDigest == wantOverDigest,
		">4096 bytes must commit via SHA-256: committed=%t digest=%q want=%q", ex1.ReplyCommitted, ex1.ReplyDigest, wantOverDigest)
	wantEq(t, resBound.Answer, over4096, "full >4096-byte text retained in winner")

	// 5) 65536 ticket budget cap enforced before first send.
	var voiceCalled atomic.Int32
	if _, capErr := RunFariHedge(ctx, FariHedgeConfig{
		Question: "Budget cap check",
		Arms:     63,
		Keep:     32,
		Depth:    33, // (1 + 32*32) * 64 = 65600 > 65536
		AskVoice: func(_ context.Context, _ FariHedgeVoiceRequest) (string, error) {
			voiceCalled.Add(1)
			return "never", nil
		},
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{}, nil
		},
	}); capErr == nil || voiceCalled.Load() != 0 {
		t.Fatalf("expected upfront 65536 cap rejection with 0 voice calls, err=%v calls=%d", capErr, voiceCalled.Load())
	}

	// 6) Parent context cancellation inside AskVoice returns ctx.Err(), not escalation.
	cancelCtx, cancel := context.WithCancel(context.Background())
	if _, cancelErr := RunFariHedge(cancelCtx, FariHedgeConfig{
		Question: "Parent cancel check",
		Arms:     2,
		Keep:     1,
		Depth:    1,
		AskVoice: func(vctx context.Context, req FariHedgeVoiceRequest) (string, error) {
			if req.VoiceIndex == 0 {
				cancel()
			}
			<-vctx.Done()
			return "", vctx.Err()
		},
		Judge: func(_ context.Context, _ decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			return decisions.HedgeRoundMarks{}, nil
		},
	}); !errors.Is(cancelErr, context.Canceled) {
		t.Fatalf("expected context.Canceled on parent ctx cancel, got %v", cancelErr)
	}
}

func TestManager_RunFariHedge_EndToEndWithDecisionsJudge(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	mgr := h.mgr

	runner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, hasBest := req.Questions["best"]; !hasBest {
				return hedgeDecisionResp([]float64{0.91}, []float64{0.89}, []float64{0.92}, 0.08), nil
			}
			return hedgeDecisionResp([]float64{0.88, 0.72}, []float64{0.62, 0.45}, []float64{0.64, 0.24}, 0.12), nil
		},
	}, nil)
	mgr.SetDecisionsRunner(runner)

	res, err := mgr.RunFariHedge(ctx, FariHedgeConfig{
		SwarmID:  "swm-e2e-hedge",
		Question: "How should we bound retries?",
		Arms:     2,
		Keep:     1,
		Depth:    2,
		AskVoice: func(_ context.Context, req FariHedgeVoiceRequest) (string, error) {
			return fmt.Sprintf("d=%d v=%d cap retries at 3", req.Depth, req.VoiceIndex), nil
		},
	})
	noErr(t, err, "Manager.RunFariHedge")
	// Depth 1 defers top (lead 40% >= clear 25%, done 62% < 80%), depth 2 gets 1 voice? No, depth 2 still asks 2 voices and refines!
	// With depth=2 and depth_left=0 on depth 2, done=62% -> defer "top" ("depth spent, best so far").
	wantEq(t, res.Ruling, "defer", "depth spent best so far")
	wantEq(t, res.LevelsUsed, 2, "levels used")
	wantTrue(t, strings.Contains(res.Answer, "d=2") && res.TreeRoot != "", "answer=%q root=%q", res.Answer, res.TreeRoot)
}
