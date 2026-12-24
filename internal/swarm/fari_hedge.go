package swarm

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/hedge"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// MaxFariHedgeTickets caps worst-case reserved hedge tickets per tree.
	MaxFariHedgeTickets = MaxFariFrames // 65536

	// Default hedge tree shape and compiled policy thresholds.
	DefaultFariHedgeKeep   = 2
	DefaultFariHedgeDepth  = 3
	DefaultHedgeFloorPct   = 40
	DefaultHedgeWidenAtPct = 50
	DefaultHedgeStopPct    = 80
	DefaultHedgeClearPct   = 25
)

var (
	// ErrFariHedgeEscalated is returned when a hedge cannot grant or defer and
	// escalates to the caller (including ladder exhaustion or depth exhaustion).
	ErrFariHedgeEscalated = errors.New("fari hedge: escalated to caller")
	// ErrFariHedgeLadderExhausted indicates escalation was requested with no higher tier left.
	ErrFariHedgeLadderExhausted = errors.New("fari hedge: escalation ladder exhausted")
	// ErrFariHedgeJudge indicates the hedge judge failed or returned invalid marks.
	ErrFariHedgeJudge = errors.New("fari hedge: judge failed")
	// ErrFariHedgeWire indicates an uncatchable Fari stream, transport, or signature error.
	ErrFariHedgeWire = errors.New("fari hedge: wire or signature error")
)

// HedgeRoundEvalRequest configures Manager.EvaluateHedgeRound.
type HedgeRoundEvalRequest struct {
	SwarmID   string                    `json:"swarm_id,omitempty"`
	TaskName  string                    `json:"task_name,omitempty"`
	Peer      string                    `json:"peer,omitempty"`
	Model     string                    `json:"model,omitempty"`
	Timeout   time.Duration             `json:"timeout,omitempty"`
	LocalOnly bool                      `json:"local_only,omitempty"`
	Meta      decisions.ShadowMeta      `json:"meta,omitempty"`
	Input     decisions.HedgeRoundInput `json:"input"`
}

// HedgeRoundEvalResult bundles the underlying DecisionEvalResult with the
// strictly validated HedgeRoundMarks.
type HedgeRoundEvalResult struct {
	Eval  DecisionEvalResult        `json:"eval"`
	Marks decisions.HedgeRoundMarks `json:"marks"`
}

// EvaluateHedgeRound builds a HookHedgeRound PromptSpec, evaluates it through
// Manager.EvaluateDecision (local-first with remote decisions_api fallback,
// traffic isolation, and optional model override), and parses the response
// fail-closed.
func (m *Manager) EvaluateHedgeRound(ctx context.Context, req HedgeRoundEvalRequest) (HedgeRoundEvalResult, error) {
	in, model := req.Input, strings.TrimSpace(req.Model)
	in.SwarmID, in.TaskName = nonEmpty(in.SwarmID, strings.TrimSpace(req.SwarmID)), nonEmpty(in.TaskName, strings.TrimSpace(req.TaskName))
	spec, err := decisions.BuildHedgeRoundPrompt(in)
	if err != nil {
		return HedgeRoundEvalResult{}, err
	}
	if model != "" {
		spec.Request.Model = model
	}
	evalRes, evalErr := m.EvaluateDecision(ctx, DecisionEvalRequest{
		Spec: &spec, Meta: req.Meta, Hook: decisions.HookHedgeRound,
		SwarmID: nonEmpty(strings.TrimSpace(req.SwarmID), in.SwarmID), TaskName: nonEmpty(strings.TrimSpace(req.TaskName), in.TaskName),
		Peer: strings.TrimSpace(req.Peer), Model: model, Timeout: req.Timeout, LocalOnly: req.LocalOnly,
	})
	if evalErr != nil {
		return HedgeRoundEvalResult{Eval: evalErrWrap(evalRes, evalErr)}, evalErr
	}
	if !evalRes.OK || evalRes.Blocked || evalRes.Source == "fail_open" || strings.HasPrefix(evalRes.Source, "isolated:") {
		return HedgeRoundEvalResult{Eval: evalRes}, fmt.Errorf("%w (%s): %s", ErrFariHedgeJudge, evalRes.Source, nonEmpty(strings.TrimSpace(evalRes.Error), decisions.ErrDecisionsUnavailable.Error()))
	}
	marks, parseErr := decisions.ParseHedgeRoundResponse(evalRes.Result.Response, len(in.Takes))
	if parseErr != nil {
		return HedgeRoundEvalResult{Eval: evalRes}, fmt.Errorf("%w: %w", ErrFariHedgeJudge, parseErr)
	}
	return HedgeRoundEvalResult{Eval: evalRes, Marks: marks}, nil
}

func evalErrWrap(res DecisionEvalResult, err error) DecisionEvalResult {
	if res.Error == "" && err != nil {
		res.Error = err.Error()
	}
	return res
}

// FariHedgePolicy configures whole-percent thresholds matching hedge_policy.fari.
type FariHedgePolicy struct {
	Floor   uint64 `json:"floor"`
	WidenAt uint64 `json:"widen_at"`
	Stop    uint64 `json:"stop"`
	Clear   uint64 `json:"clear"`
}

func normalizeHedgePolicy(p FariHedgePolicy, disableFloor bool) (FariHedgePolicy, error) {
	res, err := hedge.TryAppNormalizeHedgePolicy(p.Floor, p.WidenAt, p.Stop, p.Clear, disableFloor)
	if err != nil {
		return FariHedgePolicy{}, fmt.Errorf("fari hedge: %w", err)
	}
	out := FariHedgePolicy{Floor: res.Floor, WidenAt: res.WidenAt, Stop: res.Stop, Clear: res.Clear}
	if !res.Valid {
		return FariHedgePolicy{}, fmt.Errorf("fari hedge: thresholds must be in [0,100], got %+v", out)
	}
	return out, nil
}

// FariHedgeVoiceRequest describes one signed prompt sent to a voice actor.
type FariHedgeVoiceRequest struct {
	Question      string `json:"question"`
	Context       string `json:"context,omitempty"`
	BaseTake      string `json:"base_take,omitempty"`
	ParentReceipt string `json:"parent_receipt,omitempty"`
	RoundID       int    `json:"round_id"`
	Depth         int    `json:"depth"`
	Tier          int    `json:"tier"`
	VoiceIndex    int    `json:"voice_index"`
	VoiceName     string `json:"voice_name"`
	Model         string `json:"model,omitempty"`
}

// FariHedgeVoiceFunc answers a prompt for a single voice in a round.
// Timeouts and errors returned by AskVoice are non-fatal to the hedge.
type FariHedgeVoiceFunc func(ctx context.Context, req FariHedgeVoiceRequest) (string, error)

// FariHedgeJudgeFunc scores a round's candidate takes. Errors are fail-closed.
type FariHedgeJudgeFunc func(ctx context.Context, in decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error)

// FariHedgeEscalateModelFunc optionally maps (tier > 0, currentModel) -> (nextModel, ok).
// Returning ok=false or an empty model signals ladder exhaustion.
type FariHedgeEscalateModelFunc func(tier int, currentModel string) (string, bool)

// FariHedgeConfig configures RunFariHedge and Manager.RunFariHedge.
type FariHedgeConfig struct {
	SwarmID        string                     `json:"swarm_id,omitempty"`
	TaskName       string                     `json:"task_name,omitempty"`
	Question       string                     `json:"question"`
	Context        string                     `json:"context,omitempty"`
	Voices         []string                   `json:"voices,omitempty"`
	Arms           int                        `json:"arms,omitempty"`
	Keep           int                        `json:"keep,omitempty"`
	Depth          int                        `json:"depth,omitempty"`
	MaxTier        int                        `json:"max_tier,omitempty"`
	BaseModel      string                     `json:"base_model,omitempty"`
	Ladder         []string                   `json:"ladder,omitempty"`
	JudgePeer      string                     `json:"judge_peer,omitempty"`
	JudgeModel     string                     `json:"judge_model,omitempty"`
	JudgeLocalOnly bool                       `json:"judge_local_only,omitempty"`
	MaxTickets     int                        `json:"max_tickets,omitempty"`
	VoiceTimeout   time.Duration              `json:"voice_timeout,omitempty"`
	JudgeTimeout   time.Duration              `json:"judge_timeout,omitempty"`
	Policy         FariHedgePolicy            `json:"policy,omitempty"`
	DisableFloor   bool                       `json:"disable_floor,omitempty"`
	AskVoice       FariHedgeVoiceFunc         `json:"-"`
	Judge          FariHedgeJudgeFunc         `json:"-"`
	EscalateModel  FariHedgeEscalateModelFunc `json:"-"`
	ConductorKey   *nex.Identity              `json:"-"`
	JudgeKey       *nex.Identity              `json:"-"`
	VoiceKeys      []nex.Identity             `json:"-"`

	// wireFilter lets tests inject wire tampering or delivery failures.
	wireFilter func(role string, roundID int, raw []byte) ([]byte, error)
}

// FariHedgeExchange records one signed two-turn Fari v1 exchange (say -> refer).
type FariHedgeExchange struct {
	Role           string `json:"role"` // "voice" | "judge"
	Actor          string `json:"actor"`
	CallID         string `json:"call_id"`
	Bundle         string `json:"bundle"`
	AskFrameID     string `json:"ask_frame_id"`
	ReplyFrameID   string `json:"reply_frame_id"`
	StreamRoot     string `json:"stream_root"`
	AskDigest      string `json:"ask_digest"`
	ReplyDigest    string `json:"reply_digest"`
	AskCommitted   bool   `json:"ask_committed,omitempty"`
	ReplyCommitted bool   `json:"reply_committed,omitempty"`
	Receipt        string `json:"receipt"`
}

// FariHedgeTake records one voice attempt in a hedge round.
type FariHedgeTake struct {
	ID           int                `json:"id"`
	RoundID      int                `json:"round_id"`
	Depth        int                `json:"depth"`
	Tier         int                `json:"tier"`
	VoiceIndex   int                `json:"voice_index"`
	VoiceName    string             `json:"voice_name"`
	Model        string             `json:"model,omitempty"`
	Text         string             `json:"text,omitempty"`
	Error        string             `json:"error,omitempty"`
	TimedOut     bool               `json:"timed_out,omitempty"`
	SoundPct     uint64             `json:"sound_pct"`
	DonePct      uint64             `json:"done_pct"`
	PickPct      uint64             `json:"pick_pct"`
	Denied       bool               `json:"denied"`
	ScreenReason string             `json:"screen_reason,omitempty"`
	Receipt      string             `json:"receipt,omitempty"`
	Exchange     *FariHedgeExchange `json:"exchange,omitempty"`
}

// FariHedgeRound records one judged round in the hedge tree.
type FariHedgeRound struct {
	ID              int                        `json:"id"`
	Depth           int                        `json:"depth"`
	Tier            int                        `json:"tier"`
	Model           string                     `json:"model,omitempty"`
	AnchorKind      string                     `json:"anchor_kind"` // "root" | "take" | "round"
	AnchorID        int                        `json:"anchor_id,omitempty"`
	BaseTakeID      int                        `json:"base_take_id,omitempty"`
	BaseText        string                     `json:"base_text,omitempty"`
	ParentReceipt   string                     `json:"parent_receipt,omitempty"`
	Takes           []FariHedgeTake            `json:"takes"`
	Survivors       int                        `json:"survivors"`
	NobodyPct       uint64                     `json:"nobody_pct"`
	DonePct         uint64                     `json:"done_pct"`
	LeadPct         uint64                     `json:"lead_pct"`
	Ruling          string                     `json:"ruling"`
	RulingValue     string                     `json:"ruling_value"`
	RulingReason    string                     `json:"ruling_reason"`
	LadderExhausted bool                       `json:"ladder_exhausted,omitempty"`
	JudgeExchange   *FariHedgeExchange         `json:"judge_exchange,omitempty"`
	Marks           *decisions.HedgeRoundMarks `json:"marks,omitempty"`
	Receipt         string                     `json:"receipt"`
	Won             bool                       `json:"won,omitempty"`
}

// FariHedgeResult summarizes a completed or failed-closed hedge execution.
type FariHedgeResult struct {
	Ruling          string           `json:"ruling"`
	Value           string           `json:"value"`
	Reason          string           `json:"reason"`
	Answer          string           `json:"answer,omitempty"`
	WinningTake     *FariHedgeTake   `json:"winning_take,omitempty"`
	WinningRoundID  int              `json:"winning_round_id,omitempty"`
	LevelsUsed      int              `json:"levels_used"`
	RoundsRun       int              `json:"rounds_run"`
	ReservedTickets int              `json:"reserved_tickets"`
	UsedTickets     int              `json:"used_tickets"`
	TreeRoot        string           `json:"tree_root"`
	Rounds          []FariHedgeRound `json:"rounds"`
}

// RunFariHedge executes the compiled hedge policy over signed fari/stream/v1
// voice and judge exchanges using m.EvaluateHedgeRound when cfg.Judge is nil.
func (m *Manager) RunFariHedge(ctx context.Context, cfg FariHedgeConfig) (FariHedgeResult, error) {
	if cfg.Judge == nil {
		if m == nil {
			return FariHedgeResult{}, fmt.Errorf("%w: nil swarm manager and no Judge callback", ErrFariHedgeJudge)
		}
		cfg.Judge = func(jctx context.Context, in decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			res, err := m.EvaluateHedgeRound(jctx, HedgeRoundEvalRequest{
				SwarmID: strings.TrimSpace(cfg.SwarmID), TaskName: strings.TrimSpace(cfg.TaskName),
				Peer: strings.TrimSpace(cfg.JudgePeer), Model: strings.TrimSpace(cfg.JudgeModel),
				Timeout: cfg.JudgeTimeout, LocalOnly: cfg.JudgeLocalOnly, Input: in,
			})
			return res.Marks, err
		}
	}
	return RunFariHedge(ctx, cfg)
}

type hedgeFrontierNode struct {
	anchorKind    string
	anchorID      int
	baseTakeID    int
	baseText      string
	tier          int
	model         string
	parentReceipt string
}

type hedgeNominee struct {
	node  hedgeFrontierNode
	score float64
	order int
}

type hedgeWireError struct {
	err error
}

func (e *hedgeWireError) Error() string { return e.err.Error() }
func (e *hedgeWireError) Unwrap() error { return e.err }

func asWireError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrFariHedgeWire) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrFariHedgeWire, err)
}

// RunFariHedge executes a bounded tree of signed fari/stream/v1 voice and
// judge rounds governed by compiled HedgePolicyScreen and HedgePolicyTriage.
func RunFariHedge(ctx context.Context, cfg FariHedgeConfig) (FariHedgeResult, error) {
	ctx = cmp.Or(ctx, context.Background())
	if err := ctx.Err(); err != nil {
		return FariHedgeResult{}, err
	}
	question := strings.TrimSpace(cfg.Question)
	if question == "" {
		return FariHedgeResult{}, errors.New("fari hedge: non-empty question required")
	}
	if cfg.AskVoice == nil {
		return FariHedgeResult{}, errors.New("fari hedge: AskVoice callback required")
	}
	if cfg.Judge == nil {
		return FariHedgeResult{}, fmt.Errorf("%w: Judge callback required", ErrFariHedgeJudge)
	}
	voices, err := resolveHedgeVoices(cfg.Voices, cfg.Arms)
	if err != nil {
		return FariHedgeResult{}, err
	}
	arms, keep, depth := len(voices), cmp.Or(cfg.Keep, DefaultFariHedgeKeep), cmp.Or(cfg.Depth, DefaultFariHedgeDepth)
	policy, err := normalizeHedgePolicy(cfg.Policy, cfg.DisableFloor)
	if err != nil {
		return FariHedgeResult{}, err
	}
	if cfg.MaxTickets > MaxFariHedgeTickets {
		return FariHedgeResult{}, fmt.Errorf("fari hedge: max_tickets %d exceeds cap %d", cfg.MaxTickets, MaxFariHedgeTickets)
	}
	reservedTickets, err := computeReservedHedgeTickets(keep, depth, arms, cmp.Or(cfg.MaxTickets, MaxFariHedgeTickets))
	if err != nil {
		return FariHedgeResult{}, err
	}
	actorKeys, cleanupKeys, err := resolveHedgeIdentities(cfg, arms)
	if err != nil {
		return FariHedgeResult{}, asWireError(err)
	}
	defer cleanupKeys()
	baseModel := strings.TrimSpace(cfg.BaseModel)
	if baseModel == "" && len(cfg.Ladder) > 0 {
		baseModel = strings.TrimSpace(cfg.Ladder[0])
	}
	var rounds, usedTickets, nextTakeID, lastLevelRounds = []FariHedgeRound(nil), 0, 1, []int(nil)
	result := FariHedgeResult{ReservedTickets: reservedTickets}
	finish := func(ruling, val, reason string, winR, winT int, err error) (FariHedgeResult, error) {
		result.Ruling, result.Value, result.Reason = ruling, val, reason
		if winR >= 0 && winR < len(rounds) {
			rounds[winR].Won, result.WinningRoundID = true, rounds[winR].ID
			if winT >= 0 && winT < len(rounds[winR].Takes) {
				winner := rounds[winR].Takes[winT]
				result.Answer, result.WinningTake = winner.Text, &winner
			}
		}
		result.Rounds, result.UsedTickets, result.RoundsRun, result.TreeRoot = rounds, usedTickets, len(rounds), computeHedgeTreeRoot(rounds)
		return result, err
	}
	failRound := func(round FariHedgeRound, reason string, err error) (FariHedgeResult, error) {
		round.Ruling, round.RulingValue, round.RulingReason = "escalate", "caller", reason
		round.Receipt = computeHedgeRoundReceipt(round)
		rounds = append(rounds, round)
		return finish("escalate", "caller", reason, -1, -1, err)
	}
	frontier := []hedgeFrontierNode{{anchorKind: "root", model: baseModel}}
	for d := 1; d <= depth && len(frontier) > 0; d++ {
		result.LevelsUsed = d
		levelRoundIdxs, depthLeft, grants, nominees := make([]int, 0, len(frontier)), uint64(depth-d), []hedge.F5GrantOrDeferCandIn(nil), []hedgeNominee(nil)
		for _, fnode := range frontier {
			if err := ctx.Err(); err != nil {
				return finish(result.Ruling, result.Value, result.Reason, -1, -1, err)
			}
			roundID := len(rounds) + 1
			round := FariHedgeRound{ID: roundID, Depth: d, Tier: fnode.tier, Model: fnode.model, AnchorKind: fnode.anchorKind, AnchorID: fnode.anchorID, BaseTakeID: fnode.baseTakeID, BaseText: fnode.baseText, ParentReceipt: fnode.parentReceipt}
			takes, wireErr := askRoundVoices(ctx, cfg, actorKeys, roundID, d, fnode, voices)
			usedTickets += arms
			for i := range takes {
				takes[i].ID, nextTakeID = nextTakeID, nextTakeID+1
			}
			round.Takes = takes
			if wireErr != nil {
				return failRound(round, wireErr.Error(), asWireError(wireErr))
			}
			if err := ctx.Err(); err != nil {
				return finish(result.Ruling, result.Value, result.Reason, -1, -1, err)
			}
			var collectedIdxs, rankedAlive []int
			for i := range takes {
				if takes[i].Error == "" && !takes[i].TimedOut && strings.TrimSpace(takes[i].Text) != "" {
					collectedIdxs = append(collectedIdxs, i)
				}
			}
			var judgeMarks *decisions.HedgeRoundMarks
			nobodyPct, donePct, leadPct := uint64(100), uint64(0), uint64(0)
			if len(collectedIdxs) > 0 {
				judgeIn := decisions.HedgeRoundInput{SwarmID: cfg.SwarmID, TaskName: cfg.TaskName, Question: question, Context: cfg.Context, Depth: d, Tier: fnode.tier, Takes: make([]decisions.HedgeTake, len(collectedIdxs))}
				for j, tkIdx := range collectedIdxs {
					judgeIn.Takes[j] = decisions.HedgeTake{Voice: takes[tkIdx].VoiceName, Text: takes[tkIdx].Text, Base: fnode.baseText}
				}
				marks, jEx, judgeErr := runRoundJudge(ctx, cfg, actorKeys, roundID, d, fnode, judgeIn, takes)
				usedTickets++
				round.JudgeExchange = jEx
				if judgeErr != nil {
					var werr *hedgeWireError
					if errors.As(judgeErr, &werr) {
						return failRound(round, judgeErr.Error(), asWireError(werr.err))
					}
					if !errors.Is(judgeErr, ErrFariHedgeJudge) {
						judgeErr = fmt.Errorf("%w: %w", ErrFariHedgeJudge, judgeErr)
					}
					return failRound(round, judgeErr.Error(), judgeErr)
				}
				judgeMarks, round.Marks = &marks, &marks
				takeIns := make([]hedge.F5RoundTakeIn, len(collectedIdxs))
				for j, tkIdx := range collectedIdxs {
					takes[tkIdx].SoundPct, takes[tkIdx].DonePct = probToPercent(marks.SoundProbs[j]), probToPercent(marks.DoneProbs[j])
					scr, scrErr := HedgePolicyScreen(HedgePolicyScreenInput{Sound: takes[tkIdx].SoundPct, Floor: policy.Floor})
					if scrErr != nil {
						return result, fmt.Errorf("%w: screen: %w", ErrFariHedgeJudge, scrErr)
					}
					takes[tkIdx].ScreenReason, takes[tkIdx].Denied = scr.Reason, scr.Ruling == "deny"
					takeIns[j] = hedge.F5RoundTakeIn{OrigIdx: int64(tkIdx), SoundProb: marks.SoundProbs[j], DoneProb: marks.DoneProbs[j], TakeProb: marks.TakeProbs[j], SoundPct: takes[tkIdx].SoundPct, DonePct: takes[tkIdx].DonePct, Denied: takes[tkIdx].Denied}
				}
				scOut, scErr := hedge.TryAppScoreRoundTakes(marks.NoneProb, takeIns)
				if scErr != nil {
					return result, fmt.Errorf("%w: score: %w", ErrFariHedgeJudge, scErr)
				}
				nobodyPct, donePct, leadPct = scOut.NobodyPct, scOut.DonePct, scOut.LeadPct
				for j, tkIdx := range collectedIdxs {
					if j < len(scOut.PickPcts) {
						takes[tkIdx].PickPct = scOut.PickPcts[j]
					}
				}
				rankedAlive = make([]int, len(scOut.RankedAliveIndices))
				for k, v := range scOut.RankedAliveIndices {
					rankedAlive[k] = int(v)
				}
			}
			round.Survivors, round.NobodyPct, round.DonePct, round.LeadPct = len(rankedAlive), nobodyPct, donePct, leadPct
			triageRes, triageErr := HedgePolicyTriage(HedgePolicyTriageInput{Survivors: uint64(len(rankedAlive)), Nobody: nobodyPct, Done: donePct, Lead: leadPct, DepthLeft: depthLeft, WidenAt: policy.WidenAt, Stop: policy.Stop, Clear: policy.Clear})
			if triageErr != nil {
				return result, fmt.Errorf("%w: triage: %w", ErrFariHedgeJudge, triageErr)
			}
			round.Ruling, round.RulingValue, round.RulingReason = triageRes.Ruling, triageRes.Value, triageRes.Reason
			round.Receipt = computeHedgeRoundReceipt(round)
			roundIdx := len(rounds)
			rounds, levelRoundIdxs = append(rounds, round), append(levelRoundIdxs, roundIdx)
			var nextModel string
			var nextTierOK bool
			if triageRes.Ruling == "escalate" && triageRes.Value == "next-tier" {
				nextModel, nextTierOK = resolveNextTierModel(cfg, fnode.tier+1, fnode.model)
			}
			br, _ := hedge.TryAppPlanHedgeBranch(triageRes.Ruling, triageRes.Value, depthLeft, int64(len(rankedAlive)), int64(keep), nextTierOK)
			switch br.Action {
			case "grant":
				if br.TakeLimit > 0 {
					topTkIdx := collectedIdxs[rankedAlive[0]]
					grants = append(grants, hedge.F5GrantOrDeferCandIn{RoundIdx: int64(roundIdx), TakeIdx: int64(topTkIdx), Score: takeNomineeScore(takes[topTkIdx], judgeMarks, rankedAlive[0])})
				}
			case "exhausted":
				rounds[roundIdx].LadderExhausted, rounds[roundIdx].RulingValue, rounds[roundIdx].RulingReason = true, "caller", "ladder exhausted"
				rounds[roundIdx].Receipt = computeHedgeRoundReceipt(rounds[roundIdx])
			case "escalate_next":
				bestScore := 0.0
				for i := range takes {
					bestScore = max(bestScore, float64(takes[i].SoundPct))
				}
				nominees = append(nominees, hedgeNominee{node: hedgeFrontierNode{anchorKind: "round", anchorID: roundID, baseTakeID: fnode.baseTakeID, baseText: fnode.baseText, tier: fnode.tier + 1, model: nextModel, parentReceipt: rounds[roundIdx].Receipt}, score: bestScore, order: len(nominees)})
			case "defer_top", "defer_keep":
				for _, j := range rankedAlive[:int(br.TakeLimit)] {
					tk := takes[collectedIdxs[j]]
					nominees = append(nominees, hedgeNominee{node: hedgeFrontierNode{anchorKind: "take", anchorID: tk.ID, baseTakeID: tk.ID, baseText: tk.Text, tier: fnode.tier, model: fnode.model, parentReceipt: tk.Receipt}, score: takeNomineeScore(tk, judgeMarks, j), order: len(nominees)})
				}
			}
		}
		lastLevelRounds = levelRoundIdxs
		if len(grants) > 0 {
			if win, wErr := pickBestHedgeCandChunked(grants); wErr == nil && win.Found {
				return finish("grant", "top", rounds[win.RoundIdx].RulingReason, int(win.RoundIdx), int(win.TakeIdx), nil)
			}
		}
		if depthLeft == 0 {
			break
		}
		frontier = rankHedgeFrontier(nominees, keep)
	}
	return finalizeHedgeOutcome(rounds, lastLevelRounds, finish)
}

func finalizeHedgeOutcome(rounds []FariHedgeRound, lastLevelRounds []int, finish func(string, string, string, int, int, error) (FariHedgeResult, error)) (FariHedgeResult, error) {
	var dCands []hedge.F5GrantOrDeferCandIn
	anyLadderExhausted, failReason := false, "no viable survivor"
	for _, rIdx := range lastLevelRounds {
		r := rounds[rIdx]
		if r.LadderExhausted && !anyLadderExhausted {
			anyLadderExhausted, failReason = true, r.RulingReason
		} else if !anyLadderExhausted && r.RulingReason != "" {
			failReason = r.RulingReason
		}
		if r.Ruling != "defer" || r.Survivors == 0 {
			continue
		}
		bestScore, bestIdx := -1.0, -1
		for i, tk := range r.Takes {
			if !tk.Denied && tk.Error == "" && !tk.TimedOut && strings.TrimSpace(tk.Text) != "" {
				if sc := float64(tk.PickPct)*1000.0 + float64(tk.SoundPct); sc > bestScore {
					bestIdx, bestScore = i, sc
				}
			}
		}
		if bestIdx >= 0 {
			dCands = append(dCands, hedge.F5GrantOrDeferCandIn{RoundIdx: int64(rIdx), TakeIdx: int64(bestIdx), Score: bestScore})
		}
	}
	if len(dCands) > 256 {
		if win, _ := pickBestHedgeCandChunked(dCands); win.Found {
			return finish("defer", "top", rounds[win.RoundIdx].RulingReason, int(win.RoundIdx), int(win.TakeIdx), nil)
		}
	}
	if finOut, fErr := hedge.TryAppEvalHedgeFinalOutcome(dCands, anyLadderExhausted); fErr == nil {
		if finOut.Action == "defer_win" {
			return finish("defer", "top", rounds[finOut.RoundIdx].RulingReason, int(finOut.RoundIdx), int(finOut.TakeIdx), nil)
		}
		if finOut.Action == "ladder_exhaust" {
			anyLadderExhausted = true
		}
	}
	targetErr := ErrFariHedgeEscalated
	if anyLadderExhausted {
		targetErr = ErrFariHedgeLadderExhausted
	}
	return finish("escalate", "caller", failReason, -1, -1, fmt.Errorf("%w: %s", targetErr, failReason))
}

func pickBestHedgeCandChunked(cands []hedge.F5GrantOrDeferCandIn) (hedge.F5GrantOrDeferOut, error) {
	if len(cands) <= 256 {
		return hedge.TryAppPickBestRoundCand(cands)
	}
	var pool []hedge.F5GrantOrDeferCandIn
	for start := 0; start < len(cands); start += 256 {
		sub := cands[start:min(len(cands), start+256)]
		out, err := hedge.TryAppPickBestRoundCand(sub)
		if err != nil {
			return hedge.F5GrantOrDeferOut{}, err
		}
		if out.Found {
			if idx := slices.IndexFunc(sub, func(c hedge.F5GrantOrDeferCandIn) bool { return c.RoundIdx == out.RoundIdx && c.TakeIdx == out.TakeIdx }); idx >= 0 {
				pool = append(pool, sub[idx])
			}
		}
	}
	return hedge.TryAppPickBestRoundCand(pool)
}

func makeNomineeInputs(sub []hedgeNominee, offset int) []hedge.F5HedgeNomineeIn {
	ins := make([]hedge.F5HedgeNomineeIn, len(sub))
	for i, n := range sub {
		ins[i] = hedge.F5HedgeNomineeIn{OrigIdx: int64(offset + i), Score: f5FiniteOrZero(n.score), Order: int64(n.order)}
	}
	return ins
}

func rankHedgeFrontier(nominees []hedgeNominee, keep int) []hedgeFrontierNode {
	if len(nominees) == 0 || keep <= 0 {
		return nil
	}
	pool, chunkKeep := nominees, min(keep, 255)
	for len(pool) > 256 {
		var reduced []hedgeNominee
		for start := 0; start < len(pool); start += 256 {
			rk, err := hedge.TryAppRankHedgeNominees(makeNomineeInputs(pool[start:min(len(pool), start+256)], start), int64(chunkKeep))
			if err != nil || rk.ErrCode != 0 {
				return nil
			}
			for _, idx := range rk.KeptIndices {
				reduced = append(reduced, pool[idx])
			}
		}
		pool = reduced
	}
	rk, err := hedge.TryAppRankHedgeNominees(makeNomineeInputs(pool, 0), int64(keep))
	if err != nil || rk.ErrCode != 0 {
		return nil
	}
	frontier := make([]hedgeFrontierNode, len(rk.KeptIndices))
	for i, idx := range rk.KeptIndices {
		frontier[i] = pool[idx].node
	}
	return frontier
}

func takeNomineeScore(tk FariHedgeTake, marks *decisions.HedgeRoundMarks, collectedIdx int) float64 {
	prob := 0.0
	if marks != nil && collectedIdx >= 0 && collectedIdx < len(marks.TakeProbs) {
		prob = marks.TakeProbs[collectedIdx]
	}
	return float64(tk.SoundPct) + prob*10.0 + float64(tk.DonePct)*0.01
}

func probToPercent(p float64) uint64 {
	v, _ := hedge.TryAppProbToPercent(p)
	return v
}

func resolveHedgeVoices(voices []string, arms int) ([]string, error) {
	if len(voices) > 0 {
		if arms > 0 && arms != len(voices) {
			return nil, fmt.Errorf("fari hedge: arms (%d) does not match len(voices) (%d)", arms, len(voices))
		}
		if len(voices) > decisions.MaxChoiceOptions {
			return nil, fmt.Errorf("fari hedge: voice count %d exceeds max %d", len(voices), decisions.MaxChoiceOptions)
		}
		out := make([]string, len(voices))
		for i, v := range voices {
			name := strings.TrimSpace(v)
			if name == "" {
				name = fmt.Sprintf("voices[%d]", i)
			}
			out[i] = name
		}
		return out, nil
	}
	if arms < 1 || arms > decisions.MaxChoiceOptions {
		return nil, fmt.Errorf("fari hedge: arms must be in 1..%d, got %d", decisions.MaxChoiceOptions, arms)
	}
	out := make([]string, arms)
	for i := range arms {
		out[i] = fmt.Sprintf("voices[%d]", i)
	}
	return out, nil
}

func computeReservedHedgeTickets(keep, depth, arms, capTickets int) (int, error) {
	out, err := hedge.TryAppComputeReservedTickets(int64(keep), int64(depth), int64(arms), int64(capTickets))
	if err != nil || !out.Valid {
		if out.ErrKind == 1 {
			return 0, errors.New("fari hedge: keep, depth, and arms must be positive")
		}
		return 0, fmt.Errorf("fari hedge: reserved tickets exceed cap %d", capTickets)
	}
	return int(out.Total), nil
}

func resolveNextTierModel(cfg FariHedgeConfig, nextTier int, currentModel string) (string, bool) {
	var cbVal, ladderVal string
	var cbOK, hasLadder, nextInLadder bool
	if cfg.EscalateModel != nil {
		v, ok := cfg.EscalateModel(nextTier, currentModel)
		cbVal, cbOK = strings.TrimSpace(v), ok
	}
	if len(cfg.Ladder) > 0 {
		hasLadder = true
		if nextTier >= 0 && nextTier < len(cfg.Ladder) {
			nextInLadder = true
			ladderVal = strings.TrimSpace(cfg.Ladder[nextTier])
		}
	}
	plan, err := hedge.TryAppPlanHedgeNextTier(
		cfg.EscalateModel != nil, cbOK, cbVal == "",
		hasLadder, nextInLadder, ladderVal == "",
		currentModel == "", int64(cfg.MaxTier), int64(nextTier),
	)
	if err != nil || !plan.Ok {
		return "", false
	}
	switch plan.Mode {
	case "cb":
		return cbVal, true
	case "ladder":
		return ladderVal, true
	case "cur":
		return currentModel, true
	default:
		return "", false
	}
}

type hedgeActorKeys struct {
	conductorKey nex.Identity
	conductorPub nex.Public
	judgeKey     nex.Identity
	judgePub     nex.Public
	voiceKeys    []nex.Identity
	voicePubs    []nex.Public
}

func resolveHedgeIdentities(cfg FariHedgeConfig, arms int) (hedgeActorKeys, func(), error) {
	var owned []nex.Identity
	cleanup := func() {
		for i := range owned {
			clear(owned[i].Signing)
			clear(owned[i].Encryption)
		}
	}
	makeKey := func(provided *nex.Identity) (nex.Identity, nex.Public, error) {
		if provided != nil {
			pub, err := provided.Public()
			return *provided, pub, err
		}
		id, err := nex.NewIdentity()
		if err != nil {
			return nex.Identity{}, nex.Public{}, err
		}
		pub, err := id.Public()
		if err != nil {
			clear(id.Signing)
			clear(id.Encryption)
			return nex.Identity{}, nex.Public{}, err
		}
		owned = append(owned, id)
		return id, pub, nil
	}
	keys, fail := hedgeActorKeys{voiceKeys: make([]nex.Identity, arms), voicePubs: make([]nex.Public, arms)}, func(err error) (hedgeActorKeys, func(), error) {
		cleanup()
		return hedgeActorKeys{}, func() {}, err
	}
	var err error
	if keys.conductorKey, keys.conductorPub, err = makeKey(cfg.ConductorKey); err != nil {
		return fail(err)
	}
	if keys.judgeKey, keys.judgePub, err = makeKey(cfg.JudgeKey); err != nil {
		return fail(err)
	}
	for i := range arms {
		var provided *nex.Identity
		if i < len(cfg.VoiceKeys) {
			provided = &cfg.VoiceKeys[i]
		}
		if keys.voiceKeys[i], keys.voicePubs[i], err = makeKey(provided); err != nil {
			return fail(err)
		}
	}
	return keys, cleanup, nil
}

func runFariHedgeDialogue(ctx context.Context, filter func(string, int, []byte) ([]byte, error), bundle, role, actor, parentReceipt, receiptTag, askPayload string, roundID int, timeout time.Duration, condKey nex.Identity, condPub nex.Public, peerKey nex.Identity, peerPub nex.Public, call func(context.Context) (string, error)) (string, *FariHedgeExchange, bool, bool, error) {
	session, err := openFariHedgePair(bundle, condPub, peerPub)
	if err != nil {
		return "", nil, false, true, err
	}
	defer session.close()
	askFrame, askDigest, askCommitted, err := session.sendFrame(ctx, filter, role, "ask", roundID, condKey, condPub, "", askPayload)
	if err != nil {
		return "", nil, false, true, err
	}
	callCtx, cancel := ctx, context.CancelFunc(nil)
	if timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	replyText, callErr := call(callCtx)
	callTimedOut := callCtx.Err() != nil && ctx.Err() == nil
	if cancel != nil {
		cancel()
	}
	if ctx.Err() != nil {
		return "", nil, true, false, ctx.Err()
	}
	if callErr != nil {
		return "", nil, errors.Is(callErr, context.DeadlineExceeded) || callTimedOut, false, callErr
	}
	if strings.TrimSpace(replyText) == "" {
		return "", nil, false, false, errors.New("empty " + role + " reply")
	}
	repFrame, repDigest, repCommitted, err := session.sendFrame(ctx, filter, role, "reply", roundID, peerKey, peerPub, askFrame.ID, replyText)
	if err != nil {
		return "", nil, false, true, err
	}
	receipt := hedgeSHA256Hex(fmt.Sprintf("%s|%s|%s|%s|%s|%s", receiptTag, repFrame.ID, repFrame.Root, parentReceipt, askDigest, repDigest))
	return replyText, &FariHedgeExchange{
		Role: role, Actor: actor, CallID: session.callID, Bundle: bundle, AskFrameID: askFrame.ID, ReplyFrameID: repFrame.ID,
		StreamRoot: repFrame.Root, AskDigest: askDigest, ReplyDigest: repDigest, AskCommitted: askCommitted, ReplyCommitted: repCommitted, Receipt: receipt,
	}, false, false, nil
}

func askRoundVoices(ctx context.Context, cfg FariHedgeConfig, keys hedgeActorKeys, roundID, depth int, fnode hedgeFrontierNode, voices []string) ([]FariHedgeTake, error) {
	takes := make([]FariHedgeTake, len(voices))
	var wireErrMu sync.Mutex
	var firstWireErr error
	q, c := strings.TrimSpace(cfg.Question), strings.TrimSpace(cfg.Context)
	askPayloadBytes, err := json.Marshal(struct {
		Question, Context, BaseTake, ParentReceipt string
		Depth, Tier                                int
	}{q, c, fnode.baseText, fnode.parentReceipt, depth, fnode.tier})
	if err != nil {
		return nil, err
	}
	askPayload, wg := string(askPayloadBytes), sync.WaitGroup{}
	for idx, vName := range voices {
		wg.Add(1)
		go func(vIdx int, voiceName string) {
			defer wg.Done()
			tk := FariHedgeTake{RoundID: roundID, Depth: depth, Tier: fnode.tier, VoiceIndex: vIdx, VoiceName: voiceName, Model: fnode.model}
			bundle := hedgeSHA256Hex(fmt.Sprintf("nectere/fari-hedge/v1|voice|round=%d|depth=%d|tier=%d|voice=%d|name=%s|parent=%s", roundID, depth, fnode.tier, vIdx, voiceName, fnode.parentReceipt))
			replyText, ex, timedOut, wireErr, callErr := runFariHedgeDialogue(ctx, cfg.wireFilter, bundle, "voice", voiceName, fnode.parentReceipt, "take", askPayload, roundID, cfg.VoiceTimeout,
				keys.conductorKey, keys.conductorPub, keys.voiceKeys[vIdx], keys.voicePubs[vIdx],
				func(vctx context.Context) (string, error) {
					return cfg.AskVoice(vctx, FariHedgeVoiceRequest{Question: q, Context: c, BaseTake: fnode.baseText, ParentReceipt: fnode.parentReceipt, RoundID: roundID, Depth: depth, Tier: fnode.tier, VoiceIndex: vIdx, VoiceName: voiceName, Model: fnode.model})
				})
			if wireErr {
				wireErrMu.Lock()
				firstWireErr = cmp.Or(firstWireErr, callErr)
				wireErrMu.Unlock()
			} else if callErr != nil {
				tk.TimedOut, tk.Error = timedOut, callErr.Error()
			} else {
				tk.Text, tk.Receipt, tk.Exchange = replyText, ex.Receipt, ex
			}
			takes[vIdx] = tk
		}(idx, vName)
	}
	wg.Wait()
	return takes, firstWireErr
}

func runRoundJudge(ctx context.Context, cfg FariHedgeConfig, keys hedgeActorKeys, roundID, depth int, fnode hedgeFrontierNode, judgeIn decisions.HedgeRoundInput, takes []FariHedgeTake) (decisions.HedgeRoundMarks, *FariHedgeExchange, error) {
	var recParts []string
	for _, tk := range takes {
		if tk.Receipt != "" {
			recParts = append(recParts, tk.Receipt)
		}
	}
	bundle := hedgeSHA256Hex(fmt.Sprintf("nectere/fari-hedge/v1|judge|round=%d|depth=%d|tier=%d|parent=%s|takes=%s", roundID, depth, fnode.tier, fnode.parentReceipt, strings.Join(recParts, ",")))
	askBytes, err := json.Marshal(judgeIn)
	if err != nil {
		return decisions.HedgeRoundMarks{}, nil, err
	}
	var judged decisions.HedgeRoundMarks
	_, ex, _, wireErr, callErr := runFariHedgeDialogue(ctx, cfg.wireFilter, bundle, "judge", "judge", fnode.parentReceipt, "judge", string(askBytes), roundID, cfg.JudgeTimeout,
		keys.conductorKey, keys.conductorPub, keys.judgeKey, keys.judgePub,
		func(jctx context.Context) (string, error) {
			m, jErr := cfg.Judge(jctx, judgeIn)
			if jErr != nil {
				return "", jErr
			}
			if vErr := validateHedgeRoundMarks(m, len(judgeIn.Takes)); vErr != nil {
				return "", vErr
			}
			b, mErr := json.Marshal(m)
			if mErr != nil {
				return "", mErr
			}
			judged = m
			return string(b), nil
		})
	if callErr != nil {
		if wireErr {
			return decisions.HedgeRoundMarks{}, nil, &hedgeWireError{err: callErr}
		}
		return decisions.HedgeRoundMarks{}, nil, callErr
	}
	return judged, ex, nil
}

func validateHedgeRoundMarks(m decisions.HedgeRoundMarks, takeCount int) error {
	msg, err := hedge.TryAppValidateHedgeMarks(m.NoneProb, m.SoundProbs, m.DoneProbs, m.TakeProbs, int64(takeCount))
	if err != nil {
		return fmt.Errorf("judge returned invalid marks: %w", err)
	}
	switch msg {
	case "":
		return nil
	case "len_mismatch":
		return fmt.Errorf("judge returned mismatched slice lengths (%d,%d,%d) for %d takes", len(m.SoundProbs), len(m.DoneProbs), len(m.TakeProbs), takeCount)
	default:
		return fmt.Errorf("judge returned invalid %s", msg)
	}
}

type fariHedgePairSession struct {
	wire   *link.Mesh
	callID string
	sA, sB *fari.Stream
}

func openFariHedgePair(bundle string, pubA, pubB nex.Public) (*fariHedgePairSession, error) {
	var wire *link.Mesh
	callID := hedgeSHA256Hex("call|" + bundle)
	var err error
	if link.Available {
		if wire, callID, err = link.NewPair(fari.PrefixV1); err != nil {
			return nil, err
		}
	}
	closeWire := func(err error) (*fariHedgePairSession, error) {
		if wire != nil {
			_ = wire.Close()
		}
		return nil, err
	}
	sA, err := fari.NewV1(callID, bundle, pubA, pubB)
	if err != nil {
		return closeWire(err)
	}
	sB, err := fari.NewV1(callID, bundle, pubA, pubB)
	if err != nil {
		return closeWire(err)
	}
	return &fariHedgePairSession{wire: wire, callID: callID, sA: sA, sB: sB}, nil
}

func (s *fariHedgePairSession) close() {
	if s != nil && s.wire != nil {
		_ = s.wire.Close()
	}
}

func (s *fariHedgePairSession) sendFrame(ctx context.Context, filter func(role string, roundID int, raw []byte) ([]byte, error), role, stage string, roundID int, key nex.Identity, pub nex.Public, askFrameID, text string) (fari.Frame, string, bool, error) {
	tokens, digest, committed, wireText, err := encodeFariHedgePayload(text)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	kind, srcIdx, dstIdx, sender, receiver := "say", 0, 1, s.sA, s.sB
	if stage == "reply" {
		kind, srcIdx, dstIdx, sender, receiver = "refer", 1, 0, s.sB, s.sA
	}
	raw, signedFrame, err := sender.SignAs(pub.ID(), key, kind, tokens, askFrameID)
	if err == nil && filter != nil {
		raw, err = filter(role+":"+stage, roundID, raw)
	}
	if err == nil && s.wire != nil {
		raw, err = s.wire.Send(ctx, srcIdx, dstIdx, raw)
	}
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	opened, err := receiver.Open(pub.ID(), raw)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	if opened.Root != signedFrame.Root || opened.ID != signedFrame.ID {
		return fari.Frame{}, "", false, fmt.Errorf("fari hedge: stream root mismatch on %s", stage)
	}
	if decoded, err := decodeFariUTF8Tokens(opened.Tokens); err != nil || decoded != wireText {
		return fari.Frame{}, "", false, fmt.Errorf("fari hedge: decoded %s payload mismatch", stage)
	}
	return opened, digest, committed, nil
}

func encodeFariHedgePayload(text string) ([]uint16, string, bool, string, error) {
	if !utf8.ValidString(text) {
		return nil, "", false, "", errors.New("fari hedge: payload must be valid UTF-8")
	}
	if text == "" {
		return nil, "", false, "", errors.New("fari hedge: payload must be non-empty")
	}
	sum := sha256.Sum256([]byte(text))
	digest, wireText, committed := "sha256:"+hex.EncodeToString(sum[:]), text, false
	if len(text) > fari.MaxTokensV1 {
		wireText, committed = digest, true
	}
	tokens := make([]uint16, len(wireText))
	for i, b := range []byte(wireText) {
		tokens[i] = 0xfd00 + uint16(b)
	}
	return tokens, digest, committed, wireText, nil
}

func decodeFariUTF8Tokens(tokens []uint16) (string, error) {
	raw := make([]byte, len(tokens))
	for i, t := range tokens {
		if t>>8 != 0xfd {
			return "", fmt.Errorf("fari hedge: non-UTF8 token 0x%04x", t)
		}
		raw[i] = byte(t)
	}
	if !utf8.Valid(raw) {
		return "", errors.New("fari hedge: invalid UTF-8 tokens")
	}
	return string(raw), nil
}

func computeHedgeRoundReceipt(r FariHedgeRound) string {
	var b strings.Builder
	fmt.Fprintf(&b, "round=%d|depth=%d|tier=%d|parent=%s|ruling=%s|val=%s",
		r.ID, r.Depth, r.Tier, r.ParentReceipt, r.Ruling, r.RulingValue)
	for _, tk := range r.Takes {
		fmt.Fprintf(&b, "|take=%d:%s:%d:%t", tk.ID, tk.Receipt, tk.SoundPct, tk.Denied)
	}
	if r.JudgeExchange != nil {
		fmt.Fprintf(&b, "|judge=%s:%s", r.JudgeExchange.StreamRoot, r.JudgeExchange.Receipt)
	}
	return hedgeSHA256Hex(b.String())
}

func computeHedgeTreeRoot(rounds []FariHedgeRound) string {
	var b strings.Builder
	b.WriteString("nectere/fari-hedge-tree/v1")
	for _, r := range rounds {
		b.WriteByte('|')
		b.WriteString(r.Receipt)
	}
	return hedgeSHA256Hex(b.String())
}

func hedgeSHA256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
