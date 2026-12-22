package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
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
	in := req.Input
	if strings.TrimSpace(in.SwarmID) == "" && strings.TrimSpace(req.SwarmID) != "" {
		in.SwarmID = strings.TrimSpace(req.SwarmID)
	}
	if strings.TrimSpace(in.TaskName) == "" && strings.TrimSpace(req.TaskName) != "" {
		in.TaskName = strings.TrimSpace(req.TaskName)
	}

	spec, err := decisions.BuildHedgeRoundPrompt(in)
	if err != nil {
		return HedgeRoundEvalResult{}, err
	}
	model := strings.TrimSpace(req.Model)
	if model != "" {
		spec.Request.Model = model
	}

	evalRes, evalErr := m.EvaluateDecision(ctx, DecisionEvalRequest{
		Spec:      &spec,
		Meta:      req.Meta,
		Hook:      decisions.HookHedgeRound,
		SwarmID:   nonEmpty(strings.TrimSpace(req.SwarmID), in.SwarmID),
		TaskName:  nonEmpty(strings.TrimSpace(req.TaskName), in.TaskName),
		Peer:      strings.TrimSpace(req.Peer),
		Model:     model,
		Timeout:   req.Timeout,
		LocalOnly: req.LocalOnly,
	})
	if evalErr != nil {
		return HedgeRoundEvalResult{Eval: evalErrWrap(evalRes, evalErr)}, evalErr
	}
	if !evalRes.OK || evalRes.Blocked || evalRes.Source == "fail_open" || strings.HasPrefix(evalRes.Source, "isolated:") {
		msg := strings.TrimSpace(evalRes.Error)
		if msg == "" {
			msg = decisions.ErrDecisionsUnavailable.Error()
		}
		return HedgeRoundEvalResult{Eval: evalRes}, fmt.Errorf("%w (%s): %s", ErrFariHedgeJudge, evalRes.Source, msg)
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
	if !disableFloor && p.Floor == 0 {
		p.Floor = DefaultHedgeFloorPct
	}
	if p.WidenAt == 0 {
		p.WidenAt = DefaultHedgeWidenAtPct
	}
	if p.Stop == 0 {
		p.Stop = DefaultHedgeStopPct
	}
	if p.Clear == 0 {
		p.Clear = DefaultHedgeClearPct
	}
	if p.Floor > 100 || p.WidenAt > 100 || p.Stop > 100 || p.Clear > 100 {
		return FariHedgePolicy{}, fmt.Errorf("fari hedge: thresholds must be in [0,100], got %+v", p)
	}
	return p, nil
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
		swarmID := strings.TrimSpace(cfg.SwarmID)
		taskName := strings.TrimSpace(cfg.TaskName)
		peer := strings.TrimSpace(cfg.JudgePeer)
		model := strings.TrimSpace(cfg.JudgeModel)
		timeout := cfg.JudgeTimeout
		localOnly := cfg.JudgeLocalOnly
		cfg.Judge = func(jctx context.Context, in decisions.HedgeRoundInput) (decisions.HedgeRoundMarks, error) {
			res, err := m.EvaluateHedgeRound(jctx, HedgeRoundEvalRequest{
				SwarmID:   swarmID,
				TaskName:  taskName,
				Peer:      peer,
				Model:     model,
				Timeout:   timeout,
				LocalOnly: localOnly,
				Input:     in,
			})
			if err != nil {
				return decisions.HedgeRoundMarks{}, err
			}
			return res.Marks, nil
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
	if ctx == nil {
		ctx = context.Background()
	}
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
	arms := len(voices)

	keep := cfg.Keep
	if keep <= 0 {
		keep = DefaultFariHedgeKeep
	}
	depth := cfg.Depth
	if depth <= 0 {
		depth = DefaultFariHedgeDepth
	}
	policy, err := normalizeHedgePolicy(cfg.Policy, cfg.DisableFloor)
	if err != nil {
		return FariHedgeResult{}, err
	}

	budgetCap := MaxFariHedgeTickets
	if cfg.MaxTickets > 0 {
		if cfg.MaxTickets > MaxFariHedgeTickets {
			return FariHedgeResult{}, fmt.Errorf("fari hedge: max_tickets %d exceeds cap %d", cfg.MaxTickets, MaxFariHedgeTickets)
		}
		budgetCap = cfg.MaxTickets
	}
	reservedTickets, err := computeReservedHedgeTickets(keep, depth, arms, budgetCap)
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

	var (
		rounds          []FariHedgeRound
		usedTickets     int
		nextTakeID      = 1
		result          = FariHedgeResult{ReservedTickets: reservedTickets}
		lastLevelRounds []int // indices into rounds
	)

	finishCanceled := func(err error) (FariHedgeResult, error) {
		result.Rounds = rounds
		result.UsedTickets = usedTickets
		result.RoundsRun = len(rounds)
		result.TreeRoot = computeHedgeTreeRoot(rounds)
		return result, err
	}
	failRound := func(round FariHedgeRound, reason string, err error) (FariHedgeResult, error) {
		round.Ruling = "escalate"
		round.RulingValue = "caller"
		round.RulingReason = reason
		round.Receipt = computeHedgeRoundReceipt(round)
		rounds = append(rounds, round)
		result.Ruling = "escalate"
		result.Value = "caller"
		result.Reason = reason
		return finishCanceled(err)
	}

	frontier := []hedgeFrontierNode{
		{
			anchorKind: "root",
			tier:       0,
			model:      baseModel,
		},
	}

	for d := 1; d <= depth && len(frontier) > 0; d++ {
		result.LevelsUsed = d
		levelRoundIdxs := make([]int, 0, len(frontier))
		depthLeft := uint64(depth - d)

		type roundGrant struct {
			roundIdx int
			takeIdx  int
			score    float64
		}
		var grants []roundGrant
		var nominees []hedgeNominee

		for _, fnode := range frontier {
			if err := ctx.Err(); err != nil {
				return finishCanceled(err)
			}

			roundID := len(rounds) + 1
			round := FariHedgeRound{
				ID:            roundID,
				Depth:         d,
				Tier:          fnode.tier,
				Model:         fnode.model,
				AnchorKind:    fnode.anchorKind,
				AnchorID:      fnode.anchorID,
				BaseTakeID:    fnode.baseTakeID,
				BaseText:      fnode.baseText,
				ParentReceipt: fnode.parentReceipt,
			}

			// Step 1 & 2: Ask all voices in parallel over independent fari/stream/v1 dialogues.
			takes, wireErr := askRoundVoices(ctx, cfg, actorKeys, roundID, d, fnode, voices)
			usedTickets += arms
			for i := range takes {
				takes[i].ID = nextTakeID
				nextTakeID++
			}
			round.Takes = takes
			if wireErr != nil {
				return failRound(round, wireErr.Error(), asWireError(wireErr))
			}
			if err := ctx.Err(); err != nil {
				return finishCanceled(err)
			}

			var collectedIdxs []int
			for i := range takes {
				if takes[i].Error == "" && !takes[i].TimedOut && strings.TrimSpace(takes[i].Text) != "" {
					collectedIdxs = append(collectedIdxs, i)
				}
			}

			var rankedAlive []int
			var judgeMarks *decisions.HedgeRoundMarks
			var nobodyPct, donePct, leadPct uint64

			if len(collectedIdxs) == 0 {
				nobodyPct = 100
			} else {
				judgeIn := decisions.HedgeRoundInput{
					SwarmID:  cfg.SwarmID,
					TaskName: cfg.TaskName,
					Question: question,
					Context:  cfg.Context,
					Depth:    d,
					Tier:     fnode.tier,
					Takes:    make([]decisions.HedgeTake, len(collectedIdxs)),
				}
				for j, tkIdx := range collectedIdxs {
					judgeIn.Takes[j] = decisions.HedgeTake{
						Voice: takes[tkIdx].VoiceName,
						Text:  takes[tkIdx].Text,
						Base:  fnode.baseText,
					}
				}

				marks, jEx, judgeErr := runRoundJudge(ctx, cfg, actorKeys, roundID, d, fnode, judgeIn, takes)
				usedTickets++
				round.JudgeExchange = jEx
				if judgeErr != nil {
					var werr *hedgeWireError
					if errors.As(judgeErr, &werr) {
						return failRound(round, judgeErr.Error(), asWireError(werr.err))
					}
					if errors.Is(judgeErr, ErrFariHedgeJudge) {
						return failRound(round, judgeErr.Error(), judgeErr)
					}
					return failRound(round, judgeErr.Error(), fmt.Errorf("%w: %w", ErrFariHedgeJudge, judgeErr))
				}
				judgeMarks = &marks
				round.Marks = judgeMarks

				// Step 3: Screen every collected take using compiled HedgePolicyScreen.
				for j, tkIdx := range collectedIdxs {
					soundPct := probToPercent(marks.SoundProbs[j])
					doneTakePct := probToPercent(marks.DoneProbs[j])
					takes[tkIdx].SoundPct = soundPct
					takes[tkIdx].DonePct = doneTakePct

					scr, scrErr := HedgePolicyScreen(HedgePolicyScreenInput{
						Sound: soundPct,
						Floor: policy.Floor,
					})
					if scrErr != nil {
						return result, fmt.Errorf("%w: screen: %w", ErrFariHedgeJudge, scrErr)
					}
					takes[tkIdx].ScreenReason = scr.Reason
					if scr.Ruling == "deny" {
						takes[tkIdx].Denied = true
					} else {
						rankedAlive = append(rankedAlive, j)
					}
				}

				// Compute round marks (nobody, done, lead) over surviving takes.
				if len(rankedAlive) == 0 {
					nobodyPct = 100
				} else {
					total := marks.NoneProb
					for _, j := range rankedAlive {
						total += marks.TakeProbs[j]
					}
					if total > 0 {
						nobodyPct = probToPercent(marks.NoneProb / total)
						for _, j := range rankedAlive {
							tkIdx := collectedIdxs[j]
							takes[tkIdx].PickPct = probToPercent(marks.TakeProbs[j] / total)
						}
					} else {
						nobodyPct = 100
					}

					slices.SortFunc(rankedAlive, func(a, b int) int {
						if marks.TakeProbs[a] != marks.TakeProbs[b] {
							if marks.TakeProbs[a] > marks.TakeProbs[b] {
								return -1
							}
							return 1
						}
						ta, tb := takes[collectedIdxs[a]], takes[collectedIdxs[b]]
						if ta.SoundPct != tb.SoundPct {
							if ta.SoundPct > tb.SoundPct {
								return -1
							}
							return 1
						}
						if ta.DonePct != tb.DonePct {
							if ta.DonePct > tb.DonePct {
								return -1
							}
							return 1
						}
						return collectedIdxs[a] - collectedIdxs[b]
					})

					topJ := rankedAlive[0]
					donePct = takes[collectedIdxs[topJ]].DonePct
					topMass := marks.TakeProbs[topJ]
					secondMass := 0.0
					if len(rankedAlive) > 1 {
						secondMass = marks.TakeProbs[rankedAlive[1]]
					}
					if total > 0 {
						leadPct = probToPercent(math.Max(0, topMass-secondMass) / total)
					}
				}
			}

			round.Survivors = len(rankedAlive)
			round.NobodyPct = nobodyPct
			round.DonePct = donePct
			round.LeadPct = leadPct

			// Step 4: Rule on the round using compiled HedgePolicyTriage.
			triageRes, triageErr := HedgePolicyTriage(HedgePolicyTriageInput{
				Survivors: uint64(len(rankedAlive)),
				Nobody:    nobodyPct,
				Done:      donePct,
				Lead:      leadPct,
				DepthLeft: depthLeft,
				WidenAt:   policy.WidenAt,
				Stop:      policy.Stop,
				Clear:     policy.Clear,
			})
			if triageErr != nil {
				return result, fmt.Errorf("%w: triage: %w", ErrFariHedgeJudge, triageErr)
			}

			round.Ruling = triageRes.Ruling
			round.RulingValue = triageRes.Value
			round.RulingReason = triageRes.Reason
			round.Receipt = computeHedgeRoundReceipt(round)

			roundIdx := len(rounds)
			rounds = append(rounds, round)
			levelRoundIdxs = append(levelRoundIdxs, roundIdx)

			switch {
			case triageRes.Ruling == "grant":
				if len(rankedAlive) > 0 {
					topTkIdx := collectedIdxs[rankedAlive[0]]
					grants = append(grants, roundGrant{
						roundIdx: roundIdx,
						takeIdx:  topTkIdx,
						score:    takeNomineeScore(takes[topTkIdx], judgeMarks, rankedAlive[0]),
					})
				}
			case triageRes.Ruling == "escalate" && triageRes.Value == "next-tier":
				nextModel, ok := resolveNextTierModel(cfg, fnode.tier+1, fnode.model)
				if !ok {
					rounds[roundIdx].LadderExhausted = true
					rounds[roundIdx].RulingValue = "caller"
					rounds[roundIdx].RulingReason = "ladder exhausted"
					rounds[roundIdx].Receipt = computeHedgeRoundReceipt(rounds[roundIdx])
				} else {
					bestScore := 0.0
					for i := range takes {
						if s := float64(takes[i].SoundPct); s > bestScore {
							bestScore = s
						}
					}
					nominees = append(nominees, hedgeNominee{
						node: hedgeFrontierNode{
							anchorKind:    "round",
							anchorID:      roundID,
							baseTakeID:    fnode.baseTakeID,
							baseText:      fnode.baseText,
							tier:          fnode.tier + 1,
							model:         nextModel,
							parentReceipt: rounds[roundIdx].Receipt,
						},
						score: bestScore,
						order: len(nominees),
					})
				}
			case triageRes.Ruling == "defer" && triageRes.Value == "top" && depthLeft > 0:
				if len(rankedAlive) > 0 {
					topTkIdx := collectedIdxs[rankedAlive[0]]
					tk := takes[topTkIdx]
					nominees = append(nominees, hedgeNominee{
						node: hedgeFrontierNode{
							anchorKind:    "take",
							anchorID:      tk.ID,
							baseTakeID:    tk.ID,
							baseText:      tk.Text,
							tier:          fnode.tier,
							model:         fnode.model,
							parentReceipt: tk.Receipt,
						},
						score: takeNomineeScore(tk, judgeMarks, rankedAlive[0]),
						order: len(nominees),
					})
				}
			case triageRes.Ruling == "defer" && triageRes.Value == "keep" && depthLeft > 0:
				limit := min(keep, len(rankedAlive))
				for _, j := range rankedAlive[:limit] {
					tkIdx := collectedIdxs[j]
					tk := takes[tkIdx]
					nominees = append(nominees, hedgeNominee{
						node: hedgeFrontierNode{
							anchorKind:    "take",
							anchorID:      tk.ID,
							baseTakeID:    tk.ID,
							baseText:      tk.Text,
							tier:          fnode.tier,
							model:         fnode.model,
							parentReceipt: tk.Receipt,
						},
						score: takeNomineeScore(tk, judgeMarks, j),
						order: len(nominees),
					})
				}
			}
		}

		lastLevelRounds = levelRoundIdxs

		if len(grants) > 0 {
			slices.SortFunc(grants, func(a, b roundGrant) int {
				if a.score != b.score {
					if a.score > b.score {
						return -1
					}
					return 1
				}
				return a.roundIdx - b.roundIdx
			})
			win := grants[0]
			rounds[win.roundIdx].Won = true
			winner := rounds[win.roundIdx].Takes[win.takeIdx]
			result.Ruling = "grant"
			result.Value = "top"
			result.Reason = rounds[win.roundIdx].RulingReason
			result.Answer = winner.Text
			result.WinningTake = &winner
			result.WinningRoundID = rounds[win.roundIdx].ID
			result.Rounds = rounds
			result.UsedTickets = usedTickets
			result.RoundsRun = len(rounds)
			result.TreeRoot = computeHedgeTreeRoot(rounds)
			return result, nil
		}

		if depthLeft == 0 {
			frontier = nil
			break
		}

		slices.SortFunc(nominees, func(a, b hedgeNominee) int {
			if a.score != b.score {
				if a.score > b.score {
					return -1
				}
				return 1
			}
			return a.order - b.order
		})
		if len(nominees) > keep {
			nominees = nominees[:keep]
		}
		frontier = make([]hedgeFrontierNode, len(nominees))
		for i, nom := range nominees {
			frontier[i] = nom.node
		}
	}

	// No round granted; pick best deferred round from the final reached level if present.
	type bestDefer struct {
		roundIdx int
		takeIdx  int
		score    float64
	}
	var defers []bestDefer
	for _, rIdx := range lastLevelRounds {
		r := rounds[rIdx]
		if r.Ruling != "defer" || r.Survivors == 0 {
			continue
		}
		bestIdx := -1
		bestScore := -1.0
		for i, tk := range r.Takes {
			if tk.Denied || tk.Error != "" || tk.TimedOut || strings.TrimSpace(tk.Text) == "" {
				continue
			}
			sc := float64(tk.PickPct)*1000.0 + float64(tk.SoundPct)
			if bestIdx < 0 || sc > bestScore {
				bestIdx = i
				bestScore = sc
			}
		}
		if bestIdx >= 0 {
			defers = append(defers, bestDefer{roundIdx: rIdx, takeIdx: bestIdx, score: bestScore})
		}
	}

	result.Rounds = rounds
	result.UsedTickets = usedTickets
	result.RoundsRun = len(rounds)
	result.TreeRoot = computeHedgeTreeRoot(rounds)

	if len(defers) > 0 {
		slices.SortFunc(defers, func(a, b bestDefer) int {
			if a.score != b.score {
				if a.score > b.score {
					return -1
				}
				return 1
			}
			return a.roundIdx - b.roundIdx
		})
		best := defers[0]
		rounds[best.roundIdx].Won = true
		winner := rounds[best.roundIdx].Takes[best.takeIdx]
		result.Ruling = "defer"
		result.Value = "top"
		result.Reason = rounds[best.roundIdx].RulingReason
		result.Answer = winner.Text
		result.WinningTake = &winner
		result.WinningRoundID = rounds[best.roundIdx].ID
		result.Rounds = rounds
		return result, nil
	}

	// Fail closed on escalate / ladder exhaustion / depth spent with no viable survivor.
	result.Ruling = "escalate"
	result.Value = "caller"
	result.Reason = "no viable survivor"
	anyLadderExhausted := false
	for _, rIdx := range lastLevelRounds {
		if rounds[rIdx].LadderExhausted {
			anyLadderExhausted = true
			result.Reason = rounds[rIdx].RulingReason
			break
		}
		if rounds[rIdx].RulingReason != "" {
			result.Reason = rounds[rIdx].RulingReason
		}
	}
	if anyLadderExhausted {
		return result, fmt.Errorf("%w: %s", ErrFariHedgeLadderExhausted, result.Reason)
	}
	return result, fmt.Errorf("%w: %s", ErrFariHedgeEscalated, result.Reason)
}

func takeNomineeScore(tk FariHedgeTake, marks *decisions.HedgeRoundMarks, collectedIdx int) float64 {
	prob := 0.0
	if marks != nil && collectedIdx >= 0 && collectedIdx < len(marks.TakeProbs) {
		prob = marks.TakeProbs[collectedIdx]
	}
	return float64(tk.SoundPct) + prob*10.0 + float64(tk.DonePct)*0.01
}

func probToPercent(p float64) uint64 {
	if math.IsNaN(p) || p <= 0 {
		return 0
	}
	if p >= 1 {
		return 100
	}
	return uint64(math.Round(p * 100))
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
	if keep < 1 || depth < 1 || arms < 1 {
		return 0, errors.New("fari hedge: keep, depth, and arms must be positive")
	}
	k64 := int64(keep)
	d64 := int64(depth - 1)
	a64 := int64(arms + 1)
	if d64 > 0 && k64 > int64(capTickets)/d64 {
		return 0, fmt.Errorf("fari hedge: reserved tickets exceed cap %d", capTickets)
	}
	rounds := 1 + k64*d64
	if rounds > int64(capTickets)/a64 {
		return 0, fmt.Errorf("fari hedge: reserved tickets (%d * %d) exceed cap %d", rounds, a64, capTickets)
	}
	total := int(rounds * a64)
	if total > capTickets {
		return 0, fmt.Errorf("fari hedge: reserved tickets %d exceed cap %d", total, capTickets)
	}
	return total, nil
}

func resolveNextTierModel(cfg FariHedgeConfig, nextTier int, currentModel string) (string, bool) {
	if cfg.MaxTier > 0 && nextTier > cfg.MaxTier {
		return "", false
	}
	if cfg.EscalateModel != nil {
		next, ok := cfg.EscalateModel(nextTier, currentModel)
		next = strings.TrimSpace(next)
		if !ok || next == "" {
			return "", false
		}
		return next, true
	}
	if len(cfg.Ladder) > 0 {
		if nextTier >= len(cfg.Ladder) {
			return "", false
		}
		next := strings.TrimSpace(cfg.Ladder[nextTier])
		if next == "" {
			return "", false
		}
		return next, true
	}
	if cfg.MaxTier > 0 && nextTier <= cfg.MaxTier {
		return currentModel, true
	}
	return "", false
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
			if err != nil {
				return nex.Identity{}, nex.Public{}, err
			}
			return *provided, pub, nil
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

	var keys hedgeActorKeys
	var err error
	keys.conductorKey, keys.conductorPub, err = makeKey(cfg.ConductorKey)
	if err != nil {
		cleanup()
		return hedgeActorKeys{}, func() {}, err
	}
	keys.judgeKey, keys.judgePub, err = makeKey(cfg.JudgeKey)
	if err != nil {
		cleanup()
		return hedgeActorKeys{}, func() {}, err
	}
	keys.voiceKeys = make([]nex.Identity, arms)
	keys.voicePubs = make([]nex.Public, arms)
	for i := range arms {
		var provided *nex.Identity
		if i < len(cfg.VoiceKeys) {
			provided = &cfg.VoiceKeys[i]
		}
		keys.voiceKeys[i], keys.voicePubs[i], err = makeKey(provided)
		if err != nil {
			cleanup()
			return hedgeActorKeys{}, func() {}, err
		}
	}
	return keys, cleanup, nil
}

func askRoundVoices(
	ctx context.Context,
	cfg FariHedgeConfig,
	keys hedgeActorKeys,
	roundID int,
	depth int,
	fnode hedgeFrontierNode,
	voices []string,
) ([]FariHedgeTake, error) {
	arms := len(voices)
	takes := make([]FariHedgeTake, arms)
	var wireErrMu sync.Mutex
	var firstWireErr error
	recordWireErr := func(err error) {
		wireErrMu.Lock()
		if firstWireErr == nil {
			firstWireErr = err
		}
		wireErrMu.Unlock()
	}

	askPayloadBytes, err := json.Marshal(struct {
		Question      string `json:"question"`
		Context       string `json:"context,omitempty"`
		BaseTake      string `json:"base_take,omitempty"`
		ParentReceipt string `json:"parent_receipt,omitempty"`
		Depth         int    `json:"depth"`
		Tier          int    `json:"tier"`
	}{
		Question:      strings.TrimSpace(cfg.Question),
		Context:       strings.TrimSpace(cfg.Context),
		BaseTake:      fnode.baseText,
		ParentReceipt: fnode.parentReceipt,
		Depth:         depth,
		Tier:          fnode.tier,
	})
	if err != nil {
		return nil, err
	}
	askPayload := string(askPayloadBytes)

	var wg sync.WaitGroup
	for idx, vName := range voices {
		wg.Add(1)
		go func(vIdx int, voiceName string) {
			defer wg.Done()
			tk := FariHedgeTake{
				RoundID:    roundID,
				Depth:      depth,
				Tier:       fnode.tier,
				VoiceIndex: vIdx,
				VoiceName:  voiceName,
				Model:      fnode.model,
			}

			bundle := hedgeSHA256Hex(fmt.Sprintf("nectere/fari-hedge/v1|voice|round=%d|depth=%d|tier=%d|voice=%d|name=%s|parent=%s",
				roundID, depth, fnode.tier, vIdx, voiceName, fnode.parentReceipt))

			session, err := openFariHedgePair(bundle, keys.conductorPub, keys.voicePubs[vIdx])
			if err != nil {
				recordWireErr(err)
				takes[vIdx] = tk
				return
			}
			defer session.close()

			askFrame, askDigest, askCommitted, err := session.sendAsk(
				ctx, cfg.wireFilter, "voice", roundID, keys.conductorKey, keys.conductorPub, askPayload,
			)
			if err != nil {
				recordWireErr(err)
				takes[vIdx] = tk
				return
			}

			voiceCtx := ctx
			var voiceCancel context.CancelFunc
			if cfg.VoiceTimeout > 0 {
				voiceCtx, voiceCancel = context.WithTimeout(ctx, cfg.VoiceTimeout)
			}
			replyText, voiceErr := cfg.AskVoice(voiceCtx, FariHedgeVoiceRequest{
				Question:      strings.TrimSpace(cfg.Question),
				Context:       strings.TrimSpace(cfg.Context),
				BaseTake:      fnode.baseText,
				ParentReceipt: fnode.parentReceipt,
				RoundID:       roundID,
				Depth:         depth,
				Tier:          fnode.tier,
				VoiceIndex:    vIdx,
				VoiceName:     voiceName,
				Model:         fnode.model,
			})
			voiceTimedOut := voiceCtx.Err() != nil && ctx.Err() == nil
			if voiceCancel != nil {
				voiceCancel()
			}
			if ctx.Err() != nil {
				tk.TimedOut = true
				tk.Error = ctx.Err().Error()
				takes[vIdx] = tk
				return
			}
			if voiceErr != nil {
				tk.Error = voiceErr.Error()
				if errors.Is(voiceErr, context.DeadlineExceeded) || voiceTimedOut {
					tk.TimedOut = true
				}
				takes[vIdx] = tk
				return
			}
			if strings.TrimSpace(replyText) == "" {
				tk.Error = "empty voice reply"
				takes[vIdx] = tk
				return
			}

			repFrame, repDigest, repCommitted, err := session.sendReply(
				ctx, cfg.wireFilter, "voice", roundID, keys.voiceKeys[vIdx], keys.voicePubs[vIdx], askFrame.ID, replyText,
			)
			if err != nil {
				recordWireErr(err)
				takes[vIdx] = tk
				return
			}

			receipt := hedgeSHA256Hex(fmt.Sprintf("take|%s|%s|%s|%s|%s",
				repFrame.ID, repFrame.Root, fnode.parentReceipt, askDigest, repDigest))
			tk.Text = replyText
			tk.Receipt = receipt
			tk.Exchange = &FariHedgeExchange{
				Role:           "voice",
				Actor:          voiceName,
				CallID:         session.callID,
				Bundle:         bundle,
				AskFrameID:     askFrame.ID,
				ReplyFrameID:   repFrame.ID,
				StreamRoot:     repFrame.Root,
				AskDigest:      askDigest,
				ReplyDigest:    repDigest,
				AskCommitted:   askCommitted,
				ReplyCommitted: repCommitted,
				Receipt:        receipt,
			}
			takes[vIdx] = tk
		}(idx, vName)
	}
	wg.Wait()

	if firstWireErr != nil {
		return takes, firstWireErr
	}
	return takes, nil
}

func runRoundJudge(
	ctx context.Context,
	cfg FariHedgeConfig,
	keys hedgeActorKeys,
	roundID int,
	depth int,
	fnode hedgeFrontierNode,
	judgeIn decisions.HedgeRoundInput,
	takes []FariHedgeTake,
) (decisions.HedgeRoundMarks, *FariHedgeExchange, error) {
	var takeReceipts strings.Builder
	for _, tk := range takes {
		if tk.Receipt != "" {
			if takeReceipts.Len() > 0 {
				takeReceipts.WriteByte(',')
			}
			takeReceipts.WriteString(tk.Receipt)
		}
	}

	bundle := hedgeSHA256Hex(fmt.Sprintf("nectere/fari-hedge/v1|judge|round=%d|depth=%d|tier=%d|parent=%s|takes=%s",
		roundID, depth, fnode.tier, fnode.parentReceipt, takeReceipts.String()))

	session, err := openFariHedgePair(bundle, keys.conductorPub, keys.judgePub)
	if err != nil {
		return decisions.HedgeRoundMarks{}, nil, &hedgeWireError{err: err}
	}
	defer session.close()

	askBytes, err := json.Marshal(judgeIn)
	if err != nil {
		return decisions.HedgeRoundMarks{}, nil, err
	}

	askFrame, askDigest, askCommitted, err := session.sendAsk(
		ctx, cfg.wireFilter, "judge", roundID, keys.conductorKey, keys.conductorPub, string(askBytes),
	)
	if err != nil {
		return decisions.HedgeRoundMarks{}, nil, &hedgeWireError{err: err}
	}

	judgeCtx := ctx
	var judgeCancel context.CancelFunc
	if cfg.JudgeTimeout > 0 {
		judgeCtx, judgeCancel = context.WithTimeout(ctx, cfg.JudgeTimeout)
	}
	marks, judgeErr := cfg.Judge(judgeCtx, judgeIn)
	if judgeCancel != nil {
		judgeCancel()
	}
	if judgeErr != nil {
		return decisions.HedgeRoundMarks{}, nil, judgeErr
	}
	if err := validateHedgeRoundMarks(marks, len(judgeIn.Takes)); err != nil {
		return decisions.HedgeRoundMarks{}, nil, err
	}

	marksBytes, err := json.Marshal(marks)
	if err != nil {
		return decisions.HedgeRoundMarks{}, nil, err
	}
	repFrame, repDigest, repCommitted, err := session.sendReply(
		ctx, cfg.wireFilter, "judge", roundID, keys.judgeKey, keys.judgePub, askFrame.ID, string(marksBytes),
	)
	if err != nil {
		return decisions.HedgeRoundMarks{}, nil, &hedgeWireError{err: err}
	}

	receipt := hedgeSHA256Hex(fmt.Sprintf("judge|%s|%s|%s|%s|%s",
		repFrame.ID, repFrame.Root, fnode.parentReceipt, askDigest, repDigest))
	ex := &FariHedgeExchange{
		Role:           "judge",
		Actor:          "judge",
		CallID:         session.callID,
		Bundle:         bundle,
		AskFrameID:     askFrame.ID,
		ReplyFrameID:   repFrame.ID,
		StreamRoot:     repFrame.Root,
		AskDigest:      askDigest,
		ReplyDigest:    repDigest,
		AskCommitted:   askCommitted,
		ReplyCommitted: repCommitted,
		Receipt:        receipt,
	}
	return marks, ex, nil
}

func validateHedgeRoundMarks(m decisions.HedgeRoundMarks, takeCount int) error {
	if len(m.SoundProbs) != takeCount || len(m.DoneProbs) != takeCount || len(m.TakeProbs) != takeCount {
		return fmt.Errorf("judge returned mismatched slice lengths (%d,%d,%d) for %d takes",
			len(m.SoundProbs), len(m.DoneProbs), len(m.TakeProbs), takeCount)
	}
	checkProb := func(name string, v float64) error {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
			return fmt.Errorf("judge returned invalid %s=%v", name, v)
		}
		return nil
	}
	if err := checkProb("none_prob", m.NoneProb); err != nil {
		return err
	}
	for i := range takeCount {
		if err := checkProb("sound_prob", m.SoundProbs[i]); err != nil {
			return err
		}
		if err := checkProb("done_prob", m.DoneProbs[i]); err != nil {
			return err
		}
		if err := checkProb("take_prob", m.TakeProbs[i]); err != nil {
			return err
		}
	}
	return nil
}

type fariHedgePairSession struct {
	wire   *link.Mesh
	callID string
	sA     *fari.Stream
	sB     *fari.Stream
}

func openFariHedgePair(bundle string, pubA, pubB nex.Public) (*fariHedgePairSession, error) {
	var wire *link.Mesh
	var callID string
	var err error
	if link.Available {
		wire, callID, err = link.NewPair(fari.PrefixV1)
		if err != nil {
			return nil, err
		}
	} else {
		callID = hedgeSHA256Hex("call|" + bundle)
	}
	sA, err := fari.NewV1(callID, bundle, pubA, pubB)
	if err != nil {
		if wire != nil {
			_ = wire.Close()
		}
		return nil, err
	}
	sB, err := fari.NewV1(callID, bundle, pubA, pubB)
	if err != nil {
		if wire != nil {
			_ = wire.Close()
		}
		return nil, err
	}
	return &fariHedgePairSession{wire: wire, callID: callID, sA: sA, sB: sB}, nil
}

func (s *fariHedgePairSession) close() {
	if s != nil && s.wire != nil {
		_ = s.wire.Close()
	}
}

func (s *fariHedgePairSession) sendAsk(
	ctx context.Context,
	filter func(role string, roundID int, raw []byte) ([]byte, error),
	role string,
	roundID int,
	keyA nex.Identity,
	pubA nex.Public,
	text string,
) (fari.Frame, string, bool, error) {
	tokens, digest, committed, wireText, err := encodeFariHedgePayload(text)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	raw, signedFrame, err := s.sA.SignAs(pubA.ID(), keyA, "say", tokens, "")
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	if filter != nil {
		raw, err = filter(role+":ask", roundID, raw)
		if err != nil {
			return fari.Frame{}, "", false, err
		}
	}
	if s.wire != nil {
		raw, err = s.wire.Send(ctx, 0, 1, raw)
		if err != nil {
			return fari.Frame{}, "", false, err
		}
	}
	opened, err := s.sB.Open(pubA.ID(), raw)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	if opened.Root != signedFrame.Root || opened.ID != signedFrame.ID {
		return fari.Frame{}, "", false, errors.New("fari hedge: stream root mismatch on ask")
	}
	decoded, err := decodeFariUTF8Tokens(opened.Tokens)
	if err != nil || decoded != wireText {
		return fari.Frame{}, "", false, errors.New("fari hedge: decoded ask payload mismatch")
	}
	return opened, digest, committed, nil
}

func (s *fariHedgePairSession) sendReply(
	ctx context.Context,
	filter func(role string, roundID int, raw []byte) ([]byte, error),
	role string,
	roundID int,
	keyB nex.Identity,
	pubB nex.Public,
	askFrameID string,
	text string,
) (fari.Frame, string, bool, error) {
	tokens, digest, committed, wireText, err := encodeFariHedgePayload(text)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	raw, signedFrame, err := s.sB.SignAs(pubB.ID(), keyB, "refer", tokens, askFrameID)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	if filter != nil {
		raw, err = filter(role+":reply", roundID, raw)
		if err != nil {
			return fari.Frame{}, "", false, err
		}
	}
	if s.wire != nil {
		raw, err = s.wire.Send(ctx, 1, 0, raw)
		if err != nil {
			return fari.Frame{}, "", false, err
		}
	}
	opened, err := s.sA.Open(pubB.ID(), raw)
	if err != nil {
		return fari.Frame{}, "", false, err
	}
	if opened.Root != signedFrame.Root || opened.ID != signedFrame.ID {
		return fari.Frame{}, "", false, errors.New("fari hedge: stream root mismatch on reply")
	}
	decoded, err := decodeFariUTF8Tokens(opened.Tokens)
	if err != nil || decoded != wireText {
		return fari.Frame{}, "", false, errors.New("fari hedge: decoded reply payload mismatch")
	}
	return opened, digest, committed, nil
}

func encodeFariHedgePayload(text string) (tokens []uint16, digest string, committed bool, wireText string, err error) {
	if !utf8.ValidString(text) {
		return nil, "", false, "", errors.New("fari hedge: payload must be valid UTF-8")
	}
	if text == "" {
		return nil, "", false, "", errors.New("fari hedge: payload must be non-empty")
	}
	sum := sha256.Sum256([]byte(text))
	digest = "sha256:" + hex.EncodeToString(sum[:])
	wireText = text
	if len(text) > fari.MaxTokensV1 {
		wireText = digest
		committed = true
	}
	tokens = make([]uint16, len(wireText))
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
