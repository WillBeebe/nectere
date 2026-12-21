package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	// DefaultSupervisorModel uses dynamic Flash Lite (with quota spillover to flash-next)
	// for fast, ultra-low-cost ask_question interception.
	DefaultSupervisorModel = "flash-lite"

	maxRetainedMapClearLen = 256
)

func clearOrShrinkMap[K comparable, V any](m map[K]V) map[K]V {
	if len(m) > maxRetainedMapClearLen {
		return make(map[K]V)
	}
	clear(m)
	return m
}

// PromptSource supplies detached snapshots of supervised conversations.
// Observe is not called under runtime supervisor locks.
type PromptSource interface {
	Observe(context.Context) PromptSnapshot
}

// PromptCommands receives supervision intents emitted by HostPromptSupervisor.
type PromptCommands interface {
	Apply(context.Context, PromptCommand)
}

// AskQuestionFunc answers ask_question prompts for a supervised worker conversation.
type AskQuestionFunc func(context.Context, SupervisedMember, lsclient.WaitingStep) ([]lsclient.AskQuestionEntry, string)

type PromptSnapshot struct {
	Now       time.Time
	HasActive bool
	Members   []SupervisedMember
}

type SupervisedMember struct {
	SwarmID                 string
	SwarmGoal               string
	MemberName              string
	ConvID                  string
	PermissionPolicy        string
	ActiveTaskName          string
	SwarmPolicyMode         string
	WorkspaceURIs           []string
	AnnealStepThreshold     uint32
	TaperMinSteps           int
	TaperCheckIntervalSteps int
	StepAnnealCandidate     bool
	TaperEligible           bool
}

type PromptCommandKind uint8

const (
	PromptFlushSwitches PromptCommandKind = iota + 1
	PromptTouchSubtree
	PromptTouchMember
	PromptMarkAnneal
	PromptTriggerStepTaper
	PromptRecordAttention
	PromptRecordResolution
	PromptJevPermissionEval
	PromptJevAskQuestion
)

type PromptCommand struct {
	Kind                                 PromptCommandKind
	SwarmID, Member, Conversation        string
	Now                                  time.Time
	StepCount                            uint32
	Attention                            model.AttentionEvent
	PermissionResolved, QuestionResolved bool
	Supervised                           SupervisedMember
	Trajectory                           lsclient.TrajectorySummary
	WaitingStep                          lsclient.WaitingStep
	PermissionDecision                   coordinator.PermissionDecision
	StepKey                              string
	EscalatedStrict, HandledOK           bool
	Answers                              []lsclient.AskQuestionEntry
	AnswerSource                         string
}

// PromptStatus is a detached snapshot of active handled waiting steps.
type PromptStatus struct {
	HandledSteps map[string]bool
}

// HostPromptSupervisor handles strictly host-level prompt and step supervision:
//   - permission prompt resolution (yolo / bounded_research / strict)
//   - ask_question routing (strict attention or Flash Lite Q&A callback)
//   - LS StepCount progress bumps, step-count annealing marks, and mid-task taper/compact triggers
//
// It performs zero wall-clock witness/active/ready-starvation/ghost-working/quiescence polling
// and zero time-authorized witness swaps or task cancellations.
type HostPromptSupervisor struct {
	source          PromptSource
	commands        PromptCommands
	askQuestionFn   AskQuestionFunc
	annealThreshold uint32
	activeSwarm     atomic.Bool
	ls              host.Supervision
	pollInterval    time.Duration

	tickMu             sync.Mutex
	closed             bool
	mu                 sync.Mutex
	handledSteps       map[string][32]byte
	lastStepCount      map[string]uint32 // key: swarmID + ":" + convID
	sem                chan struct{}
	lastTrajErrLogNano atomic.Int64
	wg                 sync.WaitGroup
	stopCtx            context.Context
	stopCancel         context.CancelFunc
	stopCh             chan struct{}
	doneCh             chan struct{}
	started            bool
}

func NewHostPromptSupervisor(
	source PromptSource,
	commands PromptCommands,
	ls host.Supervision,
	pollInterval time.Duration,
	askQuestionFn AskQuestionFunc,
	annealThreshold uint32,
) *HostPromptSupervisor {
	if ls != nil {
		if rv := reflect.ValueOf(ls); rv.Kind() == reflect.Ptr && rv.IsNil() {
			ls = nil
		}
	}
	if pollInterval <= 0 {
		pollInterval = 800 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &HostPromptSupervisor{
		source:          source,
		commands:        commands,
		askQuestionFn:   askQuestionFn,
		annealThreshold: annealThreshold,
		ls:              ls,
		pollInterval:    pollInterval,
		handledSteps:    make(map[string][32]byte),
		lastStepCount:   make(map[string]uint32),
		sem:             make(chan struct{}, 64),
		stopCtx:         ctx,
		stopCancel:      cancel,
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}
}

func (s *HostPromptSupervisor) SetAskQuestionHandler(fn AskQuestionFunc) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.askQuestionFn = fn
	s.mu.Unlock()
}

func (s *HostPromptSupervisor) Start() {
	if s == nil || s.ls == nil {
		return
	}
	s.mu.Lock()
	if s.started || s.closed {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()

	go func() {
		defer close(s.doneCh)
		idleInterval := s.pollInterval
		maxIdleInterval := s.pollInterval * 4
		if maxIdleInterval > 5*time.Second {
			maxIdleInterval = 5 * time.Second
		}
		if maxIdleInterval < s.pollInterval {
			maxIdleInterval = s.pollInterval
		}
		timer := time.NewTimer(idleInterval)
		defer timer.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-timer.C:
				activeWork := s.Tick()
				if activeWork || s.activeSwarm.Load() {
					idleInterval = s.pollInterval
				} else {
					idleInterval *= 2
					if idleInterval > maxIdleInterval {
						idleInterval = maxIdleInterval
					}
				}
				timer.Reset(idleInterval)
			}
		}
	}()
}

// Stop closes admission, cancels in-flight host calls, then joins the loop and
// all scheduled async handlers.
func (s *HostPromptSupervisor) Stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.stopCancel()
		close(s.stopCh)
	}
	started := s.started
	s.mu.Unlock()
	if started {
		<-s.doneCh
	}
	s.tickMu.Lock()
	s.tickMu.Unlock()
	s.wg.Wait()
}

func (s *HostPromptSupervisor) Status() PromptStatus {
	if s == nil {
		return PromptStatus{HandledSteps: map[string]bool{}}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	handled := make(map[string]bool, len(s.handledSteps))
	for key := range s.handledSteps {
		handled[key] = true
	}
	return PromptStatus{HandledSteps: handled}
}

// Join waits for already scheduled asynchronous prompt commands.
func (s *HostPromptSupervisor) Join() {
	if s == nil {
		return
	}
	s.wg.Wait()
}

// Go spawns fn tracked by the supervisor waitgroup with the supervisor stop context.
func (s *HostPromptSupervisor) Go(fn func(context.Context)) {
	if s == nil || fn == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ctx := s.stopCtx
		if ctx == nil {
			ctx = context.Background()
		}
		fn(ctx)
	}()
}

// Wait blocks until all goroutines tracked by the supervisor waitgroup complete.
func (s *HostPromptSupervisor) Wait() {
	if s == nil {
		return
	}
	s.wg.Wait()
}

func closedPermissionPolicy(policy string) string {
	in := DefaultDecideClosedPermissionPolicyInput()
	if len(policy) <= 2048 {
		in.Policy = policy
	} else {
		in.Policy = "__invalid__"
	}
	res, err := DecideClosedPermissionPolicy(in)
	if err != nil {
		return "other"
	}
	return res
}

func strictStepBinding(target SupervisedMember, ws lsclient.WaitingStep) [32]byte {
	if target.PermissionPolicy != schema.PermissionPolicyStrict {
		return [32]byte{}
	}
	input, _ := json.Marshal([]any{target.SwarmID, target.MemberName, target.ConvID, target.ActiveTaskName, ws.TrajectoryID, ws.Kind, ws.PermissionSpec, ws.Questions})
	return sha256.Sum256(input)
}

func (s *HostPromptSupervisor) Tick() bool {
	if s == nil {
		return false
	}
	s.tickMu.Lock()
	defer s.tickMu.Unlock()
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed || s.source == nil {
		return false
	}

	if s.commands != nil {
		s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptFlushSwitches})
	}
	snapshot := s.source.Observe(s.stopCtx)
	now := snapshot.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.activeSwarm.Store(snapshot.HasActive)

	targets := snapshot.Members
	if len(targets) == 0 {
		s.mu.Lock()
		s.handledSteps = clearOrShrinkMap(s.handledSteps)
		s.lastStepCount = clearOrShrinkMap(s.lastStepCount)
		s.mu.Unlock()
		return false
	}

	if s.ls == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(s.stopCtx, 20*time.Second)
	defer cancel()

	summaries, err := s.ls.GetAllCascadeTrajectories(ctx)
	if err != nil {
		nowNano := now.UnixNano()
		prev := s.lastTrajErrLogNano.Load()
		if nowNano-prev >= int64(15*time.Second) && s.lastTrajErrLogNano.CompareAndSwap(prev, nowNano) {
			log.Printf("[nectere/prompt_supervisor] poll_trajectories error=%v", err)
		}
		telemetry.Default().Emit(telemetry.Event{
			Component: "prompt_supervisor",
			Action:    "poll_trajectories",
			Outcome:   telemetry.ClassifyMCPError(err),
		})
		return true
	}

	byConv := make(map[string][]SupervisedMember, len(targets))
	activeConvs := make(map[string]bool, len(targets))
	waitingStrict := make(map[string]bool)
	activeSwarmConvKeys := make(map[string]bool, len(targets))

	for _, t := range targets {
		scKey := t.SwarmID + ":" + t.ConvID
		activeSwarmConvKeys[scKey] = true
		byConv[t.ConvID] = append(byConv[t.ConvID], t)
		activeConvs[t.ConvID] = true

		if sum, ok := summaries[t.ConvID]; ok {
			if !sum.Killed {
				s.mu.Lock()
				prev, seen := s.lastStepCount[scKey]
				if !seen {
					s.lastStepCount[scKey] = sum.StepCount
					s.mu.Unlock()
				} else if sum.StepCount > prev {
					s.lastStepCount[scKey] = sum.StepCount
					s.mu.Unlock()
					if s.commands != nil {
						s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptTouchSubtree, SwarmID: t.SwarmID, Now: now})
						s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptTouchMember, SwarmID: t.SwarmID, Member: t.MemberName, Conversation: t.ConvID, Now: now})
					}
				} else {
					s.mu.Unlock()
				}

				stepThresh := t.AnnealStepThreshold
				if stepThresh == 0 {
					stepThresh = s.annealThreshold
				}
				if t.StepAnnealCandidate && sum.StepCount >= stepThresh && s.commands != nil {
					s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptMarkAnneal, SwarmID: t.SwarmID, Member: t.MemberName, Conversation: t.ConvID, StepCount: sum.StepCount})
				}
				if t.TaperEligible && s.commands != nil && (IsComlinkConvID(t.ConvID) || (len(sum.WaitingSteps) == 0 &&
					strings.Contains(strings.ToUpper(sum.Status), "RUNNING"))) {
					s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptTriggerStepTaper, Supervised: t, Trajectory: sum})
				}
			}
		} else if t.TaperEligible && s.commands != nil && IsComlinkConvID(t.ConvID) {
			s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptTriggerStepTaper, Supervised: t})
		}
	}

	for cid, sum := range summaries {
		matchedTargets := byConv[cid]
		if len(matchedTargets) == 0 {
			if sum.ParentConversationID != "" {
				matchedTargets = byConv[sum.ParentConversationID]
			}
			if len(matchedTargets) == 0 && sum.RootConversationID != "" {
				matchedTargets = byConv[sum.RootConversationID]
			}
		}
		if len(matchedTargets) > 0 {
			activeConvs[cid] = true
		}
		if len(matchedTargets) == 0 || len(sum.WaitingSteps) == 0 {
			continue
		}
		target := matchedTargets[len(matchedTargets)-1]

		for _, ws := range sum.WaitingSteps {
			activeConvs[ws.ConversationID] = true
			stepKey := fmt.Sprintf("%s:%d", ws.ConversationID, ws.StepIndex)
			binding := strictStepBinding(target, ws)
			if binding != ([32]byte{}) {
				waitingStrict[stepKey] = true
			}
			s.mu.Lock()
			if seen, ok := s.handledSteps[stepKey]; ok && seen == binding {
				s.mu.Unlock()
				continue
			}
			s.handledSteps[stepKey] = binding
			s.mu.Unlock()

			switch ws.Kind {
			case "permission":
				if target.PermissionPolicy == schema.PermissionPolicyStrict {
					dec := coordinator.EvaluatePermission(target.PermissionPolicy, ws)
					if dec.Allow {
						s.dispatchAsync(stepKey, target, ws, false)
						continue
					}
					if s.commands != nil {
						s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptJevPermissionEval, Supervised: target, WaitingStep: ws, PermissionDecision: dec, StepKey: stepKey, EscalatedStrict: true, HandledOK: false})
						rawSpec, _ := json.Marshal(ws.PermissionSpec)
						s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptRecordAttention, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, Attention: model.AttentionEvent{
							ID:             stepKey,
							TaskName:       target.ActiveTaskName,
							MemberName:     target.MemberName,
							ConversationID: ws.ConversationID,
							TrajectoryID:   ws.TrajectoryID,
							StepIndex:      ws.StepIndex,
							Kind:           "pending_permission",
							Summary:        fmt.Sprintf("@%s waiting for manual permission approval (step #%d)", target.MemberName, ws.StepIndex),
							Detail:         string(rawSpec),
							Pending:        true,
						}})
					}
					telemetry.Default().Emit(telemetry.Event{
						Component: "prompt_supervisor",
						Action:    "permission_resolved",
						Outcome:   "strict_pending",
						Extra:     map[string]string{"policy": schema.PermissionPolicyStrict, "decision": "pending_manual"},
					})
					continue
				}
				s.dispatchAsync(stepKey, target, ws, false)

			case "ask_question":
				if target.PermissionPolicy == schema.PermissionPolicyStrict {
					if s.commands != nil {
						qJSON, _ := json.Marshal(ws.Questions)
						qNoun := "questions"
						if len(ws.Questions) == 1 {
							qNoun = "question"
						}
						s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptRecordAttention, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, Attention: model.AttentionEvent{
							ID:             stepKey,
							TaskName:       target.ActiveTaskName,
							MemberName:     target.MemberName,
							ConversationID: ws.ConversationID,
							TrajectoryID:   ws.TrajectoryID,
							StepIndex:      ws.StepIndex,
							Kind:           "pending_question",
							Summary:        fmt.Sprintf("@%s asked %d %s (step #%d)", target.MemberName, len(ws.Questions), qNoun, ws.StepIndex),
							Detail:         string(qJSON),
							Questions:      ws.Questions,
							Pending:        true,
						}})
					}
					telemetry.Default().Emit(telemetry.Event{
						Component: "prompt_supervisor",
						Action:    "question_answered",
						Outcome:   "strict_pending",
						Extra:     map[string]string{"policy": schema.PermissionPolicyStrict},
					})
					continue
				}
				s.dispatchAsync(stepKey, target, ws, true)
			}
		}
	}

	s.mu.Lock()
	for scKey := range s.lastStepCount {
		if !activeSwarmConvKeys[scKey] {
			delete(s.lastStepCount, scKey)
		}
	}
	for stepKey, binding := range s.handledSteps {
		cid := stepKey
		if idx := strings.LastIndexByte(stepKey, ':'); idx > 0 {
			cid = stepKey[:idx]
		}
		if !activeConvs[cid] || (binding != ([32]byte{}) && !waitingStrict[stepKey]) {
			delete(s.handledSteps, stepKey)
		}
	}
	s.mu.Unlock()

	return true
}

func (s *HostPromptSupervisor) dispatchAsync(stepKey string, target SupervisedMember, ws lsclient.WaitingStep, isQuestion bool) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		case <-s.stopCtx.Done():
			s.mu.Lock()
			delete(s.handledSteps, stepKey)
			s.mu.Unlock()
			return
		}

		timeout := 15 * time.Second
		if isQuestion {
			timeout = 90 * time.Second
		}
		stepCtx, cancel := context.WithTimeout(s.stopCtx, timeout)
		defer cancel()

		if !isQuestion {
			start := time.Now()
			policyTok := closedPermissionPolicy(target.PermissionPolicy)
			dec := coordinator.EvaluatePermission(target.PermissionPolicy, ws)
			err := s.ls.HandlePermission(stepCtx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction)
			if s.commands != nil {
				s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptJevPermissionEval, Supervised: target, WaitingStep: ws, PermissionDecision: dec, StepKey: stepKey, EscalatedStrict: false, HandledOK: err == nil})
			}
			if err == nil {
				action := "ALLOWED"
				decision := "allowed"
				if !dec.Allow {
					action = "DENIED"
					decision = "denied"
				}
				telemetry.Default().Emit(telemetry.Event{
					Component:  "prompt_supervisor",
					Action:     "permission_resolved",
					Outcome:    "ok",
					DurationMs: time.Since(start).Milliseconds(),
					Extra:      map[string]string{"policy": policyTok, "decision": decision},
				})
				if s.commands != nil {
					s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptRecordResolution, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, PermissionResolved: true, QuestionResolved: false, Attention: model.AttentionEvent{
						ID:             stepKey,
						MemberName:     target.MemberName,
						ConversationID: ws.ConversationID,
						TrajectoryID:   ws.TrajectoryID,
						StepIndex:      ws.StepIndex,
						Kind:           "permission_resolved",
						Summary:        fmt.Sprintf("%s @%s permission step #%d (%s)", action, target.MemberName, ws.StepIndex, target.PermissionPolicy),
						Detail:         dec.Reason,
					}})
				}
				return
			}
			telemetry.Default().Emit(telemetry.Event{
				Component:  "prompt_supervisor",
				Action:     "permission_resolved",
				Outcome:    telemetry.ClassifyMCPError(err),
				DurationMs: time.Since(start).Milliseconds(),
				Extra:      map[string]string{"policy": policyTok},
			})
		} else {
			start := time.Now()
			s.mu.Lock()
			qaFn := s.askQuestionFn
			s.mu.Unlock()
			var (
				answers []lsclient.AskQuestionEntry
				source  string
			)
			if qaFn != nil {
				answers, source = qaFn(stepCtx, target, ws)
			} else {
				answers, source = deterministicAskQuestionFallback(ws.Questions), "deterministic_fallback"
			}
			err := s.ls.HandleAskQuestion(stepCtx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, answers)
			if s.commands != nil {
				s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptJevAskQuestion, Supervised: target, WaitingStep: ws, Answers: answers, AnswerSource: source})
			}
			if err == nil {
				telemetry.Default().Emit(telemetry.Event{
					Component:  "prompt_supervisor",
					Action:     "question_answered",
					Outcome:    "ok",
					DurationMs: time.Since(start).Milliseconds(),
					Extra:      map[string]string{"source": source},
				})
				ansJSON, _ := json.Marshal(answers)
				if s.commands != nil {
					s.commands.Apply(s.stopCtx, PromptCommand{Kind: PromptRecordResolution, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, PermissionResolved: false, QuestionResolved: true, Attention: model.AttentionEvent{
						ID:             stepKey,
						MemberName:     target.MemberName,
						ConversationID: ws.ConversationID,
						TrajectoryID:   ws.TrajectoryID,
						StepIndex:      ws.StepIndex,
						Kind:           "question_answered",
						Summary:        fmt.Sprintf("Coordinator answered %d question(s) for @%s (step #%d)", len(answers), target.MemberName, ws.StepIndex),
						Detail:         string(ansJSON),
					}})
				}
				return
			}
			telemetry.Default().Emit(telemetry.Event{
				Component:  "prompt_supervisor",
				Action:     "question_answered",
				Outcome:    telemetry.ClassifyMCPError(err),
				DurationMs: time.Since(start).Milliseconds(),
				Extra:      map[string]string{"source": source},
			})
		}

		s.mu.Lock()
		delete(s.handledSteps, stepKey)
		s.mu.Unlock()
	}()
}

func deterministicAskQuestionFallback(questions []lsclient.AskQuestionEntry) []lsclient.AskQuestionEntry {
	out := make([]lsclient.AskQuestionEntry, len(questions))
	copy(out, questions)
	for i := range out {
		if len(out[i].SelectedOptionIDs) == 0 && strings.TrimSpace(out[i].WriteInResponse) == "" {
			if len(out[i].Options) > 0 {
				out[i].SelectedOptionIDs = []string{out[i].Options[0].ID}
			} else {
				out[i].WriteInResponse = "Proceed autonomously with the recommended approach aligned to the swarm goal."
			}
		}
	}
	return out
}
