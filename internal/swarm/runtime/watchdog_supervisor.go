package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
)

func (w *Watchdog) swarmLock(swarmID string) *sync.Mutex {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	lk := w.swarmLocks[swarmID]
	if lk == nil {
		lk = &sync.Mutex{}
		w.swarmLocks[swarmID] = lk
	}
	return lk
}

func (w *Watchdog) ensureSupervisorConv(ctx context.Context, target WatchedMember) (string, string, string, bool, error) {
	creation := w.supervisorCreateLock(target.SwarmID)
	creation.Lock()
	defer creation.Unlock()
	w.coordMu.Lock()
	if cid, ok := w.coordConvs[target.SwarmID]; ok && cid != "" {
		enum, label := w.coordModel, w.coordModelLabel
		w.coordMu.Unlock()
		return cid, enum, label, false, nil
	}
	w.coordMu.Unlock()
	resolved, err := w.resolveSupervisor(ctx)
	if err != nil {
		resolved, err = w.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel)
		if err != nil {
			return "", "", "", false, err
		}
	}
	cid, err := w.ls.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      schema.DefaultCoordinatorAgent,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  target.WorkspaceURIs,
		Tags:           []string{"nectere", "nexum-swarm-supervisor", "swarm:" + target.SwarmID},
		Title:          fmt.Sprintf("[Nectere Supervisor] %s", shortStr(target.SwarmID, 12)),
	})
	if err != nil {
		if lsclient.IsRateLimitErr(err) && w.commands != nil {
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: ModelRateLimited, ModelEnum: resolved.Enum, ModelLabel: resolved.Label})
		}
		return "", "", "", false, err
	}
	w.coordMu.Lock()
	w.coordConvs[target.SwarmID] = cid
	w.coordModel = resolved.Enum
	w.coordModelLabel = resolved.Label
	w.coordMu.Unlock()
	w.commands.Apply(w.stopCtx, WatchCommand{Kind: SupervisorStarted, SwarmID: target.SwarmID, Conversation: cid})
	return cid, resolved.Enum, resolved.Label, true, nil
}

type watchdogAnswerReply struct {
	Answers []struct {
		QuestionIndex     int      `json:"question_index"`
		SelectedOptionIDs []string `json:"selected_option_ids"`
		WriteInResponse   string   `json:"write_in_response"`
	} `json:"answers"`
}

func (w *Watchdog) AnswerWorkerQuestions(ctx context.Context, target WatchedMember, ws lsclient.WaitingStep) []lsclient.AskQuestionEntry {
	answers, _ := w.answerWorkerQuestionsWithSource(ctx, target, ws)
	return answers
}

func (w *Watchdog) answerWorkerQuestionsWithSource(ctx context.Context, target WatchedMember, ws lsclient.WaitingStep) ([]lsclient.AskQuestionEntry, string) {
	out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
	copy(out, ws.Questions)
	source := "deterministic_fallback"

	cid, modelEnum, modelLabel, created, err := w.ensureSupervisorConv(ctx, target)
	if err == nil && cid != "" {
		// Refresh modelEnum per turn on an existing supervisor conversation so live
		// Flash Lite quota depletion spills over immediately to flash-next.
		if !created {
			if refreshed, rErr := w.resolveSupervisor(ctx); rErr == nil && refreshed.Enum != "" {
				modelEnum = refreshed.Enum
				modelLabel = refreshed.Label
				w.coordMu.Lock()
				w.coordModel = refreshed.Enum
				w.coordModelLabel = refreshed.Label
				w.coordMu.Unlock()
			}
		}

		prompt := PrepareSupervisorPrompt(target.SwarmID, target.SwarmGoal, target.MemberName, ws.Questions)

		slk := w.swarmLock(target.SwarmID)
		runTurn := func(planModel string) (string, error) {
			slk.Lock()
			defer slk.Unlock()
			msgID := fmt.Sprintf("nectere-supervise-%s-%s-%d-%s", target.SwarmID, ws.ConversationID, ws.StepIndex, sanitizeName(planModel))
			if sErr := w.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID:       cid,
				Prompt:          prompt,
				PlanModel:       planModel,
				ClientMessageID: msgID,
			}); sErr != nil {
				if lsclient.IsRateLimitErr(sErr) && w.commands != nil {
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: ModelRateLimited, ModelEnum: planModel, ModelLabel: ""})
				}
				return "", sErr
			}
			if _, wErr := w.ls.WaitForConversationFullyIdle(ctx, cid, true); wErr != nil {
				return "", wErr
			}
			snap, snapErr := w.ls.GetCascadeTrajectory(ctx, cid)
			if snapErr != nil {
				return "", snapErr
			}
			if snap != nil {
				return snap.LastReply, nil
			}
			return "", nil
		}
		applyAnswers := func(reply string) bool {
			jsonStr := extractJSON(reply)
			if jsonStr == "" {
				return false
			}
			var parsed watchdogAnswerReply
			if json.Unmarshal([]byte(jsonStr), &parsed) != nil || len(parsed.Answers) == 0 {
				return false
			}
			applied := false
			for _, a := range parsed.Answers {
				if a.QuestionIndex >= 0 && a.QuestionIndex < len(out) {
					if len(a.SelectedOptionIDs) > 0 || strings.TrimSpace(a.WriteInResponse) != "" {
						out[a.QuestionIndex].SelectedOptionIDs = a.SelectedOptionIDs
						out[a.QuestionIndex].WriteInResponse = a.WriteInResponse
						applied = true
					}
				}
			}
			return applied
		}

		initialIsLite := w.isLite(modelLabel, modelEnum)
		reply, turnErr := runTurn(modelEnum)
		if turnErr != nil {
			if initialIsLite {
				if fb, fbErr := w.ls.ResolveModel(ctx, "flash-next"); fbErr == nil && fb.Enum != "" && fb.Enum != modelEnum {
					if retryReply, retryErr := runTurn(fb.Enum); retryErr == nil && applyAnswers(retryReply) {
						source = "supervisor_spillover"
					}
				}
			}
		} else if applyAnswers(reply) {
			source = "supervisor_primary"
		} else {
			if coordRes, cErr := w.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel); cErr == nil && coordRes.Enum != "" && coordRes.Enum != modelEnum {
				if retryReply, retryErr := runTurn(coordRes.Enum); retryErr == nil && applyAnswers(retryReply) {
					source = "supervisor_coord_retry"
				}
			}
		}
	}

	// Deterministic non-empty fallback so a worker never stalls.
	for i := range out {
		if len(out[i].SelectedOptionIDs) == 0 && strings.TrimSpace(out[i].WriteInResponse) == "" {
			source = "deterministic_fallback"
			if len(out[i].Options) > 0 {
				out[i].SelectedOptionIDs = []string{out[i].Options[0].ID}
			} else {
				out[i].WriteInResponse = "Proceed autonomously with the recommended approach aligned to the swarm goal."
			}
		}
	}
	w.commands.Apply(w.stopCtx, WatchCommand{Kind: JevAskQuestion, Watched: target, WaitingStep: ws, Answers: out, AnswerSource: source})
	return out, source
}

// Go spawns fn tracked by the watchdog waitgroup with the watchdog stop context.
func (w *Watchdog) Go(fn func(context.Context)) {
	if w == nil || fn == nil {
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ctx := w.stopCtx
		if ctx == nil {
			ctx = context.Background()
		}
		fn(ctx)
	}()
}

// Wait blocks until all goroutines tracked by the watchdog waitgroup complete.
func (w *Watchdog) Wait() {
	if w == nil {
		return
	}
	w.wg.Wait()
}

var jsonFenceRe = regexp.MustCompile("(?s)```(?:json)?\\s*(\\{.*?\\})\\s*```")

func extractJSON(s string) string {
	if m := jsonFenceRe.FindStringSubmatch(s); len(m) >= 2 {
		return strings.TrimSpace(m[1])
	}
	start := strings.Index(s, "{")
	end := strings.LastIndex(s, "}")
	if start >= 0 && end > start {
		return strings.TrimSpace(s[start : end+1])
	}
	return ""
}

func (w *Watchdog) supervisorCreateLock(id string) *sync.Mutex {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	lk := w.creationLocks[id]
	if lk == nil {
		lk = &sync.Mutex{}
		w.creationLocks[id] = lk
	}
	return lk
}
