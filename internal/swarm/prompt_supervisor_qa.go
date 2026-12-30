package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

const defaultPromptSupervisorModel = "flash-lite"

type promptAnswerReply struct {
	Answers []struct {
		QuestionIndex     int      `json:"question_index"`
		SelectedOptionIDs []string `json:"selected_option_ids"`
		WriteInResponse   string   `json:"write_in_response"`
	} `json:"answers"`
}

func (s *swarmPromptSupervisor) SupervisorConversation(swarmID string) string {
	if s == nil {
		return ""
	}
	s.coordMu.Lock()
	defer s.coordMu.Unlock()
	return s.coordConvs[swarmID]
}

func (s *swarmPromptSupervisor) swarmLock(swarmID string) *sync.Mutex {
	s.coordMu.Lock()
	defer s.coordMu.Unlock()
	lk := s.swarmLocks[swarmID]
	if lk == nil {
		lk = &sync.Mutex{}
		s.swarmLocks[swarmID] = lk
	}
	return lk
}

func (s *swarmPromptSupervisor) supervisorCreateLock(swarmID string) *sync.Mutex {
	s.coordMu.Lock()
	defer s.coordMu.Unlock()
	lk := s.creationLocks[swarmID]
	if lk == nil {
		lk = &sync.Mutex{}
		s.creationLocks[swarmID] = lk
	}
	return lk
}

func (s *swarmPromptSupervisor) resolveSupervisor(ctx context.Context) (lsclient.ResolvedModel, error) {
	if s == nil || s.ls == nil {
		return lsclient.ResolvedModel{}, fmt.Errorf("supervisor lsclient unavailable")
	}
	resolved, _, _, err := ResolveLiteWithCascade(ctx, s.ls, defaultPromptSupervisorModel)
	return resolved, err
}

func (s *swarmPromptSupervisor) ensureSupervisorConv(ctx context.Context, target swarmruntime.SupervisedMember) (string, string, string, bool, error) {
	if s == nil || s.ls == nil {
		return "", "", "", false, fmt.Errorf("supervisor lsclient unavailable")
	}
	creation := s.supervisorCreateLock(target.SwarmID)
	creation.Lock()
	defer creation.Unlock()

	s.coordMu.Lock()
	if cid, ok := s.coordConvs[target.SwarmID]; ok && cid != "" {
		enum, label := s.coordModel, s.coordModelLabel
		s.coordMu.Unlock()
		return cid, enum, label, false, nil
	}
	s.coordMu.Unlock()

	resolved, err := s.resolveSupervisor(ctx)
	if err != nil {
		resolved, err = s.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel)
		if err != nil {
			return "", "", "", false, err
		}
	}
	cid, err := s.ls.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      schema.DefaultCoordinatorAgent,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  target.WorkspaceURIs,
		Tags:           []string{"nectere", "nexum-swarm-supervisor", "swarm:" + target.SwarmID},
		Title:          fmt.Sprintf("[Nectere Supervisor] %s", shortSupervisorStr(target.SwarmID, 12)),
	})
	if err != nil {
		if lsclient.IsRateLimitErr(err) && s.mgr != nil {
			s.mgr.recordModel429(resolved.Enum, resolved.Label)
		}
		return "", "", "", false, err
	}
	s.coordMu.Lock()
	s.coordConvs[target.SwarmID] = cid
	s.coordModel = resolved.Enum
	s.coordModelLabel = resolved.Label
	s.coordMu.Unlock()
	if s.mgr != nil {
		s.mgr.setSupervisorConv(target.SwarmID, cid)
	}
	return cid, resolved.Enum, resolved.Label, true, nil
}

func (s *swarmPromptSupervisor) checkPlanModelEligibility(target swarmruntime.SupervisedMember, planModel, planLabel string) error {
	if s == nil || s.mgr == nil {
		return nil
	}
	pm := strings.TrimSpace(planModel)
	if pm == "" {
		return fmt.Errorf("supervisor turn blocked: missing plan model")
	}
	ls, err := s.mgr.getLiveShallow(target.SwarmID)
	if err != nil {
		return fmt.Errorf("supervisor turn blocked: swarm %q unavailable: %w", target.SwarmID, err)
	}
	s.mgr.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return fmt.Errorf("supervisor turn blocked: swarm %q is not active", target.SwarmID)
	}
	normName := normalizeMemberName(target.MemberName)
	if normName == "" {
		return fmt.Errorf("supervisor turn blocked: missing target member name")
	}
	mem := ls.aggregate.Member(normName)
	if mem == nil {
		return fmt.Errorf("supervisor turn blocked: target member @%s not found", target.MemberName)
	}
	if mem.State == MemberStateKilled {
		return fmt.Errorf("supervisor turn blocked: target member @%s is killed", mem.Name)
	}
	cand := *mem
	// planModel is the supervisor turn's own model, not a worker fallback override.
	cand.FallbackFrom3P = false
	if cand.Transport == TransportExec || EffectiveQuotaClass(cand.QuotaClass, cand.Role) == QuotaClassZeroToken {
		cand.Transport = TransportLocal
		cand.QuotaClass = ""
	}
	if _, eErr := ls.checkMemberExecutionEligibilityLocked(&cand, target.ActiveTaskName, cand.Role == RoleVerifier, pm, strings.TrimSpace(planLabel), pm); eErr != nil {
		return fmt.Errorf("supervisor turn blocked: plan model %q ineligible for @%s: %w", pm, cand.Name, eErr)
	}
	return nil
}

func (s *swarmPromptSupervisor) answerWorkerQuestions(ctx context.Context, target swarmruntime.SupervisedMember, ws lsclient.WaitingStep) ([]lsclient.AskQuestionEntry, string) {
	out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
	copy(out, ws.Questions)
	source := "deterministic_fallback"

	cid, modelEnum, modelLabel, created, err := s.ensureSupervisorConv(ctx, target)
	if err == nil && cid != "" && s.ls != nil {
		// Refresh modelEnum per turn so live Flash Lite quota depletion spills over immediately to flash-next.
		if !created {
			if refreshed, rErr := s.resolveSupervisor(ctx); rErr == nil && refreshed.Enum != "" {
				modelEnum = refreshed.Enum
				modelLabel = refreshed.Label
				s.coordMu.Lock()
				s.coordModel = refreshed.Enum
				s.coordModelLabel = refreshed.Label
				s.coordMu.Unlock()
			}
		}

		prompt := swarmruntime.PrepareSupervisorPrompt(target.SwarmID, target.SwarmGoal, target.MemberName, ws.Questions)
		slk := s.swarmLock(target.SwarmID)
		runTurn := func(planModel, planLabel string) (string, error) {
			slk.Lock()
			defer slk.Unlock()
			if s.mgr != nil {
				if eErr := s.checkPlanModelEligibility(target, planModel, planLabel); eErr != nil {
					return "", eErr
				}
			}
			msgID := fmt.Sprintf("nectere-supervise-%s-%s-%d-%s", target.SwarmID, ws.ConversationID, ws.StepIndex, sanitizeName(planModel))
			if sErr := s.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID:       cid,
				Prompt:          prompt,
				PlanModel:       planModel,
				ClientMessageID: msgID,
			}); sErr != nil {
				if lsclient.IsRateLimitErr(sErr) && s.mgr != nil {
					s.mgr.recordModel429(planModel, "")
				}
				return "", sErr
			}
			if _, wErr := s.ls.WaitForConversationFullyIdle(ctx, cid, true); wErr != nil {
				return "", wErr
			}
			snap, snapErr := s.ls.GetCascadeTrajectory(ctx, cid)
			if snapErr != nil {
				return "", snapErr
			}
			if snap != nil {
				return snap.LastReply, nil
			}
			return "", nil
		}
		applyAnswers := func(reply string) bool {
			jsonStr := extractSupervisorJSON(reply)
			if jsonStr == "" {
				return false
			}
			var parsed promptAnswerReply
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

		initialIsLite := InferModelCostRank(modelLabel, modelEnum, "") == 1
		reply, turnErr := runTurn(modelEnum, modelLabel)
		if turnErr != nil {
			if initialIsLite {
				if fb, fbErr := s.ls.ResolveModel(ctx, "flash-next"); fbErr == nil && fb.Enum != "" && fb.Enum != modelEnum {
					if retryReply, retryErr := runTurn(fb.Enum, fb.Label); retryErr == nil && applyAnswers(retryReply) {
						source = "supervisor_spillover"
					}
				}
			}
		} else if applyAnswers(reply) {
			source = "supervisor_primary"
		} else {
			if coordRes, cErr := s.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel); cErr == nil && coordRes.Enum != "" && coordRes.Enum != modelEnum {
				if retryReply, retryErr := runTurn(coordRes.Enum, coordRes.Label); retryErr == nil && applyAnswers(retryReply) {
					source = "supervisor_coord_retry"
				}
			}
		}
	}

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
	return out, source
}

var supervisorJSONFenceRe = regexp.MustCompile("(?s)```(?:json)?\\s*(\\{.*?\\})\\s*```")

func extractSupervisorJSON(s string) string {
	if m := supervisorJSONFenceRe.FindStringSubmatch(s); len(m) >= 2 {
		return strings.TrimSpace(m[1])
	}
	start := strings.Index(s, "{")
	end := strings.LastIndex(s, "}")
	if start >= 0 && end > start {
		return strings.TrimSpace(s[start : end+1])
	}
	return ""
}

func shortSupervisorStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
