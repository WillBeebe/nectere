package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
)

const maxHookTurnEventBodyBytes = 64 << 10

// hookTurnEventReq is the strict privacy-safe payload accepted by
// POST /api/hooks/turn-event. DisallowUnknownFields rejects raw prompts,
// transcripts, tool inputs/outputs, or file paths at the HTTP boundary.
type hookTurnEventReq struct {
	Host                 string `json:"host"`
	ConversationID       string `json:"conversation_id"`
	SwarmID              string `json:"swarm_id,omitempty"`
	MemberName           string `json:"member_name,omitempty"`
	Event                string `json:"event"`
	EventSeq             string `json:"event_seq,omitempty"`
	LogicalTurnID        string `json:"logical_turn_id,omitempty"`
	IsError              bool   `json:"is_error,omitempty"`
	VerifiedCheckpoint   bool   `json:"verified_checkpoint,omitempty"`
	PreInvocationSkipped bool   `json:"pre_invocation_skipped,omitempty"`
	DisableAllHooks      bool   `json:"disable_all_hooks,omitempty"`
	WorkerBearer         bool   `json:"worker_bearer,omitempty"`
	Signal               string `json:"signal,omitempty"`
	ErrorClass           string `json:"error_class,omitempty"`
}

func (s *Server) handleHookSessionStart(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{}
	if m := s.cfg.Swarms; m != nil {
		var req hookSessionReq
		if decodeJSON(r, &req) == nil {
			// Record the lifecycle event before hydrating the optional workspace
			// briefing. A cold workspace must not consume the commit's deadline.
			s.observeLifecycleHookTurn(r, m, swarm.HookTurnEvent{
				Host:           req.Host,
				ConversationID: req.ConversationID,
				Event:          "session_start",
				EventSeq:       firstNonEmpty(req.EventSeq, req.LogicalTurnID),
				LogicalTurnID:  req.LogicalTurnID,
			})
			if res := injectStepsMap(buildHookInjectSteps(
				m.BuildSessionStartContextWithWorkspace(req.ConversationID, req.RootConversationID, req.WorkspacePaths),
				nil,
			)); len(res) > 0 {
				out = res
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleHookPreInvocation(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{}
	if m := s.cfg.Swarms; m != nil {
		var req struct {
			hookPreInvReq
			LastUserInput         string `json:"lastUserInput,omitempty"`
			ArtifactDirectoryPath string `json:"artifactDirectoryPath,omitempty"`
			PromptSubmitUnixNano  int64  `json:"promptSubmitUnixNano,omitempty"`
		}
		if decodeJSON(r, &req) == nil {
			var res map[string]any
			if !req.ContextOnly {
				res = s.tryPreInvocationFastStart(r.Context(), m, req.hookPreInvReq, req.LastUserInput, req.ArtifactDirectoryPath, req.PromptSubmitUnixNano)
			}
			if len(res) == 0 {
				res = injectStepsMap(buildHookInjectSteps(
					m.BuildPreInvocationDeltaWithWorkspace(req.ConversationID, req.RootConversationID, req.WorkspacePaths, req.InvocationNum),
					s.buildPreInvocationUISteps(req.ConversationID),
				))
			}
			if len(res) > 0 {
				out = res
			}
			if !req.ContextOnly {
				seedLabel := "Thinking…"
				if req.InvocationNum <= 1 {
					seedLabel = "Planning…"
				}
				s.seedStepActivityIfEmpty(req.ConversationID, seedLabel)
				eventSeq := firstNonEmpty(req.EventSeq, req.LogicalTurnID)
				if eventSeq == "" && req.InvocationNum > 0 {
					eventSeq = "inv-" + strconv.Itoa(req.InvocationNum)
				} else if eventSeq == "" && req.StepIdx > 0 {
					eventSeq = "step-" + strconv.Itoa(req.StepIdx)
				}
				s.observeLifecycleHookTurn(r, m, swarm.HookTurnEvent{
					Host:           req.Host,
					ConversationID: req.ConversationID,
					Event:          "pre_invocation",
					EventSeq:       eventSeq,
					LogicalTurnID:  firstNonEmpty(req.LogicalTurnID, eventSeq),
				})
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleHookStop(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{}
	if m := s.cfg.Swarms; m != nil {
		var req hookStopReq
		if decodeJSON(r, &req) == nil {
			// Skip StopGuard, step-activity clearing, and terminal stop events when
			// fullyIdle=false indicates a reactive wakeup pause with active background
			// tasks, child agents, or pending messages.
			if req.FullyIdle != nil && !*req.FullyIdle {
				writeJSON(w, http.StatusOK, out)
				return
			}
			s.clearStepActivity(req.ConversationID)
			block, reason := m.CheckStopGuard(req.ConversationID)
			if block {
				out = map[string]any{"decision": "continue", "reason": reason}
			} else {
				m.FlushPendingMemberWake(req.ConversationID)
			}
			eventSeq := firstNonEmpty(req.EventSeq, req.LogicalTurnID)
			if eventSeq == "" && req.StepIdx > 0 {
				eventSeq = "step-" + strconv.Itoa(req.StepIdx)
			}
			s.observeLifecycleHookTurn(r, m, swarm.HookTurnEvent{
				Host:           req.Host,
				ConversationID: req.ConversationID,
				Event:          "stop",
				EventSeq:       eventSeq,
				LogicalTurnID:  req.LogicalTurnID,
			})
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) observeLifecycleHookTurn(r *http.Request, m *swarm.Manager, ev swarm.HookTurnEvent) {
	if s == nil || m == nil || m.TurnLoop() == nil {
		return
	}
	if len(r.Header.Values("X-Sidecar-Token")) != 1 || !s.isSidecarHeaderAuth(r) {
		return
	}
	if strings.TrimSpace(ev.ConversationID) == "" {
		return
	}
	_, _, _ = s.observeAcceptedHookTurn(m, ev)
}

// Hook clients may stop waiting while the outbox is still committing. Once
// authenticated and decoded, an event survives the client's disconnect.
// Keep ingestion synchronous and bounded by both shutdown and a timeout.
func (s *Server) observeAcceptedHookTurn(m *swarm.Manager, ev swarm.HookTurnEvent) ([]swarm.DriverTurnIngestionOutcome, bool, error) {
	if s.hookTurnsCtx == nil || s.hookTurnsCtx.Err() != nil {
		return nil, false, swarm.ErrTurnLoopDisabled
	}
	ctx, cancel := context.WithTimeout(s.hookTurnsCtx, 5*time.Second)
	defer cancel()
	return m.ObserveScopedInteractiveHookEvent(ctx, ev)
}

func decodeStrictHookTurnEvent(w http.ResponseWriter, r *http.Request, dst *hookTurnEventReq) error {
	if r.Body == nil {
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxHookTurnEventBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("unexpected trailing JSON payload")
	}
	return nil
}

// handleHookTurnEvent ingests privacy-safe interactive CLI/IDE hook turn
// boundaries (PostToolUseFailure, OpenCode session.error / message.aborted,
// SessionStart, PreInvocation, Stop) behind strict X-Sidecar-Token header auth.
func (s *Server) handleHookTurnEvent(w http.ResponseWriter, r *http.Request) {
	if len(r.Header.Values("X-Sidecar-Token")) != 1 || !s.isSidecarHeaderAuth(r) {
		writeErr(w, http.StatusUnauthorized, "X-Sidecar-Token header required")
		return
	}
	m, ok := s.requireSwarms(w)
	if !ok {
		return
	}
	var req hookTurnEventReq
	if err := decodeStrictHookTurnEvent(w, r, &req); err != nil {
		writeDecodeErr(w, err, "invalid turn-event payload")
		return
	}

	ev := swarm.HookTurnEvent{
		Host:                 req.Host,
		ConversationID:       req.ConversationID,
		SwarmID:              req.SwarmID,
		MemberName:           req.MemberName,
		Event:                req.Event,
		EventSeq:             req.EventSeq,
		LogicalTurnID:        req.LogicalTurnID,
		IsError:              req.IsError,
		VerifiedCheckpoint:   req.VerifiedCheckpoint,
		PreInvocationSkipped: req.PreInvocationSkipped,
		DisableAllHooks:      req.DisableAllHooks,
		WorkerBearer:         req.WorkerBearer,
		Signal:               req.Signal,
		ErrorClass:           req.ErrorClass,
	}

	outcomes, suppressed, err := s.observeAcceptedHookTurn(m, ev)
	if errors.Is(err, swarm.ErrTurnLoopDisabled) {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       true,
			"enabled":  false,
			"ingested": 0,
			"skipped":  "turnloop_disabled",
		})
		return
	}
	if errors.Is(err, swarm.ErrHookScopeInvalid) {
		writeErr(w, http.StatusForbidden, err.Error())
		return
	}
	if errors.Is(err, swarm.ErrTurnLoopInvalidConfig) || (len(outcomes) == 0 && errors.Is(err, cogito.ErrUnsupportedRawEvent)) {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if errors.Is(err, swarm.ErrTurnLoopRecursionGuarded) {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       true,
			"enabled":  true,
			"ingested": 0,
			"skipped":  "recursion_guarded",
		})
		return
	}
	if suppressed {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"enabled":    true,
			"ingested":   0,
			"suppressed": true,
			"skipped":    "driver_covered",
		})
		return
	}
	if len(outcomes) == 0 {
		if err != nil {
			writeErr(w, http.StatusInternalServerError, fmt.Sprintf("turn-event ingestion failed: %v", err))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":       true,
			"enabled":  true,
			"ingested": 0,
			"skipped":  "not_enrolled",
		})
		return
	}

	ingested, duplicates, ignored, recursionGuarded := 0, 0, 0, 0
	var firstUnsupported, firstOther error
	for _, o := range outcomes {
		switch {
		case errors.Is(o.Err, swarm.ErrTurnLoopRecursionGuarded):
			recursionGuarded++
		case errors.Is(o.Err, cogito.ErrUnsupportedRawEvent):
			if firstUnsupported == nil {
				firstUnsupported = o.Err
			}
		case o.Err != nil:
			if firstOther == nil {
				firstOther = o.Err
			}
		case o.Cycle.Duplicate:
			duplicates++
		case o.Normalized.Emitted:
			ingested++
		default:
			ignored++
		}
	}
	if ingested == 0 && duplicates == 0 && ignored == 0 {
		if firstUnsupported != nil {
			writeErr(w, http.StatusBadRequest, firstUnsupported.Error())
			return
		}
		if recursionGuarded > 0 {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":       true,
				"enabled":  true,
				"ingested": 0,
				"skipped":  "recursion_guarded",
			})
			return
		}
		if firstOther != nil {
			writeErr(w, http.StatusInternalServerError, "turn-event ingestion failed")
			return
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"enabled":    true,
		"ingested":   ingested,
		"duplicates": duplicates,
		"ignored":    ignored,
	})
}
