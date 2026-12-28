package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

const maxVoiceAudioBytes = 8 << 20 // 8 MiB max audio utterance upload

type voiceFrameReq struct {
	voicegraph.Continuation
	position   *voicegraph.Position   // local evidence captured before a slow host effect
	Kind       string                 `json:"kind,omitempty"`       // part | end | cancel | say
	Transcript string                 `json:"transcript,omitempty"` // spoken text to parse
	Edit       *voicegraph.GraphEdit  `json:"edit,omitempty"`       // optional single pre-parsed edit
	Ops        []voicegraph.GraphEdit `json:"ops,omitempty"`        // optional multi-op pre-parsed batch
	Confirm    bool                   `json:"confirm,omitempty"`
	UseAdaLLM  bool                   `json:"use_ada_llm,omitempty"`
	Source     string                 `json:"source,omitempty"` // path_a_daemon | path_b_browser | speech_rec | text_sim | dag_batch
	ClientMs   float64                `json:"client_ms,omitempty"`
}

type dagBatchReq struct {
	voicegraph.Continuation
	Ops    []voicegraph.GraphEdit `json:"ops"`
	DryRun bool                   `json:"dry_run,omitempty"`
	Reason string                 `json:"reason,omitempty"`
}

type voiceTiming struct {
	TranscribeMs  float64 `json:"transcribe_ms"`
	ParseMs       float64 `json:"parse_ms"`
	FariVerifyMs  float64 `json:"fari_verify_ms"`
	PreviewMs     float64 `json:"preview_ms,omitempty"`
	DagMutateMs   float64 `json:"dag_mutate_ms"`
	TotalServerMs float64 `json:"total_server_ms"`
	ClientMs      float64 `json:"client_ms,omitempty"`
}

type voiceOpOutcome struct {
	Op      string `json:"op"`
	Task    string `json:"task,omitempty"`
	Action  string `json:"action"`
	Applied bool   `json:"applied"`
	Error   string `json:"error,omitempty"`
}

type voicePreviewSummary struct {
	Valid             bool     `json:"valid"`
	WouldAffect       []string `json:"would_affect,omitempty"`
	WouldBypass       []string `json:"would_bypass,omitempty"`
	WouldUnlock       []string `json:"would_unlock,omitempty"`
	RewiredDownstream []string `json:"rewired_downstream,omitempty"`
	SwarmPausedAfter  *bool    `json:"swarm_paused_after,omitempty"`
	Error             string   `json:"error,omitempty"`
}

type voiceFrameResp struct {
	ReviewRequired bool                   `json:"review_required,omitempty"`
	SwarmID        string                 `json:"swarm_id"`
	Applied        bool                   `json:"applied"`
	Action         string                 `json:"action"`
	Source         string                 `json:"source"`
	Transcript     string                 `json:"transcript"`
	AudioModel     string                 `json:"audio_model,omitempty"`
	Frame          voicegraph.FrameResult `json:"frame"`
	Preview        *voicePreviewSummary   `json:"preview,omitempty"`
	BatchResults   []voiceOpOutcome       `json:"batch_results,omitempty"`
	Timing         voiceTiming            `json:"timing"`
	Error          string                 `json:"error,omitempty"`
	Swarm          any                    `json:"swarm,omitempty"`
}

func (s *Server) ensureVoiceHub() *voicegraph.SessionHub {
	s.voiceMu.Lock()
	defer s.voiceMu.Unlock()
	if s.voiceSessions == nil {
		s.voiceSessions = voicegraph.NewSessionHub()
	}
	return s.voiceSessions
}

func (s *Server) ensureVoiceAda() *voicegraph.AdaClient {
	s.voiceMu.Lock()
	defer s.voiceMu.Unlock()
	if s.voiceAda == nil {
		s.voiceAda = voicegraph.NewAdaClient(voicegraph.AdaConfig{})
	}
	return s.voiceAda
}

func (s *Server) broadcastVoiceGraphImmediate(swarmID string, payload any) {
	if s == nil || s.events == nil || swarmID == "" || s.events.ActiveCount() == 0 {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	s.events.publish(ssePendingKey{event: "voice_graph", target: swarmID, action: "frame"}, sseEvent{
		Event:     "voice_graph",
		Target:    swarmID,
		Action:    "frame",
		Data:      string(raw),
		Immediate: true,
	})
}

func sortedTaskNames(snap *swarm.SwarmSnapshot) []string {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	names := make([]string, 0, len(snap.Tasks))
	for name := range snap.Tasks {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// handleVoiceDemoConfig reports the Ada backend settings and active swarms for /voice.
func (s *Server) handleVoiceDemoConfig(w http.ResponseWriter, r *http.Request) {
	ada := s.ensureVoiceAda()
	type swarmOpt struct {
		SwarmID string `json:"swarm_id"`
		Title   string `json:"title"`
		Status  string `json:"status"`
	}
	var swarms []swarmOpt
	if s.cfg.Swarms != nil {
		for _, sum := range s.cfg.Swarms.ListSwarmSummaries() {
			swarms = append(swarms, swarmOpt{
				SwarmID: sum.SwarmID,
				Title:   sum.Title,
				Status:  string(sum.Status),
			})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ada_base_url":    ada.BaseURL(),
		"stt_base_url":    ada.AudioBaseURL(),
		"local_stt":       ada.IsLocalSTT(),
		"ada_audio_model": ada.AudioModel(),
		"ada_has_key":     ada.HasKey(),
		"swarms":          swarms,
	})
}

// handleVoiceDemoSeed creates a fresh 5-node demo swarm for immediate voice-graph editing.
func (s *Server) handleVoiceDemoSeed(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	m := s.cfg.Swarms
	convID := fmt.Sprintf("voice-demo-%d", time.Now().UnixNano())
	snap, err := m.InitSwarm(r.Context(), swarm.InitSwarmRequest{
		Title:             "Fari Voice-Graph Demo",
		GoalPurpose:       "Live sub-100ms voice-driven DAG surgery powered by Fari 4 and Ada audio models",
		CoordinatorConvID: convID,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	seedTasks := []swarm.CreateTaskRequest{
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "spec", Purpose: "Lock voice-graph API contract", CostTier: "trivial"},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "api_build", Purpose: "Implement Fari frame ingestion", CostTier: "standard", DependsOn: []swarm.PendingTaskDep{{TaskName: "spec"}}},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "ui_build", Purpose: "Render Fari 4 live SVG graph", CostTier: "standard", DependsOn: []swarm.PendingTaskDep{{TaskName: "spec"}}},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "auth_tests", Purpose: "Verify Ed25519 stream proofs", CostTier: "complex", DependsOn: []swarm.PendingTaskDep{{TaskName: "api_build"}, {TaskName: "ui_build"}}},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "release", Purpose: "Ship live voice-graph demo", CostTier: "critical", DependsOn: []swarm.PendingTaskDep{{TaskName: "auth_tests"}}},
	}
	if _, err := m.CreateTasksBatch(snap.SwarmID, convID, seedTasks); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.invalidateSwarmSnapshotCache(snap.SwarmID)
	updated, ok := m.GetSwarmReadOnly(snap.SwarmID)
	if !ok || updated == nil {
		writeErr(w, http.StatusInternalServerError, "seeded swarm unavailable")
		return
	}
	s.broadcastSwarmImmediate(snap.SwarmID, updated, "voice_demo_seeded")
	writeJSON(w, http.StatusOK, swarmOutcomeResponse(m, updated, r))
}

// Capture the stream prefix before reading a potentially slow request body.
// A later cancellation must invalidate the upload as well as recognition.
func (s *Server) voiceStart(w http.ResponseWriter, swarmID string) (*voicegraph.Position, *swarm.SwarmSnapshot) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return nil, nil
	}
	snap, ok := s.cfg.Swarms.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		writeErr(w, http.StatusNotFound, "swarm not found")
		return nil, nil
	}
	vs, err := s.ensureVoiceHub().GetOrCreate(swarmID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return nil, nil
	}
	return vs.Position(), snap
}

// handleDagBatch executes or dry-run previews an ordered batch of GraphEdit ops
// against a swarm, anchoring every mutation cleanly and broadcasting immediate SSE.
func (s *Server) handleDagBatch(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	position, _ := s.voiceStart(w, swarmID)
	if position == nil {
		return
	}
	var req dagBatchReq
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid dag batch JSON: "+err.Error())
		return
	}
	if len(req.Ops) == 0 {
		writeErr(w, http.StatusBadRequest, "ops array must be non-empty")
		return
	}
	kind := "say"
	if req.DryRun {
		kind = "part"
	} else if req.Continuation != (voicegraph.Continuation{}) {
		kind = "end"
	}
	vreq := voiceFrameReq{
		Continuation: req.Continuation,
		position:     position,
		Kind:         kind,
		Ops:          req.Ops,
		Source:       "dag_batch",
	}
	resp, status, err := s.processVoiceEdit(r.Context(), swarmID, vreq, 0, "", r)
	if err != nil {
		writeErr(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleVoiceFrame verifies a Fari frame (part | end | cancel | say), runs
// transactional Preview* dry-runs on <part> frames, broadcasts immediate SSE,
// and commits single or multi-op DAG surgery on end/say.
func (s *Server) handleVoiceFrame(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	position, _ := s.voiceStart(w, swarmID)
	if position == nil {
		return
	}
	req := voiceFrameReq{position: position}
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid voice frame JSON: "+err.Error())
		return
	}
	resp, status, err := s.processVoiceEdit(r.Context(), swarmID, req, 0, "", r)
	if err != nil {
		writeErr(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleVoiceAudio accepts audio (WAV/WebM/OGG/M4A) from Path B (browser mic)
// or Path A (local mic daemon), transcribes via ada.containerlabs.io, routes
// through the Fari Voice Router (single or multi-op), verifies the Fari frame,
// and mutates the DAG.
func (s *Server) handleVoiceAudio(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.PathValue("id"))
	position, snap := s.voiceStart(w, swarmID)
	if position == nil {
		return
	}
	var audioBytes []byte
	filename := "utterance.wav"
	kind := strings.TrimSpace(r.URL.Query().Get("kind"))
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	modelOverride := strings.TrimSpace(r.URL.Query().Get("model"))
	adaKeyOverride := strings.TrimSpace(r.Header.Get("X-Ada-Api-Key"))
	useAdaLLM := r.URL.Query().Get("use_ada_llm") == "1"

	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(maxVoiceAudioBytes); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid multipart audio: "+err.Error())
			return
		}
		f, hdr, err := r.FormFile("file")
		if err != nil {
			writeErr(w, http.StatusBadRequest, "missing multipart 'file' field")
			return
		}
		defer f.Close()
		if hdr != nil && hdr.Filename != "" {
			filename = hdr.Filename
		}
		audioBytes, err = io.ReadAll(io.LimitReader(f, maxVoiceAudioBytes+1))
		if err != nil {
			writeErr(w, http.StatusBadRequest, "read multipart audio: "+err.Error())
			return
		}
		if v := strings.TrimSpace(r.FormValue("kind")); v != "" {
			kind = v
		}
		if v := strings.TrimSpace(r.FormValue("source")); v != "" {
			source = v
		}
		if v := strings.TrimSpace(r.FormValue("model")); v != "" {
			modelOverride = v
		}
	} else {
		var err error
		audioBytes, err = io.ReadAll(io.LimitReader(r.Body, maxVoiceAudioBytes+1))
		if err != nil {
			writeErr(w, http.StatusBadRequest, "read audio body: "+err.Error())
			return
		}
		if strings.Contains(ct, "webm") {
			filename = "utterance.webm"
		} else if strings.Contains(ct, "ogg") {
			filename = "utterance.ogg"
		}
	}
	if len(audioBytes) > maxVoiceAudioBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "voice audio exceeds limit")
		return
	}
	if len(audioBytes) == 0 {
		writeErr(w, http.StatusBadRequest, "empty audio payload")
		return
	}

	req := voiceFrameReq{
		position: position,
		Kind:     kind,
		Continuation: voicegraph.Continuation{
			StreamGeneration: r.FormValue("stream_generation"),
			DraftID:          r.FormValue("draft_id"),
		},
		UseAdaLLM: useAdaLLM,
		Source:    source,
	}
	if req.Source == "" {
		req.Source = "path_b_browser"
	}
	if err := position.Check(kind, req.Continuation); err != nil {
		writeErr(w, voiceErrorStatus(err), err.Error())
		return
	}
	if kind == "cancel" {
		resp, status, err := s.processVoiceEdit(r.Context(), swarmID, req, 0, "", r)
		if err != nil {
			writeErr(w, status, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}
	ada := s.ensureVoiceAda()
	if adaKeyOverride != "" {
		ada = voicegraph.NewAdaClient(voicegraph.AdaConfig{
			BaseURL:      ada.BaseURL(),
			AudioBaseURL: ada.AudioBaseURLOverride(),
			APIKey:       adaKeyOverride,
			AudioModel:   ada.AudioModel(),
			HTTPClient:   ada.HTTPClient(),
		})
	}

	taskNames := sortedTaskNames(snap)
	promptHint := "Nectere DAG commands: hold, resume, skip, cancel, add, link, unlink, insert between, split, replace, update, pause swarm, critical, witness, read only, cascading, scratch that. Tasks: " + strings.Join(taskNames, ", ")
	if ada.IsLocalSTT() {
		promptHint = "Tasks: " + strings.Join(taskNames, ", ")
	}

	release, err := position.ReserveRecognition()
	if err != nil {
		writeErr(w, voiceErrorStatus(err), err.Error())
		return
	}
	tr, err := ada.TranscribeAudio(r.Context(), audioBytes, filename, modelOverride, promptHint)
	release()
	if err != nil {
		log.Printf("[voice-audio] swarm=%s file=%s bytes=%d ada_err=%v", swarmID, filename, len(audioBytes), err)
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	log.Printf("[voice-audio] swarm=%s file=%s bytes=%d model=%s ada_ms=%.1f", swarmID, filename, len(audioBytes), tr.Model, tr.LatencyMs)
	req.Transcript = tr.Text
	resp, status, err := s.processVoiceEdit(r.Context(), swarmID, req, tr.LatencyMs, tr.Model, r)
	if err != nil {
		writeErr(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) processVoiceEdit(
	ctx context.Context,
	swarmID string,
	req voiceFrameReq,
	transcribeMs float64,
	audioModel string,
	r *http.Request,
) (voiceFrameResp, int, error) {
	totalStart := time.Now()
	if err := req.position.Check(req.Kind, req.Continuation); err != nil {
		return voiceFrameResp{}, voiceErrorStatus(err), err
	}
	m := s.cfg.Swarms
	snap, ok := m.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return voiceFrameResp{}, http.StatusNotFound, fmt.Errorf("swarm %q not found", swarmID)
	}
	vs, err := s.ensureVoiceHub().GetOrCreate(swarmID)
	if err != nil {
		return voiceFrameResp{}, http.StatusInternalServerError, err
	}
	existingTasks := sortedTaskNames(snap)

	// Browser speech is evidence, never permission to guess a graph edit.
	browser := req.Source == "speech_rec" || req.Source == "local_stt" || req.Source == "local_whisper" || req.Source == "path_b_browser"
	var edits []voicegraph.GraphEdit
	var parseMs float64
	switch {
	case req.Confirm:
		if req.Kind != "end" || req.Transcript != "" || req.Edit != nil || len(req.Ops) > 0 {
			return voiceFrameResp{}, http.StatusBadRequest, errors.New("confirm the existing draft without replacement edits")
		}
		// Position.Check above and Deliver below bind the same verified prefix.
		edits = vs.Drafts()
		if err := voicegraph.CheckSpokenDraft(edits, existingTasks); err != nil {
			return voiceFrameResp{}, http.StatusConflict, err
		}
		req.Source = "voice_confirmation"
	case len(req.Ops) > 0:
		edits = make([]voicegraph.GraphEdit, len(req.Ops))
		copy(edits, req.Ops)
		for i := range edits {
			if edits[i].Source == "" {
				edits[i].Source = "explicit"
			}
			if edits[i].Transcript == "" {
				edits[i].Transcript = req.Transcript
			}
		}
	case req.Edit != nil && req.Edit.Op != "":
		ed := *req.Edit
		if ed.Transcript == "" {
			ed.Transcript = req.Transcript
		}
		if ed.Source == "" {
			ed.Source = "explicit"
		}
		edits = []voicegraph.GraphEdit{ed}
	default:
		edits = voicegraph.ParseSpokenEdits(req.Transcript, existingTasks)
		if len(edits) > 0 {
			parseMs = edits[0].ParseMs
		}
		// Only invoke Ada semantic LLM fallback on final commits (not rapid <part> keystrokes/interim speech).
		mayCommit := req.Kind == "say" || req.Kind == "end"
		if mayCommit && !browser && (len(edits) == 0 || edits[0].Op == "noop") && req.UseAdaLLM && strings.TrimSpace(req.Transcript) != "" {
			release, err := req.position.ReserveRecognition()
			if err != nil {
				return voiceFrameResp{}, voiceErrorStatus(err), err
			}
			defer release()
			ada := s.ensureVoiceAda()
			if adaEdits, llmMs, err := ada.ParseGraphEditsWithAda(ctx, req.Transcript, existingTasks); err == nil && len(adaEdits) > 0 {
				edits = adaEdits
				parseMs += llmMs
			} else if err != nil {
				log.Printf("[voice-llm] swarm=%s fallback_err=%v", swarmID, err)
			}
		}
	}

	var review bool
	var rejection string
	if browser && !req.Confirm && (req.Kind == "say" || req.Kind == "end") {
		if err := voicegraph.CheckSpokenDraft(edits, existingTasks); err != nil {
			req.Kind = "cancel"
			rejection = err.Error() + " — please repeat"
		} else if !voicegraph.SafeSpokenMatch(edits, vs.Drafts()) {
			req.Kind, review = "part", true
		}
	}
	var resp voiceFrameResp
	_, err = vs.Deliver(ctx, req.position, req.Kind, edits, func(frame voicegraph.FrameResult) {
		resp = s.applyVerifiedVoice(swarmID, req, frame, transcribeMs, parseMs, audioModel, totalStart, r, review, rejection)
	})
	if err != nil {
		return voiceFrameResp{}, voiceErrorStatus(err), err
	}
	return resp, http.StatusOK, nil
}

func voiceErrorStatus(err error) int {
	switch {
	case errors.Is(err, voicegraph.ErrVoiceStale):
		return http.StatusConflict
	case errors.Is(err, voicegraph.ErrVoiceBusy):
		return http.StatusTooManyRequests
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusRequestTimeout
	default:
		return http.StatusBadRequest
	}
}

// Read the current graph under the session's delivery gate. A concurrent
// voice turn may have committed while this one was being parsed.
func (s *Server) applyVerifiedVoice(swarmID string, req voiceFrameReq, frameRes voicegraph.FrameResult, transcribeMs, parseMs float64, audioModel string, totalStart time.Time, r *http.Request, review bool, rejection string) voiceFrameResp {
	m := s.cfg.Swarms

	source := req.Source
	if source == "" {
		source = "text_sim"
	}
	transcript := strings.TrimSpace(req.Transcript)
	if transcript == "" && len(frameRes.Edits) > 0 {
		transcript = frameRes.Edits[0].Transcript
	}

	resp := voiceFrameResp{
		ReviewRequired: review, Error: rejection,
		SwarmID:    swarmID,
		Source:     source,
		Transcript: transcript,
		AudioModel: audioModel,
		Frame:      frameRes,
		Action:     "voice_" + frameRes.Kind,
	}

	var previewMs float64
	var dagMs float64
	var updatedSnap *swarm.SwarmSnapshot

	if frameRes.Pending {
		pStart := time.Now()
		if current, ok := m.GetSwarmReadOnly(swarmID); ok && current != nil {
			resp.Preview = previewVoiceDagBatch(m, current, frameRes.Edits)
		} else {
			resp.Error = "swarm unavailable for preview"
		}
		previewMs = float64(time.Since(pStart).Microseconds()) / 1000.0
		log.Printf("[voice-part] swarm=%s source=%s ops=%d preview_ms=%.2f", swarmID, source, len(frameRes.Edits), previewMs)
	} else if frameRes.Commit {
		hasActionable := false
		for _, ed := range frameRes.Edits {
			if ed.Op != "" && ed.Op != "noop" && ed.Op != "cancel_draft" {
				hasActionable = true
				break
			}
		}
		if hasActionable {
			dagStart := time.Now()
			outcomes, lastAction, firstErr := applyVoiceDagBatch(m, swarmID, frameRes.Edits)
			dagMs = float64(time.Since(dagStart).Microseconds()) / 1000.0
			resp.BatchResults = outcomes

			appliedCount := 0
			for _, oc := range outcomes {
				if oc.Applied {
					appliedCount++
				}
			}
			if appliedCount > 0 {
				resp.Applied = true
				if len(outcomes) > 1 {
					resp.Action = fmt.Sprintf("batch_%d_ops", appliedCount)
				} else {
					resp.Action = lastAction
				}
				if firstErr != nil {
					resp.Error = firstErr.Error()
				}
				s.invalidateSwarmSnapshotCache(swarmID)
				updatedSnap, _ = m.GetSwarmReadOnly(swarmID)
				s.broadcastSwarmImmediate(swarmID, updatedSnap, resp.Action)
				log.Printf("[voice-dag] swarm=%s ops=%d applied=%d action=%s dag_ms=%.2f", swarmID, len(outcomes), appliedCount, resp.Action, dagMs)
			} else if firstErr != nil {
				resp.Error = firstErr.Error()
				resp.Action = "voice_error"
				log.Printf("[voice-dag] swarm=%s ops=%d err=%v", swarmID, len(outcomes), firstErr)
			}
		} else {
			log.Printf("[voice-dag] swarm=%s op=noop", swarmID)
		}
	}

	resp.Timing = voiceTiming{
		TranscribeMs:  transcribeMs,
		ParseMs:       parseMs,
		FariVerifyMs:  frameRes.VerifyMs,
		PreviewMs:     previewMs,
		DagMutateMs:   dagMs,
		TotalServerMs: float64(time.Since(totalStart).Microseconds()) / 1000.0,
		ClientMs:      req.ClientMs,
	}

	s.broadcastVoiceGraphImmediate(swarmID, resp)

	if updatedSnap != nil {
		resp.Swarm = swarmOutcomeResponse(m, updatedSnap, r)
	}
	return resp
}

// previewVoiceDagBatch runs Nectere's zero-mutation transactional Preview*Task
// dry-runs so <part> ghost overlays show real ripple impact and cycle errors.
func previewVoiceDagBatch(m *swarm.Manager, snap *swarm.SwarmSnapshot, edits []voicegraph.GraphEdit) *voicePreviewSummary {
	if snap == nil || len(edits) == 0 {
		return nil
	}
	sum := &voicePreviewSummary{Valid: true}
	affectSet := map[string]bool{}
	bypassSet := map[string]bool{}
	unlockSet := map[string]bool{}
	rewireSet := map[string]bool{}
	merge := func(p *swarm.DagSurgeryPreview) {
		if p == nil {
			return
		}
		for _, n := range p.WouldAffect {
			affectSet[n] = true
		}
		for _, n := range p.WouldBypass {
			bypassSet[n] = true
		}
		for _, n := range p.WouldUnlock {
			unlockSet[n] = true
		}
		for _, n := range p.RewiredDownstream {
			rewireSet[n] = true
		}
		if p.SwarmPausedAfter != nil {
			v := *p.SwarmPausedAfter
			sum.SwarmPausedAfter = &v
		}
	}

	coord := snap.CoordinatorConvID
	for _, edit := range edits {
		if edit.Op == "" || edit.Op == "noop" || edit.Op == "cancel_draft" {
			continue
		}
		var prev *swarm.DagSurgeryPreview
		var err error
		switch edit.Op {
		case "hold":
			prev, err = m.PreviewHoldTask(swarm.HoldTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: edit.Reason,
			})
		case "resume":
			prev, err = m.PreviewResumeTask(swarm.HoldTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: edit.Reason,
			})
		case "skip":
			prev, err = m.PreviewSkipTask(swarm.SkipTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: edit.Reason, Cascade: edit.Cascade,
			})
		case "cancel_task":
			prev, err = m.PreviewCancelTask(swarm.CancelTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: edit.Reason, Cascade: edit.Cascade,
			})
		case "link":
			prev, err = m.PreviewRewireTask(buildLinkRewireReq(snap, edit, false))
		case "replace_deps":
			prev, err = m.PreviewRewireTask(buildLinkRewireReq(snap, edit, true))
		case "unlink":
			req, rErr := buildUnlinkRewireReq(snap, edit)
			if rErr != nil {
				err = rErr
			} else {
				prev, err = m.PreviewRewireTask(req)
			}
		case "split":
			prev, err = m.PreviewSplitTask(buildSplitReq(snap, edit, false))
		case "replace":
			if rec := snap.Tasks[edit.Task]; rec != nil && isTerminalTaskStatus(rec.Status) {
				if len(edit.Subtasks) > 0 {
					affectSet[edit.Subtasks[0]] = true
				}
			} else {
				prev, err = m.PreviewSplitTask(buildSplitReq(snap, edit, true))
			}
		case "update":
			prev, err = m.PreviewUpdateTask(buildUpdateReq(snap, edit))
		case "pause_swarm":
			prev, err = m.PreviewSetSwarmPaused(snap.SwarmID, coord, true, edit.Reason)
		case "resume_swarm":
			prev, err = m.PreviewSetSwarmPaused(snap.SwarmID, coord, false, edit.Reason)
		case "add_task":
			if _, exists := snap.Tasks[edit.Task]; exists {
				err = fmt.Errorf("task %q already exists", edit.Task)
			} else {
				affectSet[edit.Task] = true
			}
		case "insert_between":
			if _, exists := snap.Tasks[edit.Task]; exists {
				err = fmt.Errorf("task %q already exists", edit.Task)
			} else {
				affectSet[edit.Task] = true
				for _, b := range edit.Before {
					rewireSet[b] = true
				}
			}
		}
		if err != nil {
			sum.Valid = false
			if sum.Error == "" {
				sum.Error = err.Error()
			}
			continue
		}
		merge(prev)
	}

	sum.WouldAffect = sortedMapKeys(affectSet)
	sum.WouldBypass = sortedMapKeys(bypassSet)
	sum.WouldUnlock = sortedMapKeys(unlockSet)
	sum.RewiredDownstream = sortedMapKeys(rewireSet)
	return sum
}

func sortedMapKeys(m map[string]bool) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func applyVoiceDagBatch(m *swarm.Manager, swarmID string, edits []voicegraph.GraphEdit) ([]voiceOpOutcome, string, error) {
	outcomes := make([]voiceOpOutcome, 0, len(edits))
	lastAction := "noop"
	var firstErr error
	for _, edit := range edits {
		if edit.Op == "" || edit.Op == "noop" || edit.Op == "cancel_draft" {
			continue
		}
		snap, ok := m.GetSwarmReadOnly(swarmID)
		if !ok || snap == nil {
			err := fmt.Errorf("swarm %q unavailable", swarmID)
			if firstErr == nil {
				firstErr = err
			}
			outcomes = append(outcomes, voiceOpOutcome{Op: edit.Op, Task: edit.Task, Action: "error", Error: err.Error()})
			break
		}
		action, err := applyVoiceDagEdit(m, snap, edit)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			outcomes = append(outcomes, voiceOpOutcome{Op: edit.Op, Task: edit.Task, Action: "error", Error: err.Error()})
			continue
		}
		lastAction = action
		outcomes = append(outcomes, voiceOpOutcome{Op: edit.Op, Task: edit.Task, Action: action, Applied: true})
	}
	return outcomes, lastAction, firstErr
}

func buildLinkRewireReq(snap *swarm.SwarmSnapshot, edit voicegraph.GraphEdit, replace bool) swarm.RewireTaskRequest {
	var deps []swarm.PendingTaskDep
	for _, d := range edit.After {
		if strings.TrimSpace(d) != "" {
			deps = append(deps, swarm.PendingTaskDep{TaskName: d})
		}
	}
	reason := edit.Reason
	if reason == "" {
		reason = "fari voice rewire"
	}
	return swarm.RewireTaskRequest{
		SwarmID:          snap.SwarmID,
		CallerConvID:     snap.CoordinatorConvID,
		TaskName:         edit.Task,
		DependsOn:        deps,
		ReplaceDependsOn: replace,
		Reason:           reason,
	}
}

// buildUnlinkRewireReq removes dependency A from B (automatically checking both
// directions if the user said "unlink B from A" vs "unlink A from B").
func buildUnlinkRewireReq(snap *swarm.SwarmSnapshot, edit voicegraph.GraphEdit) (swarm.RewireTaskRequest, error) {
	if len(edit.After) == 0 || edit.Task == "" {
		return swarm.RewireTaskRequest{}, fmt.Errorf("unlink requires two task names")
	}
	a := edit.After[0]
	b := edit.Task

	removeDep := func(targetName, depToDrop string) ([]swarm.PendingTaskDep, bool) {
		rec := snap.Tasks[targetName]
		if rec == nil {
			return nil, false
		}
		var kept []swarm.PendingTaskDep
		found := false
		for _, d := range rec.PendingDeps {
			if d.TaskName == depToDrop {
				found = true
				continue
			}
			kept = append(kept, d)
		}
		return kept, found
	}

	target := b
	kept, found := removeDep(b, a)
	if !found {
		// Check reverse orientation ("unlink auth_tests from ui_build").
		if revKept, revFound := removeDep(a, b); revFound {
			target = a
			kept = revKept
			found = true
		}
	}
	if !found {
		return swarm.RewireTaskRequest{}, fmt.Errorf("no edge found between %q and %q", a, b)
	}
	reason := edit.Reason
	if reason == "" {
		reason = "fari voice unlink"
	}
	return swarm.RewireTaskRequest{
		SwarmID:          snap.SwarmID,
		CallerConvID:     snap.CoordinatorConvID,
		TaskName:         target,
		DependsOn:        kept,
		ReplaceDependsOn: true,
		Reason:           reason,
	}, nil
}

func buildSplitReq(snap *swarm.SwarmSnapshot, edit voicegraph.GraphEdit, isReplace bool) swarm.SplitTaskRequest {
	coord := snap.CoordinatorConvID
	reason := edit.Reason
	if reason == "" {
		if isReplace {
			reason = "fari voice replace"
		} else {
			reason = "fari voice split"
		}
	}
	subs := make([]swarm.CreateTaskRequest, 0, len(edit.Subtasks))
	for _, name := range edit.Subtasks {
		purpose := edit.Purpose
		if purpose == "" || !isReplace {
			if isReplace {
				purpose = "Replacement for " + edit.Task + ": " + name
			} else {
				purpose = "Split from " + edit.Task + ": " + name
			}
		}
		subs = append(subs, swarm.CreateTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coord,
			Name:         name,
			Purpose:      purpose,
			CostTier:     edit.CostTier,
			ReadOnly:     edit.ReadOnly != nil && *edit.ReadOnly,
			Witnesses:    edit.Witnesses,
		})
	}
	return swarm.SplitTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coord,
		TaskName:     edit.Task,
		Subtasks:     subs,
		Reason:       reason,
	}
}

func buildUpdateReq(snap *swarm.SwarmSnapshot, edit voicegraph.GraphEdit) swarm.UpdateTaskRequest {
	reason := edit.Reason
	if reason == "" {
		reason = "fari voice update"
	}
	req := swarm.UpdateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: snap.CoordinatorConvID,
		TaskName:     edit.Task,
		OwnedPaths:   edit.OwnedPaths,
		ReadOnly:     edit.ReadOnly,
		Reason:       reason,
	}
	if edit.Purpose != "" {
		p := edit.Purpose
		req.Purpose = &p
	}
	if edit.AcceptanceCriteria != "" {
		ac := edit.AcceptanceCriteria
		req.AcceptanceCriteria = &ac
	}
	if edit.CostTier != "" {
		ct := edit.CostTier
		req.CostTier = &ct
	}
	if len(edit.Witnesses) > 0 {
		// Preserve existing witnesses and append any new spoken witnesses.
		seen := map[string]bool{}
		var merged []string
		if rec := snap.Tasks[edit.Task]; rec != nil {
			for _, w := range rec.RequiredWitnesses {
				if !seen[w] {
					seen[w] = true
					merged = append(merged, w)
				}
			}
		}
		for _, w := range edit.Witnesses {
			if !seen[w] {
				seen[w] = true
				merged = append(merged, w)
			}
		}
		req.Witnesses = merged
	}
	return req
}

func isTerminalTaskStatus(st string) bool {
	return st == swarm.TaskStatusCancelled || st == swarm.TaskStatusSkipped || st == swarm.TaskStatusSuperseded || st == swarm.TaskStatusAccepted
}

func applyVoiceDagEdit(m *swarm.Manager, snap *swarm.SwarmSnapshot, edit voicegraph.GraphEdit) (string, error) {
	coord := snap.CoordinatorConvID
	reason := edit.Reason
	if reason == "" {
		reason = "fari voice edit"
	}
	switch edit.Op {
	case "hold":
		_, err := m.HoldTask(swarm.HoldTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: reason,
		})
		return "task_held", err
	case "resume":
		_, err := m.ResumeTask(swarm.HoldTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: reason,
		})
		return "task_resumed", err
	case "skip":
		_, err := m.SkipTask(swarm.SkipTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: reason, Cascade: edit.Cascade,
		})
		return "task_skipped", err
	case "cancel_task":
		_, err := m.CancelTask(swarm.CancelTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: reason, Cascade: edit.Cascade,
		})
		return "task_cancelled", err
	case "add_task":
		var deps []swarm.PendingTaskDep
		for _, d := range edit.After {
			if strings.TrimSpace(d) != "" {
				deps = append(deps, swarm.PendingTaskDep{TaskName: d})
			}
		}
		purpose := edit.Purpose
		if purpose == "" {
			purpose = "Voice-created task: " + edit.Task
		}
		_, err := m.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coord,
			Name:         edit.Task,
			Purpose:      purpose,
			CostTier:     edit.CostTier,
			ReadOnly:     edit.ReadOnly != nil && *edit.ReadOnly,
			Witnesses:    edit.Witnesses,
			OwnedPaths:   edit.OwnedPaths,
			DependsOn:    deps,
		})
		return "task_created", err
	case "link":
		if len(edit.After) == 0 {
			return "", fmt.Errorf("link requires a dependency task")
		}
		_, err := m.RewireTask(buildLinkRewireReq(snap, edit, false))
		return "task_rewired", err
	case "replace_deps":
		if len(edit.After) == 0 {
			return "", fmt.Errorf("replace_deps requires at least one dependency")
		}
		_, err := m.RewireTask(buildLinkRewireReq(snap, edit, true))
		return "task_rewired", err
	case "unlink":
		req, err := buildUnlinkRewireReq(snap, edit)
		if err != nil {
			return "", err
		}
		_, err = m.RewireTask(req)
		return "task_unlinked", err
	case "insert_between":
		if edit.Task == "" || len(edit.After) == 0 || len(edit.Before) == 0 {
			return "", fmt.Errorf("insert_between requires task, after, and before")
		}
		fromTask := edit.After[0]
		toTask := edit.Before[0]
		purpose := edit.Purpose
		if purpose == "" {
			purpose = fmt.Sprintf("Inserted between %s and %s", fromTask, toTask)
		}
		if _, err := m.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coord,
			Name:         edit.Task,
			Purpose:      purpose,
			CostTier:     edit.CostTier,
			DependsOn:    []swarm.PendingTaskDep{{TaskName: fromTask}},
		}); err != nil {
			return "", err
		}
		// Rewire downstream task so `fromTask` is swapped to `edit.Task` while preserving all other deps.
		toRec := snap.Tasks[toTask]
		var newDeps []swarm.PendingTaskDep
		replaced := false
		if toRec != nil {
			for _, d := range toRec.PendingDeps {
				if d.TaskName == fromTask {
					newDeps = append(newDeps, swarm.PendingTaskDep{TaskName: edit.Task})
					replaced = true
				} else {
					newDeps = append(newDeps, d)
				}
			}
		}
		if !replaced {
			newDeps = append(newDeps, swarm.PendingTaskDep{TaskName: edit.Task})
		}
		if _, err := m.RewireTask(swarm.RewireTaskRequest{
			SwarmID:          snap.SwarmID,
			CallerConvID:     coord,
			TaskName:         toTask,
			DependsOn:        newDeps,
			ReplaceDependsOn: true,
			Reason:           reason,
		}); err != nil {
			return "", err
		}
		return "task_inserted", nil
	case "replace":
		if len(edit.Subtasks) < 1 || strings.TrimSpace(edit.Subtasks[0]) == "" {
			return "", fmt.Errorf("replace requires a replacement task name")
		}
		// If the target task is already terminal (cancelled/skipped/superseded),
		// SplitTask rejects it — gracefully create the replacement inheriting upstream deps!
		if rec := snap.Tasks[edit.Task]; rec != nil && isTerminalTaskStatus(rec.Status) {
			newName := edit.Subtasks[0]
			purpose := edit.Purpose
			if purpose == "" {
				purpose = "Replacement for " + edit.Task + ": " + newName
			}
			_, err := m.CreateTask(swarm.CreateTaskRequest{
				SwarmID:      snap.SwarmID,
				CallerConvID: coord,
				Name:         newName,
				Purpose:      purpose,
				CostTier:     edit.CostTier,
				DependsOn:    rec.PendingDeps,
			})
			return "task_replaced", err
		}
		_, err := m.SplitTask(buildSplitReq(snap, edit, true))
		return "task_replaced", err
	case "split":
		if len(edit.Subtasks) < 2 {
			return "", fmt.Errorf("split requires at least 2 subtasks")
		}
		_, err := m.SplitTask(buildSplitReq(snap, edit, false))
		return "task_split", err
	case "update":
		_, err := m.UpdateTask(buildUpdateReq(snap, edit))
		return "task_updated", err
	case "pause_swarm":
		_, err := m.SetSwarmPaused(snap.SwarmID, coord, true, reason)
		return "swarm_paused", err
	case "resume_swarm":
		_, err := m.SetSwarmPaused(snap.SwarmID, coord, false, reason)
		return "swarm_resumed", err
	default:
		return "noop", nil
	}
}
