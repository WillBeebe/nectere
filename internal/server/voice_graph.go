package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/voicegraph"
)

const maxVoiceAudioBytes = 8 << 20 // 8 MiB max audio utterance upload

type voiceFrameReq struct {
	Kind       string                `json:"kind,omitempty"`       // part | end | cancel | say
	Transcript string                `json:"transcript,omitempty"` // spoken text to parse
	Edit       *voicegraph.GraphEdit `json:"edit,omitempty"`       // optional pre-parsed edit
	UseAdaLLM  bool                  `json:"use_ada_llm,omitempty"`
	Source     string                `json:"source,omitempty"` // path_a_daemon | path_b_browser | text_sim
	ClientMs   float64               `json:"client_ms,omitempty"`
}

type voiceTiming struct {
	TranscribeMs  float64 `json:"transcribe_ms"`
	ParseMs       float64 `json:"parse_ms"`
	FariVerifyMs  float64 `json:"fari_verify_ms"`
	DagMutateMs   float64 `json:"dag_mutate_ms"`
	TotalServerMs float64 `json:"total_server_ms"`
	ClientMs      float64 `json:"client_ms,omitempty"`
}

type voiceFrameResp struct {
	SwarmID    string                 `json:"swarm_id"`
	Applied    bool                   `json:"applied"`
	Action     string                 `json:"action"`
	Source     string                 `json:"source"`
	Transcript string                 `json:"transcript"`
	AudioModel string                 `json:"audio_model,omitempty"`
	Frame      voicegraph.FrameResult `json:"frame"`
	Timing     voiceTiming            `json:"timing"`
	Error      string                 `json:"error,omitempty"`
	Swarm      any                    `json:"swarm,omitempty"`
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
		for _, sn := range s.cfg.Swarms.ListSwarms() {
			if sn == nil {
				continue
			}
			swarms = append(swarms, swarmOpt{
				SwarmID: sn.SwarmID,
				Title:   sn.Title,
				Status:  string(sn.Status),
			})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ada_base_url":    ada.BaseURL(),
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
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "spec", Purpose: "Lock voice-graph API contract"},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "api_build", Purpose: "Implement Fari frame ingestion", DependsOn: []swarm.PendingTaskDep{{TaskName: "spec"}}},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "ui_build", Purpose: "Render Fari 4 live SVG graph", DependsOn: []swarm.PendingTaskDep{{TaskName: "spec"}}},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "auth_tests", Purpose: "Verify Ed25519 stream proofs", DependsOn: []swarm.PendingTaskDep{{TaskName: "api_build"}, {TaskName: "ui_build"}}},
		{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "release", Purpose: "Ship live voice-graph demo", DependsOn: []swarm.PendingTaskDep{{TaskName: "auth_tests"}}},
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

// handleVoiceFrame verifies a Fari frame (part | end | cancel | say), broadcasts
// immediate provisional ghost edits over SSE, and commits DAG surgery on end/say.
func (s *Server) handleVoiceFrame(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	swarmID := strings.TrimSpace(r.PathValue("id"))
	var req voiceFrameReq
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

// handleVoiceAudio accepts audio (WAV/WebM/OGG) from Path B (browser mic) or
// Path A (local mic daemon), transcribes via ada.containerlabs.io, routes through
// the Fari Voice Router, verifies the Fari frame, and mutates the DAG.
func (s *Server) handleVoiceAudio(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	swarmID := strings.TrimSpace(r.PathValue("id"))
	m := s.cfg.Swarms
	snap, ok := m.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		writeErr(w, http.StatusNotFound, "swarm not found")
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
		audioBytes, err = io.ReadAll(io.LimitReader(f, maxVoiceAudioBytes))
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
		audioBytes, err = io.ReadAll(io.LimitReader(r.Body, maxVoiceAudioBytes))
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
	if len(audioBytes) == 0 {
		writeErr(w, http.StatusBadRequest, "empty audio payload")
		return
	}

	ada := s.ensureVoiceAda()
	if adaKeyOverride != "" {
		ada = voicegraph.NewAdaClient(voicegraph.AdaConfig{
			BaseURL:    ada.BaseURL(),
			APIKey:     adaKeyOverride,
			AudioModel: ada.AudioModel(),
		})
	}

	// Provide existing task names as Whisper vocabulary prompt for instant accuracy.
	taskNames := sortedTaskNames(snap)
	promptHint := "Nectere DAG commands: hold, resume, skip, cancel, add, link, split, scratch that. Tasks: " + strings.Join(taskNames, ", ")

	tr, err := ada.TranscribeAudio(r.Context(), audioBytes, filename, modelOverride, promptHint)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if source == "" {
		source = "path_b_browser"
	}
	req := voiceFrameReq{
		Kind:       kind,
		Transcript: tr.Text,
		UseAdaLLM:  useAdaLLM,
		Source:     source,
	}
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
	m := s.cfg.Swarms
	snap, ok := m.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return voiceFrameResp{}, http.StatusNotFound, fmt.Errorf("swarm %q not found", swarmID)
	}
	existingTasks := sortedTaskNames(snap)

	var edit voicegraph.GraphEdit
	var parseMs float64
	if req.Edit != nil && req.Edit.Op != "" {
		edit = *req.Edit
		if edit.Transcript == "" {
			edit.Transcript = req.Transcript
		}
		if edit.Source == "" {
			edit.Source = "explicit"
		}
	} else {
		edit = voicegraph.ParseSpokenEdit(req.Transcript, existingTasks)
		parseMs = edit.ParseMs
		if edit.Op == "noop" && req.UseAdaLLM && strings.TrimSpace(req.Transcript) != "" {
			ada := s.ensureVoiceAda()
			if adaEdit, llmMs, err := ada.ParseGraphEditWithAda(ctx, req.Transcript, existingTasks); err == nil && adaEdit.Op != "" {
				edit = adaEdit
				parseMs += llmMs
			}
		}
	}

	vs, err := s.ensureVoiceHub().GetOrCreate(swarmID)
	if err != nil {
		return voiceFrameResp{}, http.StatusInternalServerError, err
	}
	frameRes, err := vs.Submit(req.Kind, edit)
	if err != nil {
		return voiceFrameResp{}, http.StatusBadRequest, err
	}

	source := req.Source
	if source == "" {
		source = "text_sim"
	}

	resp := voiceFrameResp{
		SwarmID:    swarmID,
		Source:     source,
		Transcript: edit.Transcript,
		AudioModel: audioModel,
		Frame:      frameRes,
		Action:     "voice_" + frameRes.Kind,
	}

	var dagMs float64
	var updatedSnap *swarm.SwarmSnapshot
	if frameRes.Kind == "end" || frameRes.Kind == "say" {
		if frameRes.Edit.Op != "" && frameRes.Edit.Op != "noop" && frameRes.Edit.Op != "cancel_draft" {
			dagStart := time.Now()
			action, mutErr := applyVoiceDagEdit(m, snap, frameRes.Edit)
			dagMs = float64(time.Since(dagStart).Microseconds()) / 1000.0
			if mutErr != nil {
				resp.Error = mutErr.Error()
				resp.Action = "voice_error"
			} else {
				resp.Applied = true
				resp.Action = action
				s.invalidateSwarmSnapshotCache(swarmID)
				updatedSnap, _ = m.GetSwarmReadOnly(swarmID)
				s.broadcastSwarmImmediate(swarmID, updatedSnap, action)
			}
		}
	}

	resp.Timing = voiceTiming{
		TranscribeMs:  transcribeMs,
		ParseMs:       parseMs,
		FariVerifyMs:  frameRes.VerifyMs,
		DagMutateMs:   dagMs,
		TotalServerMs: float64(time.Since(totalStart).Microseconds()) / 1000.0,
		ClientMs:      req.ClientMs,
	}

	// Broadcast immediate SSE voice_graph event so /voice updates in <10ms
	// for both Path A (local mic daemon) and Path B (browser mic).
	s.broadcastVoiceGraphImmediate(swarmID, resp)

	if updatedSnap != nil {
		resp.Swarm = swarmOutcomeResponse(m, updatedSnap, r)
	}
	return resp, http.StatusOK, nil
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
			SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: reason,
		})
		return "task_skipped", err
	case "cancel_task":
		_, err := m.CancelTask(swarm.CancelTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: edit.Task, Reason: reason,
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
			DependsOn:    deps,
		})
		return "task_created", err
	case "link":
		if len(edit.After) == 0 {
			return "", fmt.Errorf("link requires a dependency task")
		}
		var deps []swarm.PendingTaskDep
		for _, d := range edit.After {
			deps = append(deps, swarm.PendingTaskDep{TaskName: d})
		}
		_, err := m.RewireTask(swarm.RewireTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coord,
			TaskName:     edit.Task,
			DependsOn:    deps,
			Reason:       reason,
		})
		return "task_rewired", err
	case "split":
		if len(edit.Subtasks) < 2 {
			return "", fmt.Errorf("split requires at least 2 subtasks")
		}
		subs := make([]swarm.CreateTaskRequest, 0, len(edit.Subtasks))
		for _, name := range edit.Subtasks {
			subs = append(subs, swarm.CreateTaskRequest{
				SwarmID:      snap.SwarmID,
				CallerConvID: coord,
				Name:         name,
				Purpose:      "Split from " + edit.Task + ": " + name,
			})
		}
		_, err := m.SplitTask(swarm.SplitTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coord,
			TaskName:     edit.Task,
			Subtasks:     subs,
			Reason:       reason,
		})
		return "task_split", err
	default:
		return "noop", nil
	}
}
