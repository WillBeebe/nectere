package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/agentremote"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Authorization never comes from a swarm, repo, policy supplied in a request,
// or the contents of a browser preference. A running writer gets a short
// in-memory grant, renewed only while the operator's file stays identical.
type recordingGrant struct {
	token    uint64
	policy   recordpolicy.Policy
	expires  time.Time
	listener *agentlisten.Listener
	plan     agentPlan
	sources  *agentSources
}

// recordingBusy serializes start/stop transitions for a single recording ID
// without holding s.recordMu across disk verification or SSH/socket teardown.
type recordingBusy struct {
	done     chan struct{}
	starting bool
	grant    *recordingGrant // non-nil only during the final commit phase of startRecording
}

var (
	nextRecordingGrantID atomic.Uint64
	errPolicyChanged     = errors.New("recording policy changed")
	errAgentListener     = errors.New("could not open local agent listener")
	binTokBufPool        sync.Pool // *[]byte
)

const (
	maxRecordingWaitMS   = 15000
	maxPooledBinTokBytes = 2 << 20
)

func (s *Server) recordingAllowed(id string, private bool) bool {
	item, ok := s.recordGrants.Load(id)
	if !ok {
		return false
	}
	switch g := item.(type) {
	case recordingGrant:
		return time.Now().Before(g.expires) && g.policy.Allows(private)
	case recordingBusy:
		return g.grant != nil && time.Now().Before(g.grant.expires) && g.grant.policy.Allows(private)
	default:
		return false
	}
}

func (s *Server) watchRecording(id string, grant recordingGrant) {
	time.AfterFunc(500*time.Millisecond, func() {
		v, ok := s.recordGrants.Load(id)
		cur, isGrant := v.(recordingGrant)
		if !ok || !isGrant || cur.token != grant.token || cur.expires != grant.expires {
			return
		}
		policy, err := recordpolicy.Load(id)
		plan, planErr := recordingPlan(id, policy)
		active := s.recordings.IsActive(id)
		s.recordMu.Lock()
		v, ok = s.recordGrants.Load(id)
		cur, isGrant = v.(recordingGrant)
		if !ok || !isGrant || cur.token != grant.token || cur.expires != grant.expires {
			s.recordMu.Unlock()
			return
		}
		if err != nil || planErr != nil || plan.grant != grant.plan.grant || !active || policy.Digest() != grant.policy.Digest() || !time.Now().Before(grant.expires) {
			done := make(chan struct{})
			s.recordGrants.Store(id, recordingBusy{done: done})
			s.recordMu.Unlock()
			s.teardownRecording(id, "policy changed or expired", &cur, done)
			return
		}
		cur.expires = time.Now().Add(2 * time.Second)
		s.recordGrants.Store(id, cur)
		s.recordMu.Unlock()
		s.watchRecording(id, cur)
	})
}

func (s *Server) teardownRecording(id, reason string, g *recordingGrant, done chan struct{}) {
	defer func() {
		s.recordMu.Lock()
		if v, ok := s.recordGrants.Load(id); ok {
			if b, isBusy := v.(recordingBusy); isBusy && b.done == done {
				s.recordGrants.Delete(id)
			}
		}
		s.recordMu.Unlock()
		close(done)
	}()
	if g != nil {
		g.sources.close()
		if g.listener != nil {
			g.listener.Close()
		}
	}
	s.recordings.StopWithReason(id, reason)
}

func (s *Server) stopRecording(id, reason string) {
	for {
		s.recordMu.Lock()
		v, ok := s.recordGrants.Load(id)
		if ok {
			if b, isBusy := v.(recordingBusy); isBusy {
				s.recordMu.Unlock()
				<-b.done
				if b.starting {
					continue
				}
				return
			}
		}
		var g *recordingGrant
		if ok {
			if grant, isGrant := v.(recordingGrant); isGrant {
				g = &grant
			}
		}
		done := make(chan struct{})
		s.recordGrants.Store(id, recordingBusy{done: done})
		s.recordMu.Unlock()
		s.teardownRecording(id, reason, g, done)
		return
	}
}

func (s *Server) drainRecordingGrants(reason string) {
	type pendingTeardown struct {
		id   string
		g    recordingGrant
		done chan struct{}
	}
	for {
		s.recordMu.Lock()
		var teardowns []pendingTeardown
		var wait []chan struct{}
		s.recordGrants.Range(func(k, v any) bool {
			id := k.(string)
			switch x := v.(type) {
			case recordingGrant:
				done := make(chan struct{})
				s.recordGrants.Store(id, recordingBusy{done: done})
				teardowns = append(teardowns, pendingTeardown{id: id, g: x, done: done})
			case recordingBusy:
				wait = append(wait, x.done)
			}
			return true
		})
		s.recordMu.Unlock()
		for _, td := range teardowns {
			g := td.g
			s.teardownRecording(td.id, reason, &g, td.done)
		}
		for _, ch := range wait {
			<-ch
		}
		if len(teardowns) == 0 && len(wait) == 0 {
			return
		}
	}
}

func (s *Server) closeRecordings() {
	s.drainRecordingGrants("shutdown")
	s.recordings.Close()
	s.drainRecordingGrants("shutdown")
}

func (s *Server) activeRecordingTarget(id string) bool {
	if id == recordpolicy.AdaAgents {
		// The receiver creates a temporary swarm for each agent exchange.
		// The local private source outlives any one of those swarms.
		return true
	}
	if s.cfg.Swarms == nil {
		return false
	}
	snap, ok := s.cfg.Swarms.GetSwarmReadOnly(id)
	return ok && snap.Status == swarm.SwarmStatusActive
}

func (s *Server) startRecording(id string, key []byte, digest string) error {
	p, err := recordpolicy.Load(id)
	if err != nil || !p.Matches(key) || !(p.Allows(false) || p.Allows(true)) {
		return farirecord.ErrLocked
	}
	plan, err := recordingPlan(id, p)
	if err != nil {
		return err
	}
	if digest == "" || digest != plan.grant {
		return errPolicyChanged
	}
	if !s.activeRecordingTarget(id) {
		return farirecord.ErrUnavailable
	}
	var done chan struct{}
	for {
		s.recordMu.Lock()
		v, ok := s.recordGrants.Load(id)
		if !ok {
			done = make(chan struct{})
			s.recordGrants.Store(id, recordingBusy{done: done, starting: true})
			s.recordMu.Unlock()
			break
		}
		if b, isBusy := v.(recordingBusy); isBusy {
			s.recordMu.Unlock()
			<-b.done
			continue
		}
		s.recordMu.Unlock()
		return farirecord.ErrActive
	}
	cleanupDone := true
	defer func() {
		if cleanupDone {
			s.recordMu.Lock()
			if v, ok := s.recordGrants.Load(id); ok {
				if b, isBusy := v.(recordingBusy); isBusy && b.done == done {
					s.recordGrants.Delete(id)
				}
			}
			s.recordMu.Unlock()
			close(done)
		}
	}()
	rollback := func(reason string, g *recordingGrant) {
		s.recordMu.Lock()
		s.recordGrants.Store(id, recordingBusy{done: done})
		s.recordMu.Unlock()
		cleanupDone = false
		s.teardownRecording(id, reason, g, done)
	}
	st, err := s.recordings.Status(id)
	if err != nil {
		return err
	}
	if st.Active {
		return farirecord.ErrActive
	}
	salt := st.Salt
	if !st.Exists {
		salt = make([]byte, 16)
		rand.Read(salt)
	}
	ctx := farirecord.Frame{At: time.Now().UnixMilli(), Op: "recording_start", Build: activeconv.BinaryVersion, Policy: p.Digest(), Config: p.Source()}
	if err = s.recordings.StartWithContext(id, key, salt, ctx); err != nil {
		return err
	}
	// Opening an existing recording verifies its entire prefix. Do not
	// cross a policy or scope change during that work.
	current, loadErr := recordpolicy.Load(id)
	checked, planErr := recordingPlan(id, current)
	if loadErr != nil || planErr != nil || checked.grant != digest || current.Digest() != p.Digest() {
		rollback("policy changed before start", nil)
		return errPolicyChanged
	}
	grant := recordingGrant{token: nextRecordingGrantID.Add(1), policy: p, plan: plan, expires: time.Now().Add(2 * time.Second)}
	grantCopy := grant
	s.recordMu.Lock()
	s.recordGrants.Store(id, recordingBusy{done: done, starting: true, grant: &grantCopy})
	s.recordMu.Unlock()
	if id == recordpolicy.AdaAgents {
		path, err := recordpolicy.AgentSocket(p)
		fence := s.recordings.Session(id, true)
		if err != nil || fence == 0 {
			rollback("agent policy unavailable", &grant)
			return errPolicyChanged
		}
		capture := func(f farirecord.Frame) bool {
			f.Session = fence
			return s.recordings.TryCapture(id, f)
		}
		grant.listener, err = agentlisten.ListenChecked(path, capture)
		if err != nil {
			rollback("agent listener unavailable", &grant)
			return errAgentListener
		}
		grant.sources = plan.connect(capture, agentremote.Run)
	} else {
		if !s.activeRecordingTarget(id) {
			rollback("swarm ended", &grant)
			return farirecord.ErrUnavailable
		}
		s.cfg.Swarms.CaptureFariState(id)
	}
	if !s.recordings.IsActive(id) {
		rollback("shutdown", &grant)
		return farirecord.ErrUnavailable
	}
	s.recordMu.Lock()
	s.recordGrants.Store(id, grant)
	s.recordMu.Unlock()
	cleanupDone = false
	close(done)
	s.watchRecording(id, grant)
	return nil
}

// Restrict the entire recording surface to the local desktop dashboard.
// Never accept query, delegated worker, old or bearer credentials here.
func (s *Server) recordingOperator(r *http.Request) bool {
	if !s.isSidecarHeaderAuth(r) || len(r.Header.Values("X-Sidecar-Token")) != 1 ||
		subtle.ConstantTimeCompare([]byte(s.cfg.Token), []byte(r.Header.Get("X-Sidecar-Token"))) != 1 ||
		r.Header.Get("X-Nectere-Member") != "" || r.URL.RawQuery != "" {
		return false
	}
	remote, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || !net.ParseIP(remote).IsLoopback() {
		return false
	}
	_, port, err := net.SplitHostPort(dashboardAddress(r))
	if err != nil || (r.Host != dashboardAddress(r) && r.Host != "localhost:"+port) {
		return false
	}
	origin := r.Header.Get("Origin")
	scheme := "http://"
	if r.TLS != nil {
		scheme = "https://"
	}
	return (origin == "" || origin == scheme+r.Host) && r.Header.Get("Sec-Fetch-Site") != "cross-site"
}

type recordingFrameLite struct {
	farirecord.Frame
	HasBody bool `json:"has_body,omitempty"`
}

type recordingFrameBin struct {
	Sequence   int    `json:"sequence"`
	Previous   string `json:"previous"`
	Hash       string `json:"hash,omitempty"`
	At         int64  `json:"at"`
	From       string `json:"from,omitempty"`
	To         string `json:"to,omitempty"`
	Op         string `json:"op,omitempty"`
	Kind       string `json:"kind,omitempty"`
	ID         string `json:"id,omitempty"`
	Root       string `json:"root,omitempty"`
	Task       string `json:"task,omitempty"`
	Payload    string `json:"payload,omitempty"`
	TokenCount int    `json:"token_count"`
	Config     string `json:"config,omitempty"`
	Policy     string `json:"policy,omitempty"`
	Build      string `json:"build,omitempty"`
	State      string `json:"state,omitempty"`
	Call       string `json:"call,omitempty"`
	ReplyTo    string `json:"reply_to,omitempty"`
	AgentSwarm string `json:"agent_swarm,omitempty"`
	Origin     string `json:"origin,omitempty"`
	HasBody    bool   `json:"has_body,omitempty"`
}

type recordingBinMeta struct {
	Status  farirecord.Status   `json:"status"`
	More    bool                `json:"more"`
	Sources []agentStatus       `json:"sources,omitempty"`
	Frames  []recordingFrameBin `json:"frames"`
}

func stripRecordingFrames(frames []farirecord.Frame) []recordingFrameLite {
	out := make([]recordingFrameLite, len(frames))
	for i, f := range frames {
		hasBody := f.Payload != "" || f.Config != "" || f.State != ""
		if hasBody {
			f.Payload, f.Config, f.State = "", "", ""
		}
		out[i] = recordingFrameLite{Frame: f, HasBody: hasBody}
	}
	return out
}

func writeRecordingBin(w http.ResponseWriter, status farirecord.Status, more bool, sources []agentStatus, frames []farirecord.Frame, lite bool) {
	meta := recordingBinMeta{
		Status:  status,
		More:    more,
		Sources: sources,
		Frames:  make([]recordingFrameBin, len(frames)),
	}
	totalTokens := 0
	for i, f := range frames {
		bf := recordingFrameBin{
			Sequence:   f.Sequence,
			Previous:   f.Previous,
			Hash:       f.Hash,
			At:         f.At,
			From:       f.From,
			To:         f.To,
			Op:         f.Op,
			Kind:       f.Kind,
			ID:         f.ID,
			Root:       f.Root,
			Task:       f.Task,
			TokenCount: len(f.Tokens),
			Policy:     f.Policy,
			Build:      f.Build,
			Call:       f.Call,
			ReplyTo:    f.ReplyTo,
			AgentSwarm: f.AgentSwarm,
			Origin:     f.Origin,
		}
		if lite {
			bf.HasBody = f.Payload != "" || f.Config != "" || f.State != ""
		} else {
			bf.Payload = f.Payload
			bf.Config = f.Config
			bf.State = f.State
		}
		meta.Frames[i] = bf
		totalTokens += len(f.Tokens)
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "Could not encode recording.")
		return
	}
	defer clear(metaBytes)

	var tokPtr *[]byte
	var tokBytes []byte
	if need := 2 * totalTokens; need > 0 {
		if p, ok := binTokBufPool.Get().(*[]byte); ok && cap(*p) >= need {
			tokPtr = p
			tokBytes = (*p)[:need]
		} else {
			b := make([]byte, need)
			tokPtr = &b
			tokBytes = b
		}
		defer func() {
			clear(tokBytes[:cap(tokBytes)])
			if cap(tokBytes) <= maxPooledBinTokBytes {
				*tokPtr = tokBytes[:cap(tokBytes)]
				binTokBufPool.Put(tokPtr)
			}
		}()
		off := 0
		for _, f := range frames {
			for _, tok := range f.Tokens {
				binary.LittleEndian.PutUint16(tokBytes[off:off+2], tok)
				off += 2
			}
		}
	}

	var hdr [8]byte
	copy(hdr[:4], "NFRM")
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(metaBytes)))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconv.Itoa(len(hdr)+len(metaBytes)+len(tokBytes)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(hdr[:])
	_, _ = w.Write(metaBytes)
	if len(tokBytes) > 0 {
		_, _ = w.Write(tokBytes)
	}
}

func (s *Server) handleRecording(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.recordingOperator(r) {
		writeErr(w, 403, "Open the local desktop dashboard to manage recordings.")
		return
	}
	if s.recordings == nil {
		writeErr(w, 503, "Recording unavailable.")
		return
	}
	id := r.PathValue("id")
	var req struct {
		Action string `json:"action"`
		Key    []byte `json:"key"`
		After  int    `json:"after"`
		Policy string `json:"policy"`
		WaitMS int    `json:"wait_ms"`
		Format string `json:"format"`
		Lite   bool   `json:"lite"`
		Limit  int    `json:"limit"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	defer func() { clear(req.Key) }()
	if id == "" || len(id) > 256 || !strings.EqualFold(strings.TrimSpace(strings.SplitN(r.Header.Get("Content-Type"), ";", 2)[0]), "application/json") ||
		decodeStrictJSONBody(r, &req) != nil || req.After < 0 {
		writeErr(w, 400, "Invalid recording request.")
		return
	}
	if req.Format != "" && req.Format != "bin" {
		writeErr(w, 400, "Invalid recording format.")
		return
	}
	waitMS := min(max(req.WaitMS, 0), maxRecordingWaitMS)
	out := map[string]any{}
	var (
		frames     []farirecord.Frame
		more       bool
		status     farirecord.Status
		haveStatus bool
		sources    []agentStatus
		hasSources bool
		err        error
	)
	defer func() {
		for i := range frames {
			clear(frames[i].Tokens)
		}
	}()
	switch req.Action {
	case "status":
		p, _ := recordpolicy.Load(id)
		out["instructions"], out["private"] = p.Allows(false), p.Allows(true)
		plan, planErr := recordingPlan(id, p)
		out["policy"] = plan.grant
		if planErr != nil {
			out["host_error"] = true
		} else if len(plan.Hosts) > 0 {
			out["sources"] = plan.status(nil)
		}
	case "start":
		err = s.startRecording(id, req.Key, req.Policy)
	case "stop":
		// A local operator can always revoke capture, even with a lost key.
		s.stopRecording(id, "operator")
	case "read":
		frames, more, status, err = s.recordings.ReadWithStatus(id, req.Key, req.After, req.Limit)
		if err == nil && len(frames) == 0 && status.Active && waitMS > 0 {
			waitCtx, cancel := context.WithTimeout(r.Context(), time.Duration(waitMS)*time.Millisecond)
			changed := s.recordings.WaitChange(waitCtx, id, req.After)
			cancel()
			if r.Context().Err() != nil {
				return
			}
			if changed {
				frames, more, status, err = s.recordings.ReadWithStatus(id, req.Key, req.After, req.Limit)
			}
		}
		haveStatus = err == nil
	case "verify":
		out["count"], out["root"], err = s.recordings.Verify(id, req.Key)
		out["swarm"] = id
		out["format"] = "nectere/fari-recording/v1"
	case "delete":
		err = s.recordings.Delete(id, req.Key)
	default:
		writeErr(w, 400, "Unknown recording action.")
		return
	}
	if err == nil {
		if !haveStatus {
			status, err = s.recordings.Status(id)
		}
		if err == nil && id == recordpolicy.AdaAgents {
			if v, ok := s.recordGrants.Load(id); ok {
				if g, isGrant := v.(recordingGrant); isGrant {
					sources = g.plan.status(g.sources)
					hasSources = true
				}
			}
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, errAgentHosts):
			writeErr(w, 409, "Check the private Ada hosts file and its policy binding before recording.")
		case errors.Is(err, errPolicyChanged):
			writeErr(w, 409, "Policy changed. Refresh and review the recording scopes.")
		case errors.Is(err, errAgentListener):
			writeErr(w, 409, "Cannot start the local Ada listener. Check for another recording or a stale socket in the private policy directory.")
		case errors.Is(err, farirecord.ErrLocked):
			writeErr(w, 403, "Check the key, recording integrity and local policy.")
		case errors.Is(err, farirecord.ErrActive):
			writeErr(w, 409, "Recording is already active.")
		case errors.Is(err, farirecord.ErrFull), errors.Is(err, farirecord.ErrFailed):
			writeErr(w, 409, "This recording is full or interrupted.")
		default:
			writeErr(w, 409, "Recording unavailable for this source.")
		}
		return
	}
	if req.Action == "read" {
		if req.Format == "bin" {
			writeRecordingBin(w, status, more, sources, frames, req.Lite)
			return
		}
		if frames == nil {
			frames = []farirecord.Frame{}
		}
		if req.Lite {
			out["frames"] = stripRecordingFrames(frames)
		} else {
			out["frames"] = frames
		}
		out["more"] = more
	}
	out["status"] = status
	if hasSources {
		out["sources"] = sources
	}
	writeJSON(w, http.StatusOK, out)
}
