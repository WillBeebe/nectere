package server

import (
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/agentlisten"
	"github.com/WillBeebe/nectere/internal/farirecord"
	"github.com/WillBeebe/nectere/internal/recordpolicy"
	"github.com/WillBeebe/nectere/internal/swarm"
)

// Authorization never comes from a swarm, repo, policy supplied in a request,
// or the contents of a browser preference. A running writer gets a short
// in-memory grant, renewed only while the operator's file stays identical.
type recordingGrant struct {
	policy   recordpolicy.Policy
	expires  time.Time
	listener *agentlisten.Listener
}

var errPolicyChanged = errors.New("recording policy changed")
var errAgentListener = errors.New("could not open local agent listener")

func (s *Server) recordingAllowed(id string, private bool) bool {
	item, ok := s.recordGrants.Load(id)
	if !ok {
		return false
	}
	g := item.(recordingGrant)
	return time.Now().Before(g.expires) && g.policy.Allows(private)
}

func (s *Server) watchRecording(id string, grant recordingGrant) {
	time.AfterFunc(500*time.Millisecond, func() {
		s.recordMu.Lock()
		defer s.recordMu.Unlock()
		v, ok := s.recordGrants.Load(id)
		if !ok || v.(recordingGrant).expires != grant.expires {
			return
		}
		policy, err := recordpolicy.Load(id)
		st, stErr := s.recordings.Status(id)
		if err != nil || stErr != nil || !st.Active || policy.Digest() != grant.policy.Digest() || !time.Now().Before(grant.expires) {
			s.stopRecording(id, "policy changed or expired")
			return
		}
		grant.expires = time.Now().Add(2 * time.Second)
		s.recordGrants.Store(id, grant)
		s.watchRecording(id, grant)
	})
}

func (s *Server) stopRecording(id, reason string) {
	if v, ok := s.recordGrants.LoadAndDelete(id); ok {
		if l := v.(recordingGrant).listener; l != nil {
			l.Close()
		}
	}
	s.recordings.StopWithReason(id, reason)
}

func (s *Server) closeRecordings() {
	s.recordMu.Lock()
	defer s.recordMu.Unlock()
	s.stopRecording(recordpolicy.AdaAgents, "shutdown")
	s.recordGrants.Clear()
	s.recordings.Close()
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
	s.recordMu.Lock()
	defer s.recordMu.Unlock()
	p, err := recordpolicy.Load(id)
	if err != nil || !p.Matches(key) || !(p.Allows(false) || p.Allows(true)) {
		return farirecord.ErrLocked
	}
	if digest == "" || digest != p.Digest() {
		return errPolicyChanged
	}
	if !s.activeRecordingTarget(id) {
		return farirecord.ErrUnavailable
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
	if current, err := recordpolicy.Load(id); err != nil || current.Digest() != digest {
		s.stopRecording(id, "policy changed before start")
		return errPolicyChanged
	}
	grant := recordingGrant{policy: p, expires: time.Now().Add(2 * time.Second)}
	s.recordGrants.Store(id, grant)
	if id == recordpolicy.AdaAgents {
		path, err := recordpolicy.AgentSocket(p)
		fence := s.recordings.Session(id, true)
		if err != nil || fence == 0 {
			s.stopRecording(id, "agent policy unavailable")
			return errPolicyChanged
		}
		grant.listener, err = agentlisten.Listen(path, func(f farirecord.Frame) {
			f.Session = fence
			s.recordings.Capture(id, f)
		})
		if err != nil {
			s.stopRecording(id, "agent listener unavailable")
			return errAgentListener
		}
		s.recordGrants.Store(id, grant)
	} else {
		if !s.activeRecordingTarget(id) {
			s.stopRecording(id, "swarm ended")
			return farirecord.ErrUnavailable
		}
		s.cfg.Swarms.CaptureFariState(id)
	}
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
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	defer func() { clear(req.Key) }()
	if id == "" || len(id) > 256 || !strings.EqualFold(strings.TrimSpace(strings.SplitN(r.Header.Get("Content-Type"), ";", 2)[0]), "application/json") ||
		decodeStrictJSONBody(r, &req) != nil || req.After < 0 {
		writeErr(w, 400, "Invalid recording request.")
		return
	}
	out := map[string]any{}
	var err error
	switch req.Action {
	case "status":
		p, _ := recordpolicy.Load(id)
		out["instructions"], out["private"] = p.Allows(false), p.Allows(true)
		out["policy"] = p.Digest()
	case "start":
		err = s.startRecording(id, req.Key, req.Policy)
	case "stop":
		// A local operator can always revoke capture, even with a lost key.
		s.recordMu.Lock()
		s.stopRecording(id, "operator")
		s.recordMu.Unlock()
	case "read":
		out["frames"], out["more"], err = s.recordings.Read(id, req.Key, req.After)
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
		out["status"], err = s.recordings.Status(id)
	}
	if err != nil {
		switch {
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
	writeJSON(w, http.StatusOK, out)
}
