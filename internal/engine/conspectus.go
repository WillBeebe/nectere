package engine

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	conspectusBinEnv  = "NECTERE_CONSPECTUS_BIN"
	conspectusKeyEnv  = "NECTERE_CONSPECTUS_KEY"
	conspectusTimeout = 10 * time.Second
	conspectusMarker  = "Conspectus v1 "
)

// ConspectusRecord is an operator locator and a pair of independent verification
// pins. Keep directory names, source content and key paths out of the run.
type ConspectusRecord struct {
	Session  string `json:"session"`
	Protocol string `json:"protocol"`
	Event    string `json:"event"`
	Signer   string `json:"signer"`
	Head     string `json:"head"`
}

func (r ConspectusRecord) assessment() string {
	// Short enough to retain verbatim in the signed Nexum return manifest.
	return conspectusMarker + r.Signer + " " + r.Head
}

type observerConfig struct{ bin, key, dir, grant string }

func (m *Manager) observerConfig(spec leaseworker.Spec) (*observerConfig, error) {
	bin, hasBin := os.LookupEnv(conspectusBinEnv)
	key, hasKey := os.LookupEnv(conspectusKeyEnv)
	if !hasBin && !hasKey {
		return nil, nil
	}
	if spec.WorkspaceScopes == nil {
		return nil, errors.New("Conspectus requires explicit workspace_scopes")
	}
	if !filepath.IsAbs(bin) || !filepath.IsAbs(key) || m.dataDir == "" {
		return nil, errors.New("Conspectus requires a data directory and absolute NECTERE_CONSPECTUS_BIN and NECTERE_CONSPECTUS_KEY")
	}
	if st, err := os.Lstat(key); err != nil || !st.Mode().IsRegular() || (st.Mode().Perm() != 0600 && st.Mode().Perm() != 0400) {
		return nil, errors.New("Conspectus requires a private 0600 or 0400 signing key")
	}
	for _, p := range []*string{&bin, &key} {
		canonical, err := filepath.EvalSymlinks(*p)
		if err != nil || workspaceContains(spec.Workspace, canonical) {
			return nil, errors.New("Conspectus executable and signing key must resolve outside the workspace")
		}
		*p = canonical
	}
	if st, err := os.Stat(bin); err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0111 == 0 {
		return nil, errors.New("Conspectus requires a regular executable")
	}
	dir, err := filepath.Abs(m.dataDir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil || workspaceContains(spec.Workspace, dir) || workspaceContains(dir, spec.Workspace) {
		return nil, errors.New("Conspectus requires a private data directory separate from the workspace")
	}
	dir = filepath.Join(dir, "conspectus")
	if leaseworker.IsRuntimePath(key) || leaseworker.IsRuntimePath(dir) {
		return nil, errors.New("Conspectus key and journal must be outside worker runtime mounts")
	}
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, errors.New("cannot create Conspectus journal directory")
	}
	if st, err := os.Lstat(dir); err != nil || !st.IsDir() || st.Mode().Perm() != 0700 {
		return nil, errors.New("Conspectus requires a private 0700 journal directory")
	}
	return &observerConfig{bin: bin, key: key, dir: dir, grant: spec.Digest(spec.Workspace)}, nil
}

func workspaceContains(root, p string) bool {
	return p == root || strings.HasPrefix(p, root+string(filepath.Separator))
}

// The launcher's filesystem lock covers the command only. Keep another
// observed job out from before activation through the final checkpoint.
func (m *Manager) holdObservedWorkspace(root string) (func(), error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for active := range m.observedWorkspaces {
		if workspaceContains(active, root) || workspaceContains(root, active) {
			return nil, errors.New("Conspectus workspace already in use")
		}
	}
	if m.observedWorkspaces == nil {
		m.observedWorkspaces = make(map[string]bool)
	}
	m.observedWorkspaces[root] = true
	return func() {
		m.mu.Lock()
		delete(m.observedWorkspaces, root)
		m.mu.Unlock()
	}, nil
}

func (m *Manager) recordObservation(runID, node string, r ConspectusRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.runs[runID]
	ns := st.Nodes[node]
	if n := len(ns.Conspectus); n > 0 && ns.Conspectus[n-1].Session == r.Session {
		ns.Conspectus[n-1] = r
	} else {
		ns.Conspectus = append(ns.Conspectus, r)
	}
	st.UpdatedAt = time.Now().UTC()
	m.persistLocked(st)
}

type observationRequest struct {
	Session     string                       `json:"session"`
	Agent       string                       `json:"agent"`
	Run         string                       `json:"run"`
	Node        string                       `json:"node"`
	Task        string                       `json:"task"`
	Protocol    string                       `json:"protocol"`
	Generation  uint64                       `json:"generation"`
	Grant       string                       `json:"grant"`
	Reservation string                       `json:"reservation,omitempty"`
	Fence       uint64                       `json:"fence,omitempty"`
	Scopes      []leaseworker.WorkspaceScope `json:"scopes"`
}

type observationAck struct {
	Event    string `json:"event"`
	Sequence uint64 `json:"sequence"`
	Signer   string `json:"signer"`
	Head     string `json:"head"`
}

func validObservationHex(s string, n int) bool {
	if len(s) != n || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func readObservationAck(reader *bufio.Reader, event string, seq uint64) (observationAck, error) {
	var ack observationAck
	line, err := reader.ReadSlice('\n')
	if err != nil || json.Unmarshal(line, &ack) != nil || ack.Event != event || ack.Sequence != seq ||
		!validObservationHex(ack.Head, 64) || !validObservationHex(ack.Signer, 64) {
		return observationAck{}, errors.New("Conspectus missing or invalid " + event + " acknowledgement")
	}
	return ack, nil
}

// An observation process owns the in-memory baseline. It is a sibling of
// the worker under the trusted manager, never a subprocess of the workload.
type workerObserver struct {
	cfg     *observerConfig
	record  ConspectusRecord
	stdin   io.WriteCloser
	reader  *bufio.Reader
	cancel  context.CancelFunc
	done    chan struct{}
	exitErr error // readable after done closes
}

func (cfg *observerConfig) start(ctx context.Context, runID string, a *nexumledger.ActiveAttempt, spec leaseworker.Spec, fg *fabricaadmit.Grant) (*workerObserver, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	lease := a.Lease
	req := observationRequest{
		Session: hex.EncodeToString(nonce[:]), Agent: lease.WorkerID, Run: runID, Node: a.NodeID,
		Task: lease.TaskID, Protocol: lease.ProtocolID, Generation: lease.Generation,
		Grant: cfg.grant, Scopes: []leaseworker.WorkspaceScope{},
	}
	if fg != nil {
		req.Reservation, req.Fence = fg.Reservation.ID, fg.Reservation.FenceToken
	}
	for _, scope := range *spec.WorkspaceScopes {
		rel, err := filepath.Rel(spec.Workspace, scope.Path)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, errors.New("Conspectus scope outside worker grant")
		}
		scope.Path = filepath.ToSlash(rel)
		req.Scopes = append(req.Scopes, scope)
	}

	// Cancellation terminates the worker first. Give its final observation a
	// separate bounded interval even if the run context was cancelled.
	life, cancel := context.WithCancel(context.Background())
	journal := filepath.Join(cfg.dir, req.Session+".jsonl")
	cmd := exec.CommandContext(life, cfg.bin, "observe", "--key", cfg.key, "--journal", journal, "--root", spec.Workspace)
	cmd.Dir, cmd.Env = cfg.dir, []string{}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	out, writer, err := os.Pipe()
	if err != nil {
		cancel()
		stdin.Close()
		return nil, err
	}
	cmd.Stdout = writer
	err = cmd.Start()
	writer.Close()
	if err != nil {
		cancel()
		stdin.Close()
		out.Close()
		return nil, errors.New("cannot start Conspectus observer")
	}
	o := &workerObserver{
		cfg: cfg, stdin: stdin, reader: bufio.NewReader(out), done: make(chan struct{}),
		cancel: func() { cancel(); out.Close(); stdin.Close() },
	}
	go func() { o.exitErr = cmd.Wait(); close(o.done) }()
	deadline, stop := context.WithDeadline(ctx, minTime(a.WorkerDeadline, time.Now().Add(conspectusTimeout)))
	defer stop()
	abort := context.AfterFunc(deadline, o.cancel)
	ack, err := o.exchange(req, "activate", 1)
	if !abort() || deadline.Err() != nil || err != nil {
		o.shutdown()
		if err != nil {
			return nil, err
		}
		return nil, deadline.Err()
	}
	o.record = ConspectusRecord{Session: req.Session, Protocol: lease.ProtocolID, Event: ack.Event, Head: ack.Head, Signer: ack.Signer}
	return o, nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (o *workerObserver) shutdown() {
	o.cancel()
	<-o.done
}

func (o *workerObserver) exchange(req any, event string, seq uint64) (observationAck, error) {
	if err := json.NewEncoder(o.stdin).Encode(req); err != nil {
		return observationAck{}, errors.New("Conspectus observer unavailable")
	}
	return readObservationAck(o.reader, event, seq)
}

func (o *workerObserver) finish(event string) error {
	defer o.shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), conspectusTimeout)
	defer cancel()
	stop := context.AfterFunc(ctx, o.cancel)
	defer stop()
	ack, err := o.exchange(map[string]string{"event": event}, event, 2)
	if err != nil {
		return err
	}
	o.stdin.Close()
	if _, err := o.reader.ReadByte(); err != io.EOF {
		return errors.New("unexpected Conspectus trailing output")
	}
	<-o.done
	if o.exitErr != nil || ack.Signer != o.record.Signer || ack.Head == o.record.Head {
		return errors.New("Conspectus closure was not confirmed")
	}
	record := o.record
	record.Head, record.Event = ack.Head, event
	if err := o.cfg.verify(ctx, record); err != nil {
		return err
	}
	o.record = record
	return nil
}

func (cfg *observerConfig) verify(ctx context.Context, r ConspectusRecord) error {
	if !validObservationHex(r.Session, 32) || !validObservationHex(r.Signer, 64) || !validObservationHex(r.Head, 64) {
		return errors.New("invalid Conspectus record")
	}
	ctx, cancel := context.WithTimeout(ctx, conspectusTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, cfg.bin, "verify", "--journal", filepath.Join(cfg.dir, r.Session+".jsonl"),
		"--signer", r.Signer, "--head", r.Head, "--grant", cfg.grant)
	cmd.Dir, cmd.Env = cfg.dir, []string{}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return errors.New("cannot start Conspectus verifier")
	}
	stop := context.AfterFunc(ctx, func() { out.Close() })
	defer stop()
	reader := bufio.NewReader(out)
	ack, err := readObservationAck(reader, r.Event, 2)
	if err == nil {
		if _, end := reader.ReadByte(); end != io.EOF {
			err = errors.New("unexpected verifier output")
		}
	}
	if err != nil {
		cancel()
	}
	if exit := cmd.Wait(); exit != nil || ctx.Err() != nil || err != nil || ack.Head != r.Head || ack.Signer != r.Signer {
		return errors.New("Conspectus journal verification failed")
	}
	return nil
}

// Called only after the signed Nexum worker handoff has verified. A mutable
// local record cannot substitute a different signer/head or omit an observation.
func (m *Manager) verifyObservedWorker(ctx context.Context, spec leaseworker.Spec, original *nexumledger.FinalizedNode, records []ConspectusRecord) error {
	h, err := nex.DecodeTaskHandoffV3Strict(original.HandoffJSON)
	if err != nil {
		return err
	}
	var assessment string
	for _, st := range h.Transcript.Stages {
		if h.Terminal.SelectedStageID != "" && st.StageID != h.Terminal.SelectedStageID {
			continue
		}
		for _, rev := range st.Reviews {
			if rev.Assessment != "" {
				assessment = rev.Assessment
			}
		}
	}
	reason := h.Terminal.ReasonHash
	cfg, err := m.observerConfig(spec)
	if err != nil {
		return err
	}
	if cfg == nil && len(records) == 0 && !strings.HasPrefix(assessment, conspectusMarker) {
		return nil
	}
	if cfg == nil || len(records) == 0 {
		return errors.New("Conspectus required for this checkpoint")
	}
	r := records[len(records)-1]
	wantAssessment := r.assessment()
	if r.Event != "complete" || r.Protocol != original.ProtocolID || assessment != wantAssessment || reason != nex.Hash(wantAssessment) {
		return fmt.Errorf("Conspectus pins differ from the signed handoff for %q", original.NodeID)
	}
	return cfg.verify(ctx, r)
}
