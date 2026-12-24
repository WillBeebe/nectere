package engine

import (
	"bufio"
	"context"
	"crypto/ed25519"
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
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum/conspectus"
)

const (
	// conspectusBinEnv is deprecated and retained for one release as an opt-in
	// external observer subprocess fallback. When unset and NECTERE_CONSPECTUS_KEY
	// is configured, Nectere runs github.com/WillBeebe/speculum/conspectus in-process.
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
	if hasBin {
		if !filepath.IsAbs(bin) || !filepath.IsAbs(key) || m.dataDir == "" {
			return nil, errors.New("Conspectus requires a data directory and absolute NECTERE_CONSPECTUS_BIN and NECTERE_CONSPECTUS_KEY")
		}
	} else if !filepath.IsAbs(key) || m.dataDir == "" {
		return nil, errors.New("Conspectus requires a data directory and absolute NECTERE_CONSPECTUS_KEY")
	}
	if st, err := os.Lstat(key); err != nil || !st.Mode().IsRegular() || (st.Mode().Perm() != 0600 && st.Mode().Perm() != 0400) {
		return nil, errors.New("Conspectus requires a private 0600 or 0400 signing key")
	}
	canonicalKey, err := filepath.EvalSymlinks(key)
	if err != nil || workspaceContains(spec.Workspace, canonicalKey) {
		return nil, errors.New("Conspectus executable and signing key must resolve outside the workspace")
	}
	key = canonicalKey
	if hasBin {
		canonicalBin, err := filepath.EvalSymlinks(bin)
		if err != nil || workspaceContains(spec.Workspace, canonicalBin) {
			return nil, errors.New("Conspectus executable and signing key must resolve outside the workspace")
		}
		bin = canonicalBin
		if st, err := os.Stat(bin); err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0111 == 0 {
			return nil, errors.New("Conspectus requires a regular executable")
		}
	} else {
		bin = ""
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

// An observation session owns the in-memory baseline under the trusted manager,
// never as a subprocess of the workload. By default it runs speculum/conspectus
// in-process; setting NECTERE_CONSPECTUS_BIN retains the deprecated external
// observer subprocess fallback for one release.
type workerObserver struct {
	cfg      *observerConfig
	record   ConspectusRecord
	inProc   *conspectus.Observer
	journal  *os.File
	stdin    io.WriteCloser
	reader   *bufio.Reader
	cancel   context.CancelFunc
	done     chan struct{}
	doneOnce sync.Once
	exitErr  error // readable after done closes (subprocess mode)
}

func loadConspectusKey(keyPath string) (ed25519.PrivateKey, error) {
	lstat, err := os.Lstat(keyPath)
	if err != nil || !lstat.Mode().IsRegular() || (lstat.Mode().Perm() != 0600 && lstat.Mode().Perm() != 0400) {
		return nil, errors.New("Conspectus requires a private 0600 or 0400 signing key")
	}
	root, err := os.OpenRoot(filepath.Dir(keyPath))
	if err != nil {
		return nil, errors.New("Conspectus cannot open signing key directory")
	}
	defer root.Close()
	f, err := root.Open(filepath.Base(keyPath))
	if err != nil {
		return nil, errors.New("Conspectus cannot open signing key")
	}
	defer f.Close()
	fstat, err := f.Stat()
	if err != nil || !fstat.Mode().IsRegular() || !os.SameFile(lstat, fstat) || (fstat.Mode().Perm() != 0600 && fstat.Mode().Perm() != 0400) {
		return nil, errors.New("Conspectus requires a private 0600 or 0400 signing key")
	}
	seed, err := io.ReadAll(io.LimitReader(f, ed25519.SeedSize+1))
	if err != nil || len(seed) != ed25519.SeedSize {
		clear(seed)
		return nil, errors.New("Conspectus invalid Ed25519 signing key")
	}
	priv := ed25519.NewKeyFromSeed(seed)
	clear(seed)
	return priv, nil
}

func createConspectusJournal(dir, filename string) (*os.File, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, errors.New("Conspectus cannot open journal directory")
	}
	defer root.Close()
	f, err := root.OpenFile(filename, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, errors.New("Conspectus cannot create journal file")
	}
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0600 {
		_ = f.Close()
		return nil, errors.New("Conspectus journal must be a private 0600 regular file")
	}
	return f, nil
}

func (cfg *observerConfig) start(ctx context.Context, runID string, a *nexumledger.ActiveAttempt, spec leaseworker.Spec, reservationID string, fence uint64) (*workerObserver, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	lease := a.Lease
	req := observationRequest{
		Session: hex.EncodeToString(nonce[:]), Agent: lease.WorkerID, Run: runID, Node: a.NodeID,
		Task: lease.TaskID, Protocol: lease.ProtocolID, Generation: lease.Generation,
		Grant: cfg.grant, Reservation: reservationID, Fence: fence, Scopes: []leaseworker.WorkspaceScope{},
	}
	for _, scope := range *spec.WorkspaceScopes {
		rel, err := filepath.Rel(spec.Workspace, scope.Path)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, errors.New("Conspectus scope outside worker grant")
		}
		scope.Path = filepath.ToSlash(rel)
		req.Scopes = append(req.Scopes, scope)
	}
	if cfg.bin == "" {
		return cfg.startInProcess(ctx, a, spec.Workspace, req)
	}
	return cfg.startSubprocess(ctx, a, spec.Workspace, req)
}

func (cfg *observerConfig) startInProcess(ctx context.Context, a *nexumledger.ActiveAttempt, workspace string, req observationRequest) (*workerObserver, error) {
	priv, err := loadConspectusKey(cfg.key)
	if err != nil {
		return nil, err
	}
	defer clear(priv)

	scopes := make([]conspectus.Scope, 0, len(req.Scopes))
	for _, s := range req.Scopes {
		scopes = append(scopes, conspectus.Scope{Kind: s.Kind, Path: s.Path, Access: s.Access})
	}
	binding := conspectus.Binding{
		Session:     req.Session,
		Agent:       req.Agent,
		Run:         req.Run,
		Node:        req.Node,
		Task:        req.Task,
		Protocol:    req.Protocol,
		Generation:  req.Generation,
		Grant:       req.Grant,
		Reservation: req.Reservation,
		Fence:       req.Fence,
		Scopes:      scopes,
	}

	journal, err := createConspectusJournal(cfg.dir, req.Session+".jsonl")
	if err != nil {
		return nil, err
	}
	deadline, stop := context.WithDeadline(ctx, minTime(a.WorkerDeadline, time.Now().Add(conspectusTimeout)))
	defer stop()

	obs, ack, err := conspectus.Start(deadline, journal, priv, workspace, binding, nil)
	if err != nil || deadline.Err() != nil || ack.Event != "activate" || ack.Sequence != 1 ||
		!validObservationHex(ack.Head, 64) || !validObservationHex(ack.Signer, 64) {
		_ = journal.Close()
		if err != nil {
			return nil, fmt.Errorf("Conspectus in-process activate failed: %w", err)
		}
		if deadline.Err() != nil {
			return nil, deadline.Err()
		}
		return nil, errors.New("Conspectus missing or invalid activate acknowledgement")
	}

	o := &workerObserver{
		cfg:     cfg,
		inProc:  obs,
		journal: journal,
		done:    make(chan struct{}),
		record: ConspectusRecord{
			Session:  req.Session,
			Protocol: req.Protocol,
			Event:    ack.Event,
			Head:     ack.Head,
			Signer:   ack.Signer,
		},
	}
	o.cancel = func() {
		if o.journal != nil {
			_ = o.journal.Close()
		}
		o.doneOnce.Do(func() { close(o.done) })
	}
	return o, nil
}

func (cfg *observerConfig) startSubprocess(ctx context.Context, a *nexumledger.ActiveAttempt, workspace string, req observationRequest) (*workerObserver, error) {
	// Cancellation terminates the worker first. Give its final observation a
	// separate bounded interval even if the run context was cancelled.
	life, cancel := context.WithCancel(context.Background())
	journal := filepath.Join(cfg.dir, req.Session+".jsonl")
	cmd := exec.CommandContext(life, cfg.bin, "observe", "--key", cfg.key, "--journal", journal, "--root", workspace)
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
	go func() { o.exitErr = cmd.Wait(); o.doneOnce.Do(func() { close(o.done) }) }()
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
	o.record = ConspectusRecord{Session: req.Session, Protocol: req.Protocol, Event: ack.Event, Head: ack.Head, Signer: ack.Signer}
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
	if o.inProc != nil {
		ack, err := o.inProc.Observe(ctx, event)
		closeErr := o.journal.Close()
		o.journal = nil
		if err != nil {
			return fmt.Errorf("Conspectus in-process %s failed: %w", event, err)
		}
		if closeErr != nil {
			return fmt.Errorf("Conspectus journal close failed: %w", closeErr)
		}
		if ack.Event != event || ack.Sequence != 2 || !validObservationHex(ack.Head, 64) ||
			!validObservationHex(ack.Signer, 64) || ack.Signer != o.record.Signer || ack.Head == o.record.Head {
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
	if cfg.bin == "" {
		return cfg.verifyInProcess(ctx, r)
	}
	return cfg.verifySubprocess(ctx, r)
}

func (cfg *observerConfig) verifyInProcess(ctx context.Context, r ConspectusRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(cfg.dir)
	if err != nil {
		return errors.New("Conspectus journal verification failed")
	}
	defer root.Close()
	name := r.Session + ".jsonl"
	leaf, err := root.Lstat(name)
	if err != nil || !leaf.Mode().IsRegular() || leaf.Size() > conspectus.MaxJournalBytes {
		return errors.New("Conspectus journal verification failed")
	}
	f, err := root.Open(name)
	if err != nil {
		return errors.New("Conspectus journal verification failed")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(leaf, info) || info.Size() > conspectus.MaxJournalBytes {
		return errors.New("Conspectus journal verification failed")
	}
	h, err := conspectus.Verify(f, conspectus.Pin{Signer: r.Signer, Head: r.Head})
	if err != nil || ctx.Err() != nil {
		return errors.New("Conspectus journal verification failed")
	}
	if h.Binding().Grant != cfg.grant {
		return errors.New("Conspectus journal verification failed")
	}
	ack := h.Ack()
	if ack.Event != r.Event || ack.Sequence != 2 || ack.Head != r.Head || ack.Signer != r.Signer {
		return errors.New("Conspectus journal verification failed")
	}
	return nil
}

func (cfg *observerConfig) verifySubprocess(ctx context.Context, r ConspectusRecord) error {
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
