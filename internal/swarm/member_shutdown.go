package swarm

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

// KillMemberResult summarizes teardown, optional transcript archival, and worktree inspection details.
type KillMemberResult struct {
	Member             *MemberRecord    `json:"member"`
	WorktreeStatus     *worktree.Status `json:"worktree_status,omitempty"`
	ArchivedTranscript string           `json:"archived_transcript,omitempty"`
}

func (m *Manager) startArchivePool() {
	// Archive workers are spawned lazily on demand (max defaultArchiveWorkerPoolCount=2)
	// in enqueueArchiveMemberTranscript so idle daemons retain 0 archive goroutines.
}

func (m *Manager) archiveWorkerIdleDuration() time.Duration {
	if m != nil && m.archiveIdleTimeout > 0 {
		return m.archiveIdleTimeout
	}
	return archiveWorkerIdleTimeout
}

func (m *Manager) runArchiveWorker(ch <-chan archiveTranscriptJob) {
	defer m.archiveWG.Done()
	idleTimeout := m.archiveWorkerIdleDuration()
	timer := time.NewTimer(idleTimeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	for {
		select {
		case job, ok := <-ch:
			if !ok {
				m.archiveMu.Lock()
				if m.archiveWorkers > 0 {
					m.archiveWorkers--
				}
				m.archiveMu.Unlock()
				return
			}
			dst := compressTranscriptGzip(job.srcPath, job.dstPath)
			if job.done != nil {
				job.done <- dst
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(idleTimeout)
		case <-timer.C:
			m.archiveMu.Lock()
			if len(ch) == 0 {
				if m.archiveWorkers > 0 {
					m.archiveWorkers--
				}
				m.archiveMu.Unlock()
				return
			}
			m.archiveMu.Unlock()
			timer.Reset(idleTimeout)
		}
	}
}

func (m *Manager) stopArchivePool() {
	if m == nil {
		return
	}
	m.archiveMu.Lock()
	if !m.archiveClosed {
		m.archiveClosed = true
		if m.archiveCh != nil {
			close(m.archiveCh)
			m.archiveCh = nil
		}
	}
	m.archiveMu.Unlock()
	m.archiveWG.Wait()
}

func compressTranscriptGzip(src, dst string) string {
	srcFile, err := os.Open(src)
	if err != nil {
		return ""
	}
	defer func() { _ = srcFile.Close() }()
	info, err := srcFile.Stat()
	if err != nil || info.Size() == 0 {
		return ""
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return ""
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", dst, os.Getpid(), stateTmpSeq.Add(1))
	tmpFile, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return ""
	}
	gz, gzErr := gzip.NewWriterLevel(tmpFile, gzip.BestSpeed)
	if gzErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmp)
		return ""
	}
	n, copyErr := io.Copy(gz, srcFile)
	gzCloseErr := gz.Close()
	fileCloseErr := tmpFile.Close()
	if copyErr != nil || gzCloseErr != nil || fileCloseErr != nil || n == 0 {
		_ = os.Remove(tmp)
		return ""
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return ""
	}
	return dst
}

func (m *Manager) enqueueArchiveMemberTranscript(swarmID, memberName, convID string) <-chan string {
	if m == nil || m.brainDir == "" || m.brainDirDenied.Load() || strings.TrimSpace(convID) == "" || strings.TrimSpace(memberName) == "" {
		return nil
	}
	src := filepath.Join(m.brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
	info, err := os.Stat(src)
	if err != nil {
		if errors.Is(err, os.ErrPermission) {
			if m.brainDirDenied.CompareAndSwap(false, true) {
				fmt.Fprintf(os.Stderr, "[dag-runner] transcript archival disabled (sandbox/permission denied reading %q)\n", m.brainDir)
			}
		}
		return nil
	}
	if info.Size() == 0 {
		return nil
	}
	dstDir := filepath.Join(m.dataDir, "swarms", swarmID, "transcripts")
	dst := filepath.Join(dstDir, sanitizeName(memberName)+".jsonl.gz")
	done := make(chan string, 1)

	job := archiveTranscriptJob{
		swarmID:    swarmID,
		memberName: memberName,
		srcPath:    src,
		dstPath:    dst,
		done:       done,
	}

	// Hold archiveMu across non-blocking enqueue + worker/overflow archiveWG.Add(1) so:
	// (1) a worker cannot idle-exit seeing len(ch)==0 before job is pushed (prevents deadlock),
	// (2) stopArchivePool() cannot close(m.archiveCh) before ch<-job (prevents send-on-closed panic),
	// (3) archiveWG.Add(1) strictly happens-before stopArchivePool()'s archiveWG.Wait() (prevents WG race).
	m.archiveMu.Lock()
	if m.archiveClosed {
		m.archiveMu.Unlock()
		done <- compressTranscriptGzip(src, dst)
		return done
	}
	if m.archiveCh == nil {
		m.archiveCh = make(chan archiveTranscriptJob, 16)
	}
	ch := m.archiveCh
	enqueued := false
	select {
	case ch <- job:
		enqueued = true
	default:
	}
	spawnWorker := false
	spawnOverflow := false
	if enqueued {
		maxWorkers := min(defaultArchiveWorkerPoolCount, max(1, runtime.NumCPU()))
		if m.archiveWorkers < maxWorkers {
			m.archiveWorkers++
			m.archiveWG.Add(1)
			spawnWorker = true
		}
	} else {
		m.archiveWG.Add(1)
		spawnOverflow = true
	}
	m.archiveMu.Unlock()

	if spawnWorker {
		go m.runArchiveWorker(ch)
	} else if spawnOverflow {
		go func() {
			defer m.archiveWG.Done()
			done <- compressTranscriptGzip(src, dst)
		}()
	}
	return done
}

// archiveMemberTranscript best-effort snapshots ~/.gemini/antigravity/brain/<convID>/.system_generated/logs/transcript.jsonl
// into data/swarms/<swarmID>/transcripts/<memberName>.jsonl.gz using gzip.BestSpeed via the bounded archive pool.
func (m *Manager) archiveMemberTranscript(swarmID, memberName, convID string) string {
	ch := m.enqueueArchiveMemberTranscript(swarmID, memberName, convID)
	if ch == nil {
		return ""
	}
	return <-ch
}

const (
	maxTranscriptDecompressedBytes int64 = 64 << 20 // 64 MiB ceiling for plain .jsonl and gzip .jsonl.gz
	maxArchivedConvIndexEntries          = 2048
)

// ArchivedTranscriptLocation identifies a swarm member whose archived transcript
// can be served without hydrating or cloning historical swarms via ListSwarms().
type ArchivedTranscriptLocation struct {
	SwarmID    string
	SwarmTitle string
	MemberName string
	UpdatedAt  string
}

type archivedConvKey struct {
	dataDir string
	convID  string
}

type archivedConvLookup struct {
	mu    sync.Mutex
	order []archivedConvKey
	items map[archivedConvKey]ArchivedTranscriptLocation
}

var archivedConvIndex = &archivedConvLookup{
	items: make(map[archivedConvKey]ArchivedTranscriptLocation),
}

func (idx *archivedConvLookup) put(dataDir, convID string, loc ArchivedTranscriptLocation) {
	convID = strings.TrimSpace(convID)
	if idx == nil || convID == "" || loc.SwarmID == "" || loc.MemberName == "" {
		return
	}
	k := archivedConvKey{dataDir: dataDir, convID: convID}
	idx.mu.Lock()
	if _, exists := idx.items[k]; !exists {
		if len(idx.order) >= maxArchivedConvIndexEntries {
			evict := idx.order[0]
			idx.order = idx.order[1:]
			delete(idx.items, evict)
		}
		idx.order = append(idx.order, k)
	}
	idx.items[k] = loc
	idx.mu.Unlock()
}

func (idx *archivedConvLookup) get(dataDir, convID string) (ArchivedTranscriptLocation, bool) {
	convID = strings.TrimSpace(convID)
	if idx == nil || convID == "" {
		return ArchivedTranscriptLocation{}, false
	}
	idx.mu.Lock()
	loc, ok := idx.items[archivedConvKey{dataDir: dataDir, convID: convID}]
	idx.mu.Unlock()
	return loc, ok
}

type transcriptStreamReadCloser struct {
	r      io.Reader
	gz     *gzip.Reader
	file   *os.File
	closed bool
}

func (t *transcriptStreamReadCloser) Read(p []byte) (int, error) {
	return t.r.Read(p)
}

func (t *transcriptStreamReadCloser) Close() error {
	if t.closed {
		return nil
	}
	t.closed = true
	var err error
	if t.gz != nil {
		err = errors.Join(err, t.gz.Close())
	}
	if t.file != nil {
		err = errors.Join(err, t.file.Close())
	}
	return err
}

func openTranscriptFileStream(path string) (io.ReadCloser, bool, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, false, errors.New("empty transcript path")
	}
	candidates := []string{path}
	if strings.HasSuffix(path, ".jsonl") {
		candidates = []string{path, path + ".gz"}
	} else if strings.HasSuffix(path, ".jsonl.gz") {
		candidates = []string{path, strings.TrimSuffix(path, ".gz")}
	}
	var (
		f       *os.File
		openErr error
	)
	for _, cand := range candidates {
		f, openErr = os.Open(cand)
		if openErr == nil {
			break
		}
		if !errors.Is(openErr, os.ErrNotExist) {
			return nil, false, openErr
		}
	}
	if openErr != nil {
		return nil, false, openErr
	}
	br := bufio.NewReaderSize(f, 32*1024)
	magic, peekErr := br.Peek(2)
	if peekErr == nil && len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			_ = f.Close()
			return nil, true, fmt.Errorf("open gzip transcript: %w", err)
		}
		return &transcriptStreamReadCloser{
			r:    io.LimitReader(gz, maxTranscriptDecompressedBytes),
			gz:   gz,
			file: f,
		}, true, nil
	}
	return &transcriptStreamReadCloser{
		r:    io.LimitReader(br, maxTranscriptDecompressedBytes),
		file: f,
	}, false, nil
}

// ReadTranscriptFile reads an archived transcript transparently whether stored as
// gzip-compressed .jsonl.gz or uncompressed .jsonl. Prefers the exact path supplied
// by the caller before falling back to the alternate extension. Both plain .jsonl
// and decompressed .jsonl.gz reads are bounded to maxTranscriptDecompressedBytes (64 MiB).
func ReadTranscriptFile(path string) ([]byte, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("empty transcript path")
	}
	candidates := []string{path}
	if strings.HasSuffix(path, ".jsonl") {
		candidates = []string{path, path + ".gz"}
	} else if strings.HasSuffix(path, ".jsonl.gz") {
		candidates = []string{path, strings.TrimSuffix(path, ".gz")}
	}
	var (
		f       *os.File
		openErr error
	)
	for _, cand := range candidates {
		f, openErr = os.Open(cand)
		if openErr == nil {
			break
		}
		if !errors.Is(openErr, os.ErrNotExist) {
			return nil, openErr
		}
	}
	if openErr != nil {
		return nil, openErr
	}
	defer func() { _ = f.Close() }()

	br := bufio.NewReaderSize(f, 32*1024)
	magic, peekErr := br.Peek(2)
	if peekErr == nil && len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return nil, fmt.Errorf("open gzip transcript: %w", err)
		}
		defer func() { _ = gz.Close() }()
		out, err := io.ReadAll(io.LimitReader(gz, maxTranscriptDecompressedBytes+1))
		if err != nil {
			return nil, fmt.Errorf("read gzip transcript: %w", err)
		}
		if int64(len(out)) > maxTranscriptDecompressedBytes {
			return nil, fmt.Errorf("gzip transcript exceeds maximum decompressed size (%d bytes)", maxTranscriptDecompressedBytes)
		}
		return out, nil
	}
	if info, err := f.Stat(); err == nil && info.Size() > maxTranscriptDecompressedBytes {
		return nil, fmt.Errorf("transcript exceeds maximum size (%d bytes)", maxTranscriptDecompressedBytes)
	}
	out, err := io.ReadAll(io.LimitReader(br, maxTranscriptDecompressedBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read transcript: %w", err)
	}
	if int64(len(out)) > maxTranscriptDecompressedBytes {
		return nil, fmt.Errorf("transcript exceeds maximum size (%d bytes)", maxTranscriptDecompressedBytes)
	}
	return out, nil
}

// OpenArchivedTranscript opens a bounded streaming reader (capped at 64 MiB)
// for an archived member transcript (.jsonl.gz or legacy .jsonl).
func (m *Manager) OpenArchivedTranscript(swarmID, memberName string) (io.ReadCloser, string, error) {
	if m == nil || m.dataDir == "" {
		return nil, "", errors.New("manager unavailable")
	}
	base := filepath.Join(m.dataDir, "swarms", swarmID, "transcripts", sanitizeName(memberName))
	for _, cand := range []string{base + ".jsonl.gz", base + ".jsonl"} {
		if _, err := os.Stat(cand); err == nil {
			rc, _, oErr := openTranscriptFileStream(cand)
			return rc, cand, oErr
		}
	}
	return nil, "", fmt.Errorf("archived transcript for %s/%s: %w", swarmID, memberName, os.ErrNotExist)
}

// ResolveArchivedTranscript locates (swarmID, swarmTitle, memberName, updatedAt)
// for convID without ever calling ListSwarms() or deep-cloning historical swarms.
func (m *Manager) ResolveArchivedTranscript(convID string) (ArchivedTranscriptLocation, bool) {
	convID = strings.TrimSpace(convID)
	if m == nil || convID == "" {
		return ArchivedTranscriptLocation{}, false
	}
	if sid, ok := m.SwarmIDForConversation(convID); ok {
		if snap, ok := m.GetSwarmReadOnly(sid); ok && snap != nil {
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == convID {
					updatedAt := ""
					if !mem.LastActiveAt.IsZero() {
						updatedAt = mem.LastActiveAt.UTC().Format(time.RFC3339)
					} else if !snap.UpdatedAt.IsZero() {
						updatedAt = snap.UpdatedAt.UTC().Format(time.RFC3339)
					}
					return ArchivedTranscriptLocation{
						SwarmID:    snap.SwarmID,
						SwarmTitle: snap.Title,
						MemberName: mem.Name,
						UpdatedAt:  updatedAt,
					}, true
				}
			}
		}
	}
	if loc, ok := archivedConvIndex.get(m.dataDir, convID); ok {
		return loc, true
	}
	if m.dataDir == "" {
		return ArchivedTranscriptLocation{}, false
	}
	for _, sum := range m.ListSwarmSummaries() {
		if sum.SwarmID == "" {
			continue
		}
		txDir := filepath.Join(m.dataDir, "swarms", sum.SwarmID, "transcripts")
		if _, err := os.Stat(txDir); err != nil {
			continue
		}
		ls, err := m.getLiveRaw(sum.SwarmID)
		if err != nil || ls == nil {
			continue
		}
		var memberName string
		if ls.sqlState != nil {
			if lease, lErr := ls.sqlState.acquireLease(); lErr == nil && lease != nil {
				func() {
					defer func() {
						_ = lease.Release()
						if !ls.active.Load() {
							m.closeColdSwarmDBIfUnpinned(ls)
						}
					}()
					if db := lease.ReadDB(); db != nil {
						ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
						defer cancel()
						if exists, tErr := statebackend.CachedTableExists(ctx, lease, db, nil, "swarm_members"); tErr != nil || exists {
							_ = db.QueryRowContext(ctx, `SELECT name FROM swarm_members WHERE swarm_id = ? AND conv_id = ? LIMIT 1`, sum.SwarmID, convID).Scan(&memberName)
						}
					}
				}()
			}
		} else {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() {
				for _, mem := range ls.aggregate.Members() {
					if mem != nil && mem.ConversationID == convID {
						memberName = mem.Name
						break
					}
				}
			}
			ls.mu.RUnlock()
		}
		if memberName != "" {
			updatedAt := ""
			if !sum.UpdatedAt.IsZero() {
				updatedAt = sum.UpdatedAt.UTC().Format(time.RFC3339)
			}
			loc := ArchivedTranscriptLocation{
				SwarmID:    sum.SwarmID,
				SwarmTitle: sum.Title,
				MemberName: memberName,
				UpdatedAt:  updatedAt,
			}
			archivedConvIndex.put(m.dataDir, convID, loc)
			return loc, true
		}
	}
	return ArchivedTranscriptLocation{}, false
}

// ReadArchivedTranscript transparently reads an archived member transcript
// (.jsonl.gz or legacy .jsonl) for swarmID/memberName.
func (m *Manager) ReadArchivedTranscript(swarmID, memberName string) ([]byte, string, error) {
	if m == nil || m.dataDir == "" {
		return nil, "", errors.New("manager unavailable")
	}
	base := filepath.Join(m.dataDir, "swarms", swarmID, "transcripts", sanitizeName(memberName))
	for _, cand := range []string{base + ".jsonl.gz", base + ".jsonl"} {
		if _, err := os.Stat(cand); err == nil {
			raw, rErr := ReadTranscriptFile(cand)
			return raw, cand, rErr
		}
	}
	return nil, "", fmt.Errorf("archived transcript for %s/%s: %w", swarmID, memberName, os.ErrNotExist)
}

// errVerifierBusyForRetirement is returned by retireIdleVerifier when a verifier
// is no longer eligible for background retirement (e.g. received a new assignment).
var errVerifierBusyForRetirement = errors.New("verifier has in-flight assignment; skipping retirement")

func (ls *liveSwarm) verifierHasInFlightAssignmentLocked(name string) bool {
	if ls == nil || !ls.aggregate.Hydrated() || name == "" {
		return false
	}
	if ls.inFlightWitnessClaims[name] > 0 {
		return true
	}
	guided := guidedReviewEnabledForSwarm(ls)
	for _, t := range ls.aggregate.Tasks() {
		if t == nil {
			continue
		}
		// Guided pins apply until the task reaches a terminal status (including
		// pre-claim, active, reported/reviewed awaiting sibling verdicts, and
		// rejected awaiting reclaim), because a sibling dissent or gen+1 rework
		// still requires the pinned reviewer.
		if guided && !IsTaskTerminalStatus(t.Status) &&
			(slices.Contains(t.RequiredWitnesses, name) ||
				(t.PendingReclaim != nil && slices.Contains(t.PendingReclaim.Witnesses, name))) {
			return true
		}
		if (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
			slices.Contains(t.RequiredWitnesses, name) &&
			!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == name }) {
			return true
		}
	}
	for _, ac := range ls.aggregate.Accords().Snapshot() {
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, name) {
			return true
		}
	}
	return false
}

// KillMember terminates a worker conversation, best-effort archives its transcript.jsonl,
// and cleans up its git worktree (refusing silent discard of unmerged changes unless forceWorktree is true).
// Shared or Inherited verifiers are detached cleanly without cancelling live parent cascades.
func (m *Manager) KillMember(ctx context.Context, swarmID, callerConvID, targetName string, forceWorktree bool) (*KillMemberResult, error) {
	return m.killMemberEnrollmentWithOpts(ctx, swarmID, callerConvID, targetName, forceWorktree, time.Time{}, false)
}

func (m *Manager) killMemberEnrollment(ctx context.Context, swarmID, callerConvID, targetName string, forceWorktree bool, expectedEnrollment time.Time) (*KillMemberResult, error) {
	return m.killMemberEnrollmentWithOpts(ctx, swarmID, callerConvID, targetName, forceWorktree, expectedEnrollment, false)
}

// retireIdleVerifier kills a verifier flagged NeedsRotation only if it still has
// no in-flight witness assignment, in-flight claim, or open Accord ballot once
// ls.mu is held, closing the TOCTOU window between deferred dispatch and teardown.
func (m *Manager) retireIdleVerifier(ctx context.Context, swarmID, callerConvID, targetName string) (*KillMemberResult, error) {
	return m.killMemberEnrollmentWithOpts(ctx, swarmID, callerConvID, targetName, false, time.Time{}, true)
}

func (m *Manager) killMemberEnrollmentWithOpts(ctx context.Context, swarmID, callerConvID, targetName string, forceWorktree bool, expectedEnrollment time.Time, onlyIfIdleVerifier bool) (*KillMemberResult, error) {

	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil && strings.TrimSpace(swarmID) != "" {
		if cand, cErr := m.getLive(swarmID); cErr == nil && m.isCoordinatorOrAncestor(cand, callerConvID) {
			ls = cand
			caller = RoleCoordinator
			err = nil
		}
	}
	if err != nil {
		return nil, err
	}
	target := normalizeMemberName(targetName)
	if target == "" || target == RoleCoordinator {
		return nil, errors.New("cannot kill @coordinator")
	}

	ls.mu.Lock()
	if caller != RoleCoordinator {
		ls.mu.Unlock()
		return nil, errors.New("only @coordinator may kill workers")
	}
	mem, ok := ls.aggregate.LookupMember(target)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("member @%s not found", target)
	}
	if !expectedEnrollment.IsZero() && !expectedEnrollment.Equal(mem.CreatedAt) {
		ls.mu.Unlock()
		return nil, errors.New("member enrollment changed during initialization")
	}
	if mem.State == MemberStateKilled {
		cp := cloneMember(mem)
		ls.mu.Unlock()
		return &KillMemberResult{Member: cp}, nil
	}
	if onlyIfIdleVerifier && (mem.Role != RoleVerifier || !mem.NeedsRotation || ls.verifierHasInFlightAssignmentLocked(target)) {
		ls.mu.Unlock()
		return nil, errVerifierBusyForRetirement
	}
	teardown, err := ls.reserveMemberTeardownLocked(target)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	convID := mem.ConversationID
	inherited := mem.Inherited
	role := mem.Role
	transport := mem.Transport
	memCopy := cloneMember(mem)
	wtInfo := cloneWorktreeInfo(mem.Worktree)
	sid := ls.aggregate.SwarmID()
	tracker := ls.treeTracker
	poolSwarmID := ""
	if ls.aggregate.Lineage() != nil {
		poolSwarmID = ls.aggregate.Lineage().VerifierPoolSwarmID
	}
	inFlightReviews := 0
	if role == RoleVerifier && poolSwarmID != "" {
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
				slices.Contains(t.RequiredWitnesses, target) &&
				!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == target }) {
				inFlightReviews++
			}
		}
	}
	ls.mu.Unlock()
	defer teardown.release()

	isShared := inherited || m.activeMembershipCount(convID) > 1
	var archivedPath string
	var wtStatus *worktree.Status

	if !isShared {
		archCh := m.enqueueArchiveMemberTranscript(sid, target, convID)
		isCoW := memCopy != nil && memCopy.WorkspaceMode == WorkspaceCoW
		if wtInfo != nil || isCoW {
			var repoRoot, wtPath, baseCommit string
			if wtInfo != nil {
				repoRoot, wtPath, baseCommit = wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit
			}
			st, rmErr := m.workspaceCoordinator().RemoveMemberWorkspace(ctx, repoRoot, wtPath, baseCommit, forceWorktree, isCoW, sid, target)
			wtStatus = st
			if rmErr != nil {
				if archCh != nil {
					archivedPath = <-archCh
				}
				ls.mu.Lock()
				cp := cloneMember(mem)
				ls.mu.Unlock()
				return &KillMemberResult{Member: cp, WorktreeStatus: wtStatus, ArchivedTranscript: archivedPath}, rmErr
			}
		}
		if transport == TransportComlink {
			if disp := m.getFederationDispatcher(); disp != nil {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				m.cancelRemoteMemberRuns(cCtx, sid, memCopy, "member_killed")
				_ = disp.CloseRemoteMember(cCtx, sid, memCopy)
				cancel()
			}
		} else if transport != TransportExec && !activeconv.IsExecConvID(convID) && m.ls != nil && convID != "" {
			cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
			cancel()
		}
		if archCh != nil {
			archivedPath = <-archCh
		}
	}

	ls.mu.Lock()
	if !teardown.matchesLocked() {
		ls.mu.Unlock()
		return &KillMemberResult{Member: memCopy, WorktreeStatus: wtStatus, ArchivedTranscript: archivedPath}, fmt.Errorf("member @%s changed while teardown was in progress", target)
	}
	if onlyIfIdleVerifier && ls.verifierHasInFlightAssignmentLocked(target) {
		ls.mu.Unlock()
		return nil, errVerifierBusyForRetirement
	}
	if !isShared && (transport == TransportExec || activeconv.IsExecConvID(convID) || (memCopy != nil && (memCopy.ExecTokenID != "" || memCopy.ExecTokenGeneration > 0))) {
		m.revokeExecMember(sid, target)
	}
	now := time.Now().UTC()
	updated, killErr := ls.aggregate.FinalizeMemberTeardown(teardown.lease, now)
	if killErr != nil {
		ls.mu.Unlock()
		return nil, killErr
	}
	mem = updated
	action := "member_killed"
	text := fmt.Sprintf("Killed @%s", target)
	if isShared {
		action = "member_detached"
		text = fmt.Sprintf("Detached shared member @%s", target)
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   action,
		Author:   caller,
		Mentions: []string{target},
		Text:     text,
	})
	if role == RoleVerifier {
		m.recordReviewPortMemberKilledLocked(ls, target, action, now)
	}
	_ = ls.persistStateLocked()
	swarmTitle := ls.aggregate.Title()
	cp := cloneMember(mem)
	ls.mu.Unlock()

	if archivedPath != "" && convID != "" {
		archivedConvIndex.put(m.dataDir, convID, ArchivedTranscriptLocation{
			SwarmID:    sid,
			SwarmTitle: swarmTitle,
			MemberName: target,
			UpdatedAt:  now.Format(time.RFC3339),
		})
	}
	if m.waker != nil {
		m.waker.CancelStale(sid, target, math.MaxUint64)
	}
	m.stopExecutable(sid, memCopy)
	m.removeConvMembership(convID, sid)
	if tracker != nil {
		tracker.DetachMember(sid, convID)
		if isShared {
			if poolSwarmID != "" && inFlightReviews > 0 {
				tracker.AdjustPoolVerifierInFlight(poolSwarmID, target, -inFlightReviews)
			}
		} else if role == RoleVerifier {
			tracker.MarkPoolVerifierKilled(sid, target)
		}
	}
	m.syncActiveConvsIndex()
	m.RecordMCPActivity(callerConvID)
	return &KillMemberResult{Member: cp, WorktreeStatus: wtStatus, ArchivedTranscript: archivedPath}, nil
}

// KillMembersBatchRequest kills multiple swarm members concurrently (bounded sem=8) with transcript archival.
type KillMembersBatchRequest struct {
	SwarmID      string   `json:"swarm_id"`
	CallerConvID string   `json:"caller_conv_id"`
	Names        []string `json:"names,omitempty"`
	KillAll      bool     `json:"kill_all,omitempty"`
	KillRole     string   `json:"kill_role,omitempty"` // worker | verifier | planner
	Force        bool     `json:"force,omitempty"`
}

// KillMembersBatchResult summarizes batch member teardown.
type KillMembersBatchResult struct {
	Killed []*KillMemberResult `json:"killed"`
	Errors []string            `json:"errors,omitempty"`
}

// KillMembersBatch terminates matching non-coordinator members concurrently (sem=8),
// best-effort archiving each transcript.jsonl into data/swarms/<swarmID>/transcripts/<member>.jsonl,
// followed by a single state.json + active_convs.json sync.
// Shared or Inherited verifiers are detached cleanly without cancelling live parent cascades.
func (m *Manager) KillMembersBatch(ctx context.Context, req KillMembersBatchRequest) (*KillMembersBatchResult, error) {
	return m.killMembersBatchInternal(ctx, req, false)
}

func (m *Manager) killMembersBatchInternal(ctx context.Context, req KillMembersBatchRequest, skipAuth bool) (*KillMembersBatchResult, error) {
	var (
		ls     *liveSwarm
		caller string
		err    error
	)
	if skipAuth {
		ls, err = m.getLive(req.SwarmID)
		caller = RoleCoordinator
	} else {
		ls, caller, err = m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
		if err != nil && strings.TrimSpace(req.SwarmID) != "" {
			if cand, cErr := m.getLive(req.SwarmID); cErr == nil && m.isCoordinatorOrAncestor(cand, req.CallerConvID) {
				ls = cand
				caller = RoleCoordinator
				err = nil
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may kill workers")
	}

	type killTarget struct {
		reservation     *memberTeardownReservation
		name            string
		convID          string
		inherited       bool
		role            string
		inFlightReviews int
		wtInfo          *worktree.Info
		member          *MemberRecord
	}

	killRole := strings.ToLower(strings.TrimSpace(req.KillRole))
	ls.mu.Lock()
	sid := ls.aggregate.SwarmID()
	tracker := ls.treeTracker
	poolSwarmID := ""
	if ls.aggregate.Lineage() != nil {
		poolSwarmID = ls.aggregate.Lineage().VerifierPoolSwarmID
	}
	countInFlightReviews := func(name string) int {
		if poolSwarmID == "" {
			return 0
		}
		return ls.aggregate.CountInFlightReviews(name)
	}
	var targets []killTarget
	seen := make(map[string]bool)
	var preErrs []string

	if req.KillAll || killRole != "" {
		onlyRole := ""
		if !req.KillAll {
			onlyRole = killRole
		}
		names := ls.aggregate.LiveMemberNames(RoleCoordinator, onlyRole)
		sort.Strings(names)
		for _, n := range names {
			mem := ls.aggregate.Member(n)
			if mem == nil {
				continue
			}
			seen[n] = true
			targets = append(targets, killTarget{
				name:            n,
				convID:          mem.ConversationID,
				inherited:       mem.Inherited,
				role:            mem.Role,
				inFlightReviews: countInFlightReviews(n),
				wtInfo:          cloneWorktreeInfo(mem.Worktree),
				member:          cloneMember(mem),
			})
		}
	}
	for _, rawName := range req.Names {
		tn := normalizeMemberName(rawName)
		if tn == "" || tn == RoleCoordinator {
			preErrs = append(preErrs, fmt.Sprintf("cannot kill %q", rawName))
			continue
		}
		if seen[tn] {
			continue
		}
		mem, ok := ls.aggregate.LookupMember(tn)
		if !ok {
			preErrs = append(preErrs, fmt.Sprintf("member @%s not found", tn))
			continue
		}
		if mem.State == MemberStateKilled {
			continue
		}
		seen[tn] = true
		targets = append(targets, killTarget{
			name:            tn,
			convID:          mem.ConversationID,
			inherited:       mem.Inherited,
			role:            mem.Role,
			inFlightReviews: countInFlightReviews(tn),
			wtInfo:          cloneWorktreeInfo(mem.Worktree),
			member:          cloneMember(mem),
		})
	}
	reserved := targets[:0]
	for _, target := range targets {
		reservation, err := ls.reserveMemberTeardownLocked(target.name)
		if err != nil {
			preErrs = append(preErrs, err.Error())
			continue
		}
		target.reservation = reservation
		reserved = append(reserved, target)
	}
	targets = reserved
	ls.mu.Unlock()
	defer func() {
		for _, target := range targets {
			target.reservation.release()
		}
	}()

	if len(targets) == 0 {
		return &KillMembersBatchResult{Killed: []*KillMemberResult{}, Errors: preErrs}, nil
	}

	type killOutcome struct {
		target   killTarget
		shared   bool
		wtStatus *worktree.Status
		archived string
		err      error
	}
	outcomes := make([]killOutcome, len(targets))
	sem := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, t killTarget) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			isShared := t.inherited || m.activeMembershipCount(t.convID) > 1
			if isShared {
				outcomes[idx] = killOutcome{target: t, shared: true}
				return
			}
			archCh := m.enqueueArchiveMemberTranscript(sid, t.name, t.convID)
			var wtSt *worktree.Status
			isCoW := t.member != nil && t.member.WorkspaceMode == WorkspaceCoW
			if t.wtInfo != nil || isCoW {
				var repoRoot, wtPath, baseCommit string
				if t.wtInfo != nil {
					repoRoot, wtPath, baseCommit = t.wtInfo.RepoRoot, t.wtInfo.Path, t.wtInfo.BaseCommit
				}
				st, rmErr := m.workspaceCoordinator().RemoveMemberWorkspace(ctx, repoRoot, wtPath, baseCommit, req.Force, isCoW, sid, t.name)
				wtSt = st
				if rmErr != nil {
					var archived string
					if archCh != nil {
						archived = <-archCh
					}
					outcomes[idx] = killOutcome{target: t, wtStatus: wtSt, archived: archived, err: fmt.Errorf("@%s: %w", t.name, rmErr)}
					return
				}
			}
			if t.member != nil && t.member.Transport == TransportComlink {
				if disp := m.getFederationDispatcher(); disp != nil {
					cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					m.cancelRemoteMemberRuns(cCtx, sid, t.member, "member_killed")
					_ = disp.CloseRemoteMember(cCtx, sid, t.member)
					cancel()
				}
			} else if (t.member == nil || t.member.Transport != TransportExec) && !activeconv.IsExecConvID(t.convID) && m.ls != nil && t.convID != "" {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = m.executionHost().CancelCascadeInvocation(cCtx, t.convID, true)
				cancel()
			}
			var archived string
			if archCh != nil {
				archived = <-archCh
			}
			outcomes[idx] = killOutcome{target: t, wtStatus: wtSt, archived: archived}
		}(i, tgt)
	}
	wg.Wait()

	now := time.Now().UTC()
	res := &KillMembersBatchResult{
		Killed: make([]*KillMemberResult, 0, len(targets)),
		Errors: preErrs,
	}
	var terminatedNames []string
	var detachedNames []string
	var removedConvs []string

	ls.mu.Lock()
	for i := range outcomes {
		oc := &outcomes[i]
		if oc.err != nil {
			res.Errors = append(res.Errors, oc.err.Error())
			continue
		}
		if !oc.target.reservation.matchesLocked() {
			oc.err = fmt.Errorf("member @%s changed while teardown was in progress", oc.target.name)
			res.Errors = append(res.Errors, oc.err.Error())
			continue
		}
		mem := ls.aggregate.Member(oc.target.name)
		if mem != nil {
			if !oc.shared && (mem.Transport == TransportExec || activeconv.IsExecConvID(mem.ConversationID) || mem.ExecTokenID != "" || mem.ExecTokenGeneration > 0) {
				m.revokeExecMember(sid, oc.target.name)
			}
			updated, killErr := ls.aggregate.FinalizeMemberTeardown(oc.target.reservation.lease, now)
			if killErr != nil {
				oc.err = killErr
				res.Errors = append(res.Errors, killErr.Error())
				continue
			}
			mem = updated
			res.Killed = append(res.Killed, &KillMemberResult{
				Member:             cloneMember(mem),
				WorktreeStatus:     oc.wtStatus,
				ArchivedTranscript: oc.archived,
			})
			if oc.shared {
				detachedNames = append(detachedNames, oc.target.name)
			} else {
				terminatedNames = append(terminatedNames, oc.target.name)
			}
			if oc.target.convID != "" {
				removedConvs = append(removedConvs, oc.target.convID)
			}
		}
	}
	allAffected := append(append([]string(nil), terminatedNames...), detachedNames...)
	if len(terminatedNames) == 1 && len(detachedNames) == 0 {
		ls.aggregate.Touch(now)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "member_killed",
			Author:   caller,
			Mentions: terminatedNames,
			Text:     fmt.Sprintf("Killed @%s", terminatedNames[0]),
		})
		_ = ls.persistStateLocked()
	} else if len(terminatedNames) == 0 && len(detachedNames) == 1 {
		ls.aggregate.Touch(now)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "member_detached",
			Author:   caller,
			Mentions: detachedNames,
			Text:     fmt.Sprintf("Detached shared member @%s (active session preserved)", detachedNames[0]),
			Meta:     map[string]string{"detached": detachedNames[0]},
		})
		_ = ls.persistStateLocked()
	} else if len(terminatedNames) == 0 && len(detachedNames) > 1 {
		ls.aggregate.Touch(now)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "members_batch_detached",
			Author:   caller,
			Mentions: detachedNames,
			Text:     fmt.Sprintf("Batch detached %d shared members (active sessions preserved): @%s", len(detachedNames), strings.Join(detachedNames, ", @")),
			Meta:     map[string]string{"count": fmt.Sprintf("%d", len(detachedNames)), "detached": strings.Join(detachedNames, ",")},
		})
		_ = ls.persistStateLocked()
	} else if len(allAffected) > 1 {
		ls.aggregate.Touch(now)
		killedNoun := "members"
		if len(terminatedNames) == 1 {
			killedNoun = "member"
		}
		text := fmt.Sprintf("Batch killed %d %s: @%s", len(terminatedNames), killedNoun, strings.Join(terminatedNames, ", @"))
		meta := map[string]string{"count": fmt.Sprintf("%d", len(allAffected)), "killed_count": fmt.Sprintf("%d", len(terminatedNames))}
		if len(detachedNames) > 0 {
			detachedNoun := "shared members"
			if len(detachedNames) == 1 {
				detachedNoun = "shared member"
			}
			text = fmt.Sprintf("Batch killed %d %s (@%s); detached %d %s (@%s, active sessions preserved)",
				len(terminatedNames), killedNoun, strings.Join(terminatedNames, ", @"),
				len(detachedNames), detachedNoun, strings.Join(detachedNames, ", @"))
			meta["detached_count"] = fmt.Sprintf("%d", len(detachedNames))
			meta["detached"] = strings.Join(detachedNames, ",")
		}
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "members_batch_killed",
			Author:   caller,
			Mentions: allAffected,
			Text:     text,
			Meta:     meta,
		})
		_ = ls.persistStateLocked()
	}
	swarmTitle := ls.aggregate.Title()
	ls.mu.Unlock()
	for _, oc := range outcomes {
		if oc.err == nil {
			if oc.archived != "" && oc.target.convID != "" {
				archivedConvIndex.put(m.dataDir, oc.target.convID, ArchivedTranscriptLocation{
					SwarmID:    sid,
					SwarmTitle: swarmTitle,
					MemberName: oc.target.name,
					UpdatedAt:  now.Format(time.RFC3339),
				})
			}
			m.stopExecutable(sid, oc.target.member)
		}
	}

	if len(removedConvs) > 0 {
		m.removeSwarmFromByConv(sid, removedConvs)
	}
	if tracker != nil {
		for _, oc := range outcomes {
			if oc.err != nil {
				continue
			}
			tracker.DetachMember(sid, oc.target.convID)
			if oc.shared {
				if poolSwarmID != "" && oc.target.inFlightReviews > 0 {
					tracker.AdjustPoolVerifierInFlight(poolSwarmID, oc.target.name, -oc.target.inFlightReviews)
				}
			} else if oc.target.role == RoleVerifier {
				tracker.MarkPoolVerifierKilled(sid, oc.target.name)
			}
		}
	}
	if len(allAffected) > 0 {
		m.syncActiveConvsIndex()
	}
	m.RecordMCPActivity(req.CallerConvID)
	return res, nil
}

// FinishSwarm marks a swarm completed or cancelled and clears it from active_convs.json.
// Preserved with its original 3-argument signature for full backward compatibility.
func (m *Manager) FinishSwarm(swarmID, callerConvID, status string) (*SwarmSnapshot, error) {
	return m.FinishSwarmWithOptions(context.Background(), swarmID, callerConvID, status, false)
}

// FinishSwarmWithOptions marks a swarm completed or cancelled, optionally killing all
// owned non-coordinator members (detaching inherited/shared verifiers safely), cascading
// to active child swarms bottom-up, and closing terminal child DBs cleanly once inFlight==0.
// Authorized for @coordinator or any ancestor @coordinator.
func (m *Manager) FinishSwarmWithOptions(ctx context.Context, swarmID, callerConvID, status string, killMembers bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, true, false)
}
