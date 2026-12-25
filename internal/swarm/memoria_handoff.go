package swarm

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/handoffw5"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const handoffF5MaxSeq = 64

type pendingHandoff struct {
	snap              *SwarmSnapshot
	preCloseAttention []AttentionEvent
	now               time.Time
}

type wsDirtyInfo struct {
	checkedRepos map[string]bool
	dirtyRepos   map[string]bool
	isMulti      bool
}

type dirtyInspectFunc func(ctx context.Context, dir string) (paths []string, hasUnmerged bool, isMultiRepo bool, perRepoDirty map[string]int, err error)
type wsStatusFunc func(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error)

type swarmHandoffStore struct {
	publishMu    sync.Mutex
	mu           sync.Mutex
	store        *memoria.HandoffStore
	followUps    map[string][]memoria.HandoffFollowUp
	repoReceipts map[string][]memoria.RepoReceipt
	closed       map[string]bool
	published    map[string]bool
	pending      map[string]pendingHandoff
	wsTimeout    time.Duration
	wsStatusFn   wsStatusFunc
	inspectDirty dirtyInspectFunc
}

func newSwarmHandoffStore(dataDir string) *swarmHandoffStore {
	if isBenchmarkJevEnv() {
		return nil
	}
	trimmed := strings.TrimSpace(dataDir)
	if trimmed == "" {
		return nil
	}
	return &swarmHandoffStore{
		store:        memoria.NewHandoffStore(filepath.Join(trimmed, "memoria"), memoria.DefaultHandoffRoom),
		followUps:    make(map[string][]memoria.HandoffFollowUp),
		repoReceipts: make(map[string][]memoria.RepoReceipt),
		closed:       make(map[string]bool),
		published:    make(map[string]bool),
		pending:      make(map[string]pendingHandoff),
		wsTimeout:    time.Second,
		inspectDirty: worktree.DirtyPathsOrChildren,
	}
}

func fitF5UTF8(s string, maxBytes int) (string, bool) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) > maxBytes {
		return "", false
	}
	return trimmed, true
}

func hasInvalidFollowUpPath(p string) bool {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" || strings.HasPrefix(trimmed, "/") || strings.ContainsRune(trimmed, '\x00') {
		return true
	}
	cleaned := path.Clean(strings.ReplaceAll(trimmed, "\\", "/"))
	return strings.HasPrefix(cleaned, "/") || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../")
}

// ClassifyFollowUpWithFari5 classifies a follow-up using the compiled Fari 5
// handoff policy (handoffw5). It falls back to memoria.DefaultClassifyFollowUp
// only when input lengths exceed Fari 5 bounded sequence/string capacities.
func ClassifyFollowUpWithFari5(fu memoria.HandoffFollowUp, questions []memoria.HandoffQuestion, repos []memoria.RepoReceipt) memoria.HandoffFollowUp {
	out := fu
	if len(fu.DependsOnQuestions) > handoffF5MaxSeq || len(questions) > 128 {
		return memoria.DefaultClassifyFollowUp(fu, questions, repos)
	}

	depIDs := make([]string, 0, len(fu.DependsOnQuestions))
	for _, d := range fu.DependsOnQuestions {
		fit, ok := fitF5UTF8(d, 128)
		if !ok {
			return memoria.DefaultClassifyFollowUp(fu, questions, repos)
		}
		depIDs = append(depIDs, fit)
	}

	qIDs := make([]string, 0, len(questions))
	qDedups := make([]string, 0, len(questions))
	qStatuses := make([]string, 0, len(questions))
	totalUnresolved := int64(0)
	for _, q := range questions {
		qid, ok1 := fitF5UTF8(q.QuestionID, 128)
		dk, ok2 := fitF5UTF8(q.DedupKey, 128)
		st, ok3 := fitF5UTF8(q.Status, 32)
		if !ok1 || !ok2 || !ok3 {
			return memoria.DefaultClassifyFollowUp(fu, questions, repos)
		}
		qIDs = append(qIDs, qid)
		qDedups = append(qDedups, dk)
		qStatuses = append(qStatuses, st)
		if st == memoria.HandoffQuestionUnresolved || st == "" {
			totalUnresolved++
		}
	}

	depEval, err := handoffw5.TryAppEvalFollowupDeps(depIDs, qIDs, qDedups, qStatuses)
	if err != nil {
		return memoria.DefaultClassifyFollowUp(fu, questions, repos)
	}

	invalidPath := false
	for _, p := range fu.OwnedPaths {
		if hasInvalidFollowUpPath(p) {
			invalidPath = true
			break
		}
	}

	var dirtyTargetRepos, failedTestRepos, unknownTargetRepos int64
	if fu.RequiresCleanRepos {
		dirty, failed, unknown, _ := memoria.EvalFollowUpRepos(fu.TargetRepos, repos)
		dirtyTargetRepos = int64(dirty)
		failedTestRepos = int64(failed)
		unknownTargetRepos = int64(unknown)
	}

	unrelated := totalUnresolved - depEval.UnresolvedDeps
	if unrelated < 0 {
		unrelated = 0
	}

	res, err := handoffw5.TryAppClassifyFollowup(handoffw5.F5FollowUpClassifyIn{
		HasId:                    strings.TrimSpace(fu.FollowUpID) != "",
		HasGoal:                  strings.TrimSpace(fu.GoalPurpose) != "",
		AlreadyChained:           strings.TrimSpace(fu.ChainedSwarmID) != "" || fu.Status == memoria.HandoffFollowUpStatusChained,
		AlreadyCompleted:         fu.Status == memoria.HandoffFollowUpStatusCompleted,
		AlreadyCancelled:         fu.Status == memoria.HandoffFollowUpStatusCancelled,
		AutoChain:                fu.AutoChain,
		TotalDepQuestions:        depEval.TotalDeps,
		UnresolvedDepCount:       depEval.UnresolvedDeps,
		MissingDepCount:          depEval.MissingDeps,
		UnrelatedUnresolvedCount: unrelated,
		RequiresCleanRepos:       fu.RequiresCleanRepos,
		DirtyTargetRepoCount:     dirtyTargetRepos,
		FailedTestRepoCount:      failedTestRepos,
		UnknownTargetRepoCount:   unknownTargetRepos,
		HasInvalidOwnedPath:      invalidPath,
	})
	if err != nil {
		return memoria.DefaultClassifyFollowUp(fu, questions, repos)
	}
	out.Classification = res.Classification
	out.Status = res.Status
	out.ClassificationReason = res.Reason
	return out
}

// CheckHandoffQuestionRevisionWithFari5 evaluates question revision and idempotency
// rules using the compiled Fari 5 policy.
func CheckHandoffQuestionRevisionWithFari5(curStatus, curRev, expectedRev string, reqIDPresent, sameReqSameDecision, sameReqDiffDecision, trustedBypass bool) handoffw5.F5RevisionCheckOut {
	st, ok1 := fitF5UTF8(curStatus, 32)
	cr, ok2 := fitF5UTF8(curRev, 128)
	er, ok3 := fitF5UTF8(expectedRev, 128)
	if !ok1 || !ok2 || !ok3 {
		return handoffw5.F5RevisionCheckOut{Conflict: true, Reason: "input exceeds revision check bounds"}
	}
	res, err := handoffw5.TryAppCheckQuestionRevision(st, cr, er, reqIDPresent, sameReqSameDecision, sameReqDiffDecision, trustedBypass)
	if err != nil {
		return handoffw5.F5RevisionCheckOut{Conflict: true, Reason: err.Error()}
	}
	return res
}

func stripAttentionStatusSuffix(s string) string {
	trimmed := strings.TrimSpace(s)
	for {
		prev := trimmed
		if idx := strings.Index(trimmed, " [SWARM "); idx >= 0 {
			trimmed = strings.TrimSpace(trimmed[:idx])
		}
		for _, suffix := range []string{" [RESOLVED BY USER]", " [DISMISSED BY USER]", " [RESOLVED BY TASK RESOLUTION]"} {
			trimmed = strings.TrimSpace(strings.TrimSuffix(trimmed, suffix))
		}
		if trimmed == prev {
			return trimmed
		}
	}
}

// ComputeSwarmQuestionDedupKey computes the canonical dedup key shared between
// live AttentionEvent entries and durable Memoria SwarmHandoffRecord questions.
func ComputeSwarmQuestionDedupKey(swarmID string, ev AttentionEvent) string {
	prompt := stripAttentionStatusSuffix(ev.Summary)
	var opts []string
	if len(ev.Questions) > 0 {
		if qText := strings.TrimSpace(ev.Questions[0].Question); qText != "" {
			prompt = qText
		}
		for _, opt := range ev.Questions[0].Options {
			opts = append(opts, opt.Text)
		}
	} else if d := strings.TrimSpace(ev.Detail); d != "" && !strings.HasPrefix(d, "[") {
		prompt = d
	}
	return memoria.ComputeQuestionDedupKey(swarmID, ev.ID, ev.TaskName, prompt, opts)
}

func attentionEventResolvedStatus(ev AttentionEvent) (string, bool) {
	switch ev.DecisionState {
	case "dismissed":
		return memoria.HandoffQuestionDismissed, true
	case "applied", "resolved", "answered":
		if strings.Contains(ev.Summary, "[DISMISSED BY USER]") {
			return memoria.HandoffQuestionDismissed, true
		}
		return memoria.HandoffQuestionAnswered, true
	}
	if strings.Contains(ev.Summary, "[DISMISSED BY USER]") {
		return memoria.HandoffQuestionDismissed, true
	}
	if strings.Contains(ev.Summary, "[RESOLVED BY USER]") {
		return memoria.HandoffQuestionAnswered, true
	}
	if len(ev.Questions) == 0 {
		return "", false
	}
	for _, q := range ev.Questions {
		if !q.Skipped && len(q.SelectedOptionIDs) == 0 && strings.TrimSpace(q.WriteInResponse) == "" {
			return "", false
		}
	}
	return memoria.HandoffQuestionAnswered, true
}

func attentionEventToHandoffQuestion(swarmID string, ev AttentionEvent, status string, fallbackNow time.Time) memoria.HandoffQuestion {
	summary := stripAttentionStatusSuffix(ev.Summary)
	prompts := make([]memoria.HandoffQuestionPrompt, 0, len(ev.Questions))
	var answers []memoria.HandoffQuestionAnswer
	for i, q := range ev.Questions {
		opts := make([]memoria.HandoffQuestionOption, 0, len(q.Options))
		for _, o := range q.Options {
			opts = append(opts, memoria.HandoffQuestionOption{ID: o.ID, Text: o.Text})
		}
		prompts = append(prompts, memoria.HandoffQuestionPrompt{
			Question:          q.Question,
			Options:           opts,
			IsMultiSelect:     q.IsMultiSelect,
			SelectedOptionIDs: slices.Clone(q.SelectedOptionIDs),
			WriteInResponse:   q.WriteInResponse,
			Skipped:           q.Skipped,
		})
		if q.Skipped || len(q.SelectedOptionIDs) > 0 || strings.TrimSpace(q.WriteInResponse) != "" {
			answers = append(answers, memoria.HandoffQuestionAnswer{
				QuestionIndex:     i,
				SelectedOptionIDs: slices.Clone(q.SelectedOptionIDs),
				WriteInResponse:   strings.TrimSpace(q.WriteInResponse),
				Skipped:           q.Skipped,
			})
		}
	}
	promptText := summary
	if len(prompts) > 0 && strings.TrimSpace(prompts[0].Question) != "" {
		promptText = strings.TrimSpace(prompts[0].Question)
	}
	created := ev.Timestamp.UTC().Round(0)
	if created.IsZero() {
		created = fallbackNow
	}
	dedupKey := ComputeSwarmQuestionDedupKey(swarmID, ev)
	qID := strings.TrimSpace(ev.ID)
	if qID == "" {
		qID = dedupKey
	}
	hq := memoria.HandoffQuestion{
		QuestionID:       qID,
		DedupKey:         dedupKey,
		Revision:         strings.TrimSpace(ev.Revision),
		SwarmID:          swarmID,
		TaskName:         ev.TaskName,
		MemberName:       ev.MemberName,
		AttentionEventID: ev.ID,
		ConversationID:   ev.ConversationID,
		TrajectoryID:     ev.TrajectoryID,
		StepIndex:        ev.StepIndex,
		Summary:          summary,
		Prompt:           promptText,
		Prompts:          prompts,
		Status:           status,
		Answers:          answers,
		CreatedAt:        created,
		UpdatedAt:        fallbackNow,
	}
	if status != memoria.HandoffQuestionUnresolved && !fallbackNow.IsZero() {
		t := fallbackNow
		hq.AnsweredAt = &t
	}
	return hq
}

func extractHandoffQuestions(swarmID string, events []AttentionEvent, fallbackNow time.Time) (unresolved, resolved []memoria.HandoffQuestion) {
	resolvedIDs := make(map[string]bool)
	resolvedDedups := make(map[string]bool)
	var pending []memoria.HandoffQuestion
	for _, ev := range events {
		if ev.Kind != EscalationKindPendingQuestion {
			continue
		}
		if resStatus, ok := attentionEventResolvedStatus(ev); ok {
			hq := attentionEventToHandoffQuestion(swarmID, ev, resStatus, fallbackNow)
			if !resolvedIDs[hq.QuestionID] && !resolvedDedups[hq.DedupKey] {
				resolvedIDs[hq.QuestionID] = true
				resolvedDedups[hq.DedupKey] = true
				resolved = append(resolved, hq)
			}
			continue
		}
		// Keep questions that were still pending before CloseSwarmAttention (Pending==true),
		// submitting, or closed solely due to swarm completion/cancellation without resolution.
		if !ev.Pending && ev.DecisionState != "submitting" && !strings.Contains(ev.Summary, "[SWARM ") {
			continue
		}
		pending = append(pending, attentionEventToHandoffQuestion(swarmID, ev, memoria.HandoffQuestionUnresolved, fallbackNow))
	}
	for _, hq := range pending {
		if resolvedIDs[hq.QuestionID] || resolvedDedups[hq.DedupKey] {
			continue
		}
		unresolved = append(unresolved, hq)
	}
	return unresolved, resolved
}

// BuildSwarmHandoffRecord constructs a normalized, Fari-5-classified SwarmHandoffRecord
// from a terminal SwarmSnapshot, pre-close attention events, workspace repo receipts,
// and registered follow-ups.
func BuildSwarmHandoffRecord(
	snap *SwarmSnapshot,
	preCloseAttention []AttentionEvent,
	extraRepos []memoria.RepoReceipt,
	extraFollowUps []memoria.HandoffFollowUp,
	wsStatus *WorkspaceStatusReport,
	now time.Time,
) memoria.SwarmHandoffRecord {
	return buildSwarmHandoffRecord(snap, preCloseAttention, extraRepos, extraFollowUps, wsStatus, nil, now)
}

func buildSwarmHandoffRecord(
	snap *SwarmSnapshot,
	preCloseAttention []AttentionEvent,
	extraRepos []memoria.RepoReceipt,
	extraFollowUps []memoria.HandoffFollowUp,
	wsStatus *WorkspaceStatusReport,
	dirtyInfo *wsDirtyInfo,
	now time.Time,
) memoria.SwarmHandoffRecord {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC().Round(0)
	if snap == nil {
		return memoria.SwarmHandoffRecord{RecordedAt: now}
	}

	attEvents := preCloseAttention
	if len(attEvents) == 0 {
		attEvents = snap.Attention
	}
	unresolved, resolved := extractHandoffQuestions(snap.SwarmID, attEvents, now)
	allQuestions := slices.Concat(unresolved, resolved)

	// Collect artifact digests and owned paths from accepted tasks.
	ownedSet := make(map[string]struct{})
	artifactSet := make(map[string]struct{})
	for _, tName := range slices.Sorted(maps.Keys(snap.Tasks)) {
		t := snap.Tasks[tName]
		if t == nil {
			continue
		}
		if t.Status == TaskStatusAccepted {
			for _, p := range t.OwnedPaths {
				if trimmed := strings.TrimSpace(p); trimmed != "" {
					ownedSet[trimmed] = struct{}{}
				}
			}
			if h := strings.TrimSpace(t.ReportHash); h != "" {
				artifactSet[h] = struct{}{}
			}
			for _, art := range t.Artifacts {
				if d := strings.TrimSpace(art.Digest); d != "" {
					artifactSet[d] = struct{}{}
				}
			}
		}
	}
	ownedList := slices.Sorted(maps.Keys(ownedSet))
	artifactList := slices.Sorted(maps.Keys(artifactSet))

	repoByName := make(map[string]memoria.RepoReceipt)
	mergeReceipt := func(raw memoria.RepoReceipt) {
		r := memoria.CloneRepoReceipt(raw)
		name := strings.TrimSpace(r.Repo)
		if name == "" {
			return
		}
		r.Repo = name
		if prev, ok := repoByName[name]; ok {
			if r.WorkspaceKey == "" {
				r.WorkspaceKey = prev.WorkspaceKey
			}
			if r.Branch == "" {
				r.Branch = prev.Branch
			}
			if r.BaseCommitSHA == "" {
				r.BaseCommitSHA = prev.BaseCommitSHA
			}
			if r.CommitSHA == "" {
				r.CommitSHA = prev.CommitSHA
			}
			if r.HeadSHA == "" {
				r.HeadSHA = prev.HeadSHA
			}
			if r.TestStatus == "" {
				r.TestStatus = prev.TestStatus
			}
			if r.TestCommand == "" {
				r.TestCommand = prev.TestCommand
			}
			if r.TestEvidenceDigest == "" {
				r.TestEvidenceDigest = prev.TestEvidenceDigest
			}
			if r.ReleaseTag == "" {
				r.ReleaseTag = prev.ReleaseTag
			}
			if r.ReleaseStatus == "" {
				r.ReleaseStatus = prev.ReleaseStatus
			}
			if r.ReleaseDigest == "" {
				r.ReleaseDigest = prev.ReleaseDigest
			}
			r.Merged = r.Merged || prev.Merged
			r.Dirty = r.Dirty || prev.Dirty
			if r.Dirty {
				r.DirtyUnchecked = false
			} else {
				r.DirtyUnchecked = r.DirtyUnchecked && prev.DirtyUnchecked
			}
			if len(r.OwnedPaths) == 0 {
				r.OwnedPaths = slices.Clone(prev.OwnedPaths)
			}
			if len(r.ArtifactDigests) == 0 {
				r.ArtifactDigests = slices.Clone(prev.ArtifactDigests)
			}
			if r.VerifiedAt.IsZero() {
				r.VerifiedAt = prev.VerifiedAt
			}
		}
		repoByName[name] = r
	}

	wsDirtyState := func(repoName string, reportDirty bool) (dirty, unchecked bool, verifiedAt time.Time) {
		dirty = reportDirty
		if dirtyInfo == nil {
			return dirty, false, now
		}
		if dirtyInfo.dirtyRepos[repoName] {
			dirty = true
		}
		checked := dirty || dirtyInfo.checkedRepos[repoName]
		if checked {
			verifiedAt = now
		}
		return dirty, !checked, verifiedAt
	}

	if wsStatus != nil {
		if wsStatus.IsMultiRepo && len(wsStatus.SubRepos) > 0 {
			for _, sr := range wsStatus.SubRepos {
				rName := strings.TrimSpace(sr.Name)
				if rName == "" {
					rName = filepath.Base(strings.TrimSpace(sr.WSKey))
				}
				dirty, unchecked, verifiedAt := wsDirtyState(rName, sr.DirtyCount > 0 || sr.HasUnmerged)
				mergeReceipt(memoria.RepoReceipt{
					Repo:           rName,
					Branch:         sr.Branch,
					HeadSHA:        sr.HeadSHA,
					Dirty:          dirty,
					DirtyUnchecked: unchecked,
					VerifiedAt:     verifiedAt,
				})
			}
		} else if strings.TrimSpace(wsStatus.WSKey) != "" {
			rName := filepath.Base(strings.TrimSpace(wsStatus.WSKey))
			if rName != "" && rName != "." && rName != "/" {
				dirty, unchecked, verifiedAt := wsDirtyState(rName, len(wsStatus.DirtyFiles) > 0 || wsStatus.DirtyUnmerged)
				mergeReceipt(memoria.RepoReceipt{
					Repo:            rName,
					Branch:          wsStatus.Branch,
					HeadSHA:         wsStatus.HeadSHA,
					Dirty:           dirty,
					DirtyUnchecked:  unchecked,
					OwnedPaths:      slices.Clone(ownedList),
					ArtifactDigests: slices.Clone(artifactList),
					VerifiedAt:      verifiedAt,
				})
			}
		}
	} else {
		if dirtyInfo != nil && dirtyInfo.isMulti && len(dirtyInfo.checkedRepos) > 0 {
			for _, rName := range slices.Sorted(maps.Keys(dirtyInfo.checkedRepos)) {
				mergeReceipt(memoria.RepoReceipt{
					Repo:       rName,
					Dirty:      dirtyInfo.dirtyRepos[rName],
					VerifiedAt: now,
				})
			}
		} else {
			for _, uri := range snap.WorkspaceURIs {
				base := filepath.Base(strings.TrimSpace(strings.TrimPrefix(uri, "file://")))
				if base == "" || base == "." || base == "/" {
					continue
				}
				dirty := dirtyInfo != nil && dirtyInfo.dirtyRepos[base]
				checked := dirtyInfo != nil && (dirty || dirtyInfo.checkedRepos[base])
				var verifiedAt time.Time
				if checked {
					verifiedAt = now
				}
				mergeReceipt(memoria.RepoReceipt{
					Repo:            base,
					Dirty:           dirty,
					DirtyUnchecked:  !checked,
					OwnedPaths:      slices.Clone(ownedList),
					ArtifactDigests: slices.Clone(artifactList),
					VerifiedAt:      verifiedAt,
				})
			}
		}
	}
	for _, rawR := range extraRepos {
		r := memoria.CloneRepoReceipt(rawR)
		if len(r.ArtifactDigests) == 0 && len(artifactList) > 0 {
			r.ArtifactDigests = slices.Clone(artifactList)
		}
		mergeReceipt(r)
	}

	repos := make([]memoria.RepoReceipt, 0, len(repoByName))
	for _, name := range slices.Sorted(maps.Keys(repoByName)) {
		repos = append(repos, repoByName[name])
	}

	followUps := make([]memoria.HandoffFollowUp, 0, len(extraFollowUps))
	for _, fu := range extraFollowUps {
		followUps = append(followUps, ClassifyFollowUpWithFari5(memoria.CloneHandoffFollowUp(fu), allQuestions, repos))
	}

	var rootID, parentID string
	if snap.Lineage != nil {
		rootID = snap.Lineage.RootSwarmID
		parentID = snap.Lineage.ParentSwarmID
	}
	if rootID == "" {
		rootID = snap.SwarmID
	}

	return memoria.SwarmHandoffRecord{
		Schema:              memoria.HandoffRecordSchema,
		SwarmID:             snap.SwarmID,
		RootSwarmID:         rootID,
		ParentSwarmID:       parentID,
		Title:               snap.Title,
		GoalPurpose:         snap.GoalPurpose,
		FinalStatus:         snap.Status,
		CreatedAt:           snap.CreatedAt.UTC().Round(0),
		RecordedAt:          now,
		RepoReceipts:        repos,
		UnresolvedQuestions: unresolved,
		ResolvedQuestions:   resolved,
		FollowUps:           followUps,
		ArtifactDigests:     artifactList,
	}
}

func (m *Manager) collectHandoffWorkspace(snap *SwarmSnapshot, needsCleanCheck bool) (*WorkspaceStatusReport, *wsDirtyInfo) {
	info := &wsDirtyInfo{
		checkedRepos: make(map[string]bool),
		dirtyRepos:   make(map[string]bool),
	}
	if len(snap.WorkspaceURIs) == 0 {
		return nil, info
	}
	m.handoffs.mu.Lock()
	timeout := m.handoffs.wsTimeout
	wsFn := m.handoffs.wsStatusFn
	inspectFn := m.handoffs.inspectDirty
	m.handoffs.mu.Unlock()
	if timeout <= 0 {
		timeout = time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var wsStatus *WorkspaceStatusReport
	if wsFn == nil && m.wsBus != nil {
		wsFn = m.WorkspaceStatus
	}
	if wsFn != nil {
		includeDirty := needsCleanCheck
		rep, sErr := wsFn(ctx, WorkspaceStatusRequest{
			WorkspaceURIs: snap.WorkspaceURIs,
			IncludeDirty:  &includeDirty,
		})
		if sErr != nil || ctx.Err() != nil || rep == nil {
			return nil, info
		}
		wsStatus = rep
	}
	if !needsCleanCheck || ctx.Err() != nil {
		return wsStatus, info
	}
	if inspectFn == nil {
		inspectFn = worktree.DirtyPathsOrChildren
	}
	var dirs []string
	if wsStatus != nil && strings.TrimSpace(wsStatus.WSKey) != "" {
		dirs = []string{strings.TrimSpace(wsStatus.WSKey)}
	} else {
		for _, uri := range snap.WorkspaceURIs {
			if d := strings.TrimSpace(strings.TrimPrefix(uri, "file://")); d != "" {
				dirs = append(dirs, d)
			}
		}
	}
	for _, dir := range dirs {
		if ctx.Err() != nil {
			break
		}
		paths, hasUnmerged, isMulti, perRepo, dErr := inspectFn(ctx, dir)
		if dErr != nil || ctx.Err() != nil {
			continue
		}
		if isMulti {
			info.isMulti = true
			for name, count := range perRepo {
				info.checkedRepos[name] = true
				if count > 0 {
					info.dirtyRepos[name] = true
				}
			}
			continue
		}
		name := filepath.Base(dir)
		if name != "" && name != "." && name != "/" {
			info.checkedRepos[name] = true
			if len(paths) > 0 || hasUnmerged {
				info.dirtyRepos[name] = true
			}
		}
	}
	return wsStatus, info
}

func (m *Manager) recordSwarmHandoffOnClose(ls *liveSwarm, snap *SwarmSnapshot, preCloseAttention []AttentionEvent) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil || snap == nil {
		return
	}
	isChild := ls != nil && ls.depth > 0
	if !isChild && snap.Lineage != nil && (snap.Lineage.ParentSwarmID != "" || snap.Lineage.Depth > 0) {
		isChild = true
	}
	isTerminal := snap.Status == SwarmStatusCompleted || snap.Status == SwarmStatusCancelled
	src := ClassifyDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:     snap.SwarmID,
		Title:       snap.Title,
		GoalPurpose: snap.GoalPurpose,
	})
	trafficLive := src == DecisionTrafficSourceLive
	isBench := isBenchmarkJevEnv() || isBenchmarkSoakTitle(snap.Title)

	shouldRecord, err := handoffw5.TryAppShouldRecordHandoff(isChild, isTerminal, trafficLive, isBench)
	if err != nil || !shouldRecord {
		if isTerminal {
			m.handoffs.discardClosed(snap.SwarmID)
		}
		return
	}

	sid := strings.TrimSpace(snap.SwarmID)
	now := m.nowForLineage().UTC().Round(0)
	if pErr := m.publishPendingHandoff(pendingHandoff{
		snap:              snap,
		preCloseAttention: slices.Clone(preCloseAttention),
		now:               now,
	}); pErr != nil {
		log.Printf("[swarm] handoff publish %s: %v", sid, pErr)
	}
	_ = m.retryPendingSwarmHandoffsExcept(sid)
}

func (m *Manager) publishPendingHandoff(item pendingHandoff) error {
	s := m.handoffs
	sid := strings.TrimSpace(item.snap.SwarmID)
	if sid == "" {
		return memoria.ErrHandoffInvalid
	}
	s.publishMu.Lock()
	defer s.publishMu.Unlock()

	repos, fus, active, alreadyPublished := s.beginCloseout(sid, item)
	if alreadyPublished {
		return nil
	}
	needsCleanCheck := false
	for _, fu := range fus {
		if fu.RequiresCleanRepos {
			needsCleanCheck = true
			break
		}
	}
	wsStatus, dirtyInfo := m.collectHandoffWorkspace(active.snap, needsCleanCheck)
	closeoutRec := buildSwarmHandoffRecord(active.snap, active.preCloseAttention, repos, fus, wsStatus, dirtyInfo, active.now)
	closeoutReqID := "closeout:" + sid

	var lastErr error
	for attempt := range 4 {
		existing, loadErr := s.store.Load(sid)
		if errors.Is(loadErr, memoria.ErrHandoffNotFound) {
			_, pErr := s.store.Publish(memoria.PublishHandoffOptions{
				ExpectedNew:      true,
				RequestID:        closeoutReqID,
				ClassifyFollowUp: ClassifyFollowUpWithFari5,
				Now:              active.now,
			}, closeoutRec)
			if pErr == nil {
				s.markPublished(sid)
				return nil
			}
			lastErr = pErr
			if errors.Is(pErr, fs.ErrExist) || errors.Is(pErr, memoria.ErrHandoffRevisionConflict) {
				time.Sleep(time.Duration(attempt+1) * 10 * time.Millisecond)
				continue
			}
			return pErr
		}
		if loadErr != nil {
			return loadErr
		}

		// A ledger record already exists for sid. Distinguish a true closeout
		// replay from an unrelated/partial prepublish and CAS-merge cleanly.
		hasCloseout, reqErr := s.store.HasPublishRequest(sid, closeoutReqID)
		if reqErr != nil {
			return reqErr
		}
		merged, changed, mErr := mergeCloseoutWithExisting(*existing, closeoutRec)
		if mErr != nil {
			return mErr
		}
		if hasCloseout && !changed {
			s.markPublished(sid)
			return nil
		}
		_, pErr := s.store.Publish(memoria.PublishHandoffOptions{
			ExpectedRecordRevision: existing.Revision,
			ExpectedRecordSHA256:   existing.RecordSHA256,
			RequestID:              closeoutReqID,
			ClassifyFollowUp:       ClassifyFollowUpWithFari5,
			Now:                    active.now,
		}, merged)
		if pErr == nil {
			s.markPublished(sid)
			return nil
		}
		lastErr = pErr
		if errors.Is(pErr, fs.ErrExist) || errors.Is(pErr, memoria.ErrHandoffRevisionConflict) {
			time.Sleep(time.Duration(attempt+1) * 10 * time.Millisecond)
			continue
		}
		return pErr
	}
	return lastErr
}

// RetryPendingSwarmHandoffs retries publishing any closeout handoff records
// whose earlier commit failed transiently, retaining staged receipts and
// follow-ups until each record is durably committed.
func (m *Manager) RetryPendingSwarmHandoffs() error {
	return m.retryPendingSwarmHandoffsExcept("")
}

func (m *Manager) retryPendingSwarmHandoffsExcept(skipSID string) error {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil
	}
	s := m.handoffs
	s.mu.Lock()
	ids := slices.Sorted(maps.Keys(s.pending))
	s.mu.Unlock()
	var errs []error
	for _, sid := range ids {
		if sid == skipSID {
			continue
		}
		s.mu.Lock()
		item, ok := s.pending[sid]
		s.mu.Unlock()
		if !ok {
			continue
		}
		if err := m.publishPendingHandoff(item); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func cloneRepoReceipts(in []memoria.RepoReceipt) []memoria.RepoReceipt {
	if len(in) == 0 {
		return nil
	}
	out := make([]memoria.RepoReceipt, len(in))
	for i, r := range in {
		out[i] = memoria.CloneRepoReceipt(r)
	}
	return out
}

func cloneFollowUps(in []memoria.HandoffFollowUp) []memoria.HandoffFollowUp {
	if len(in) == 0 {
		return nil
	}
	out := make([]memoria.HandoffFollowUp, len(in))
	for i, fu := range in {
		out[i] = memoria.CloneHandoffFollowUp(fu)
	}
	return out
}

func (s *swarmHandoffStore) beginCloseout(sid string, item pendingHandoff) ([]memoria.RepoReceipt, []memoria.HandoffFollowUp, pendingHandoff, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.published[sid] {
		return nil, nil, pendingHandoff{}, true
	}
	s.closed[sid] = true
	if prev, ok := s.pending[sid]; ok {
		item = prev
	} else {
		s.pending[sid] = item
	}
	return cloneRepoReceipts(s.repoReceipts[sid]), cloneFollowUps(s.followUps[sid]), item, false
}

func (s *swarmHandoffStore) markPublished(sid string) {
	s.mu.Lock()
	s.published[sid] = true
	s.closed[sid] = true
	delete(s.repoReceipts, sid)
	delete(s.followUps, sid)
	delete(s.pending, sid)
	s.mu.Unlock()
}

func (s *swarmHandoffStore) discardClosed(swarmID string) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return
	}
	s.mu.Lock()
	s.closed[sid] = true
	delete(s.repoReceipts, sid)
	delete(s.followUps, sid)
	delete(s.pending, sid)
	s.mu.Unlock()
}

func (m *Manager) isSwarmClosedForHandoff(sid string) bool {
	if ls, err := m.getLiveRaw(sid); err == nil && ls != nil {
		if !ls.active.Load() {
			return true
		}
		if m.handoffs.store != nil {
			if committed, rErr := m.handoffs.store.HasPublishRequest(sid, "closeout:"+sid); rErr == nil && committed {
				return true
			}
		}
		return false
	}
	if m.handoffs.store != nil {
		if committed, rErr := m.handoffs.store.HasPublishRequest(sid, "closeout:"+sid); rErr == nil && committed {
			return true
		}
		if rec, err := m.handoffs.store.Load(sid); err == nil && rec != nil {
			if rec.FinalStatus == SwarmStatusCompleted || rec.FinalStatus == SwarmStatusCancelled {
				return true
			}
		}
	}
	return false
}

func isValidStagingFollowUpStatus(st string) bool {
	switch strings.TrimSpace(st) {
	case "", memoria.HandoffFollowUpStatusPending, memoria.HandoffFollowUpStatusReadyToChain,
		memoria.HandoffFollowUpStatusParked, memoria.HandoffFollowUpStatusChained,
		memoria.HandoffFollowUpStatusCompleted, memoria.HandoffFollowUpStatusCancelled:
		return true
	}
	return false
}

func equalStringSlicesNormalized(a, b []string) bool {
	return slices.Equal(a, b)
}

func equalFollowUpCoreSpec(a, b memoria.HandoffFollowUp) bool {
	if strings.TrimSpace(a.FollowUpID) != strings.TrimSpace(b.FollowUpID) ||
		strings.TrimSpace(a.Title) != strings.TrimSpace(b.Title) ||
		strings.TrimSpace(a.GoalPurpose) != strings.TrimSpace(b.GoalPurpose) ||
		strings.TrimSpace(a.Constraints) != strings.TrimSpace(b.Constraints) ||
		a.AutoChain != b.AutoChain ||
		a.RequiresCleanRepos != b.RequiresCleanRepos ||
		a.Priority != b.Priority {
		return false
	}
	if !equalStringSlicesNormalized(a.DependsOnQuestions, b.DependsOnQuestions) ||
		!equalStringSlicesNormalized(a.TargetRepos, b.TargetRepos) ||
		!equalStringSlicesNormalized(a.OwnedPaths, b.OwnedPaths) {
		return false
	}
	return maps.Equal(a.Metadata, b.Metadata)
}

func equalFollowUpRegistration(a, b memoria.HandoffFollowUp) bool {
	if !equalFollowUpCoreSpec(a, b) {
		return false
	}
	if strings.TrimSpace(a.Status) != strings.TrimSpace(b.Status) ||
		strings.TrimSpace(a.ChainedSwarmID) != strings.TrimSpace(b.ChainedSwarmID) {
		return false
	}
	if (a.WovenAt == nil) != (b.WovenAt == nil) {
		return false
	}
	if a.WovenAt != nil && !a.WovenAt.UTC().Round(0).Equal(b.WovenAt.UTC().Round(0)) {
		return false
	}
	return true
}

func mergeStringSliceUnique(base, extra []string) ([]string, bool) {
	seen := make(map[string]bool, len(base)+len(extra))
	out := make([]string, 0, len(base)+len(extra))
	for _, s := range base {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	added := false
	for _, s := range extra {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
			added = true
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, added
}

func mergeCloseoutWithExisting(existing, closeout memoria.SwarmHandoffRecord) (memoria.SwarmHandoffRecord, bool, error) {
	if strings.TrimSpace(existing.SwarmID) != strings.TrimSpace(closeout.SwarmID) {
		return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: swarm_id mismatch", memoria.ErrHandoffRevisionConflict)
	}
	out := memoria.SwarmHandoffRecord{
		Schema:      memoria.HandoffRecordSchema,
		SwarmID:     strings.TrimSpace(existing.SwarmID),
		CreatedAt:   existing.CreatedAt,
		FinalStatus: existing.FinalStatus,
		Title:       existing.Title,
		GoalPurpose: existing.GoalPurpose,
	}
	if exRoot, clRoot := strings.TrimSpace(existing.RootSwarmID), strings.TrimSpace(closeout.RootSwarmID); exRoot != "" && clRoot != "" && exRoot != clRoot {
		return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting root_swarm_id", memoria.ErrHandoffRevisionConflict)
	} else {
		out.RootSwarmID = nonEmpty(exRoot, clRoot)
	}
	if exParent, clParent := strings.TrimSpace(existing.ParentSwarmID), strings.TrimSpace(closeout.ParentSwarmID); exParent != "" && clParent != "" && exParent != clParent {
		return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting parent_swarm_id", memoria.ErrHandoffRevisionConflict)
	} else {
		out.ParentSwarmID = nonEmpty(exParent, clParent)
	}

	exStatus := strings.TrimSpace(existing.FinalStatus)
	clStatus := strings.TrimSpace(closeout.FinalStatus)
	exTerminal := exStatus == SwarmStatusCompleted || exStatus == SwarmStatusCancelled
	if exTerminal && clStatus != "" && exStatus != clStatus {
		return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting final_status %q vs %q", memoria.ErrHandoffRevisionConflict, exStatus, clStatus)
	}
	changed := false
	if nextStatus := nonEmpty(clStatus, exStatus); nextStatus != exStatus {
		out.FinalStatus = nextStatus
		changed = true
	}
	if nextTitle := nonEmpty(strings.TrimSpace(closeout.Title), strings.TrimSpace(existing.Title)); nextTitle != strings.TrimSpace(existing.Title) {
		out.Title = nextTitle
		changed = true
	}
	if nextGoal := nonEmpty(strings.TrimSpace(closeout.GoalPurpose), strings.TrimSpace(existing.GoalPurpose)); nextGoal != strings.TrimSpace(existing.GoalPurpose) {
		out.GoalPurpose = nextGoal
		changed = true
	}
	if out.CreatedAt.IsZero() || (!closeout.CreatedAt.IsZero() && closeout.CreatedAt.Before(out.CreatedAt)) {
		out.CreatedAt = closeout.CreatedAt
		changed = true
	}

	// Merge RepoReceipts.
	repoMap := make(map[string]memoria.RepoReceipt, len(existing.RepoReceipts)+len(closeout.RepoReceipts))
	for _, r := range existing.RepoReceipts {
		cr := memoria.CloneRepoReceipt(r)
		repoMap[strings.TrimSpace(cr.Repo)] = cr
	}
	for _, rawC := range closeout.RepoReceipts {
		cr := memoria.CloneRepoReceipt(rawC)
		name := strings.TrimSpace(cr.Repo)
		if name == "" {
			continue
		}
		cr.Repo = name
		er, ok := repoMap[name]
		if !ok {
			repoMap[name] = cr
			changed = true
			continue
		}
		if (er.CommitSHA != "" && cr.CommitSHA != "" && er.CommitSHA != cr.CommitSHA) ||
			(er.HeadSHA != "" && cr.HeadSHA != "" && er.HeadSHA != cr.HeadSHA) ||
			(er.BaseCommitSHA != "" && cr.BaseCommitSHA != "" && er.BaseCommitSHA != cr.BaseCommitSHA) ||
			(er.Branch != "" && cr.Branch != "" && er.Branch != cr.Branch) ||
			(er.ReleaseTag != "" && cr.ReleaseTag != "" && er.ReleaseTag != cr.ReleaseTag) {
			return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting repo receipt for %q", memoria.ErrHandoffRevisionConflict, name)
		}
		if er.TestStatus != "" && cr.TestStatus != "" && !strings.EqualFold(strings.TrimSpace(er.TestStatus), strings.TrimSpace(cr.TestStatus)) {
			return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting test_status for %q", memoria.ErrHandoffRevisionConflict, name)
		}
		m := er
		m.WorkspaceKey = nonEmpty(er.WorkspaceKey, cr.WorkspaceKey)
		m.Branch = nonEmpty(er.Branch, cr.Branch)
		m.BaseCommitSHA = nonEmpty(er.BaseCommitSHA, cr.BaseCommitSHA)
		m.CommitSHA = nonEmpty(er.CommitSHA, cr.CommitSHA)
		m.HeadSHA = nonEmpty(er.HeadSHA, cr.HeadSHA)
		m.TestStatus = nonEmpty(er.TestStatus, cr.TestStatus)
		m.TestCommand = nonEmpty(er.TestCommand, cr.TestCommand)
		m.TestEvidenceDigest = nonEmpty(er.TestEvidenceDigest, cr.TestEvidenceDigest)
		m.ReleaseTag = nonEmpty(er.ReleaseTag, cr.ReleaseTag)
		m.ReleaseStatus = nonEmpty(er.ReleaseStatus, cr.ReleaseStatus)
		m.ReleaseDigest = nonEmpty(er.ReleaseDigest, cr.ReleaseDigest)
		m.Merged = er.Merged || cr.Merged
		m.Dirty = er.Dirty || cr.Dirty
		switch {
		case m.Dirty:
			m.DirtyUnchecked = false
		case !cr.VerifiedAt.IsZero() && !cr.DirtyUnchecked:
			m.DirtyUnchecked = false
		case er.VerifiedAt.IsZero():
			m.DirtyUnchecked = er.DirtyUnchecked || cr.DirtyUnchecked
		}
		if m.VerifiedAt.IsZero() && !cr.VerifiedAt.IsZero() {
			m.VerifiedAt = cr.VerifiedAt
		}
		var opAdded, adAdded bool
		m.OwnedPaths, opAdded = mergeStringSliceUnique(er.OwnedPaths, cr.OwnedPaths)
		m.ArtifactDigests, adAdded = mergeStringSliceUnique(er.ArtifactDigests, cr.ArtifactDigests)
		if opAdded || adAdded || m.WorkspaceKey != er.WorkspaceKey || m.Branch != er.Branch ||
			m.BaseCommitSHA != er.BaseCommitSHA || m.CommitSHA != er.CommitSHA || m.HeadSHA != er.HeadSHA ||
			m.TestStatus != er.TestStatus || m.TestCommand != er.TestCommand || m.TestEvidenceDigest != er.TestEvidenceDigest ||
			m.ReleaseTag != er.ReleaseTag || m.ReleaseStatus != er.ReleaseStatus || m.ReleaseDigest != er.ReleaseDigest ||
			m.Merged != er.Merged || m.Dirty != er.Dirty || m.DirtyUnchecked != er.DirtyUnchecked || !m.VerifiedAt.Equal(er.VerifiedAt) {
			changed = true
		}
		repoMap[name] = m
	}
	out.RepoReceipts = make([]memoria.RepoReceipt, 0, len(repoMap))
	for _, name := range slices.Sorted(maps.Keys(repoMap)) {
		out.RepoReceipts = append(out.RepoReceipts, repoMap[name])
	}

	// Merge Questions, strictly preserving answered/dismissed/superseded state.
	type qLoc struct {
		inResolved bool
		idx        int
	}
	unres := make([]memoria.HandoffQuestion, len(existing.UnresolvedQuestions))
	for i, q := range existing.UnresolvedQuestions {
		unres[i] = memoria.CloneHandoffQuestion(q)
	}
	res := make([]memoria.HandoffQuestion, len(existing.ResolvedQuestions))
	for i, q := range existing.ResolvedQuestions {
		res[i] = memoria.CloneHandoffQuestion(q)
	}
	byQID := make(map[string]qLoc)
	byDK := make(map[string]qLoc)
	for i, q := range unres {
		if q.QuestionID != "" {
			byQID[q.QuestionID] = qLoc{inResolved: false, idx: i}
		}
		if q.DedupKey != "" {
			byDK[q.DedupKey] = qLoc{inResolved: false, idx: i}
		}
	}
	for i, q := range res {
		if q.QuestionID != "" {
			byQID[q.QuestionID] = qLoc{inResolved: true, idx: i}
		}
		if q.DedupKey != "" {
			byDK[q.DedupKey] = qLoc{inResolved: true, idx: i}
		}
	}
	for _, rawCQ := range closeout.AllQuestions() {
		cq := memoria.CloneHandoffQuestion(rawCQ)
		var locID qLoc
		var okID bool
		if cq.QuestionID != "" {
			locID, okID = byQID[cq.QuestionID]
		}
		locDK, okDK := qLoc{}, false
		if cq.DedupKey != "" {
			locDK, okDK = byDK[cq.DedupKey]
		}
		if okID && okDK && locID != locDK {
			return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting question identity %q", memoria.ErrHandoffRevisionConflict, cq.QuestionID)
		}
		if !okID && !okDK {
			if cq.Status == memoria.HandoffQuestionUnresolved {
				loc := qLoc{inResolved: false, idx: len(unres)}
				unres = append(unres, cq)
				if cq.QuestionID != "" {
					byQID[cq.QuestionID] = loc
				}
				if cq.DedupKey != "" {
					byDK[cq.DedupKey] = loc
				}
			} else {
				loc := qLoc{inResolved: true, idx: len(res)}
				res = append(res, cq)
				if cq.QuestionID != "" {
					byQID[cq.QuestionID] = loc
				}
				if cq.DedupKey != "" {
					byDK[cq.DedupKey] = loc
				}
			}
			changed = true
			continue
		}
		loc := locID
		if !okID {
			loc = locDK
		}
		var eq *memoria.HandoffQuestion
		if loc.inResolved {
			eq = &res[loc.idx]
		} else {
			eq = &unres[loc.idx]
		}
		if okID && eq.AttentionEventID != "" && cq.AttentionEventID != "" && eq.AttentionEventID != cq.AttentionEventID {
			return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting attention_event_id for question %q", memoria.ErrHandoffRevisionConflict, cq.QuestionID)
		}
		if eq.Status != memoria.HandoffQuestionUnresolved {
			if eq.AttentionEventID == "" && cq.AttentionEventID != "" {
				eq.AttentionEventID = cq.AttentionEventID
			}
			continue
		}
		if cq.Status == memoria.HandoffQuestionAnswered || cq.Status == memoria.HandoffQuestionDismissed {
			eq.Status = cq.Status
			eq.Answer = cq.Answer
			eq.Answers = slices.Clone(cq.Answers)
			eq.AnsweredBy = cq.AnsweredBy
			eq.AnswerRequestID = cq.AnswerRequestID
			eq.AnsweredAt = cq.AnsweredAt
			if len(cq.Prompts) > 0 {
				eq.Prompts = slices.Clone(cq.Prompts)
			}
			eq.Revision = ""
			changed = true
		} else if len(eq.Prompts) == 0 && len(cq.Prompts) > 0 {
			eq.Prompts = slices.Clone(cq.Prompts)
			eq.Revision = ""
			changed = true
		}
	}
	out.UnresolvedQuestions = unres
	out.ResolvedQuestions = res

	// Merge FollowUps monotonically: retain advanced durable state over pending input,
	// adopt compatible advanced incoming state, and fail closed on incompatible states.
	fus := make([]memoria.HandoffFollowUp, 0, len(existing.FollowUps)+len(closeout.FollowUps))
	fuByID := make(map[string]int, len(existing.FollowUps))
	for _, fu := range existing.FollowUps {
		cp := memoria.CloneHandoffFollowUp(fu)
		if cp.FollowUpID != "" {
			fuByID[cp.FollowUpID] = len(fus)
		}
		fus = append(fus, cp)
	}
	for _, rawFU := range closeout.FollowUps {
		cfu := memoria.CloneHandoffFollowUp(rawFU)
		if cfu.FollowUpID != "" {
			if idx, exists := fuByID[cfu.FollowUpID]; exists {
				mergedFU, fuChanged, fuErr := mergeFollowUpState(fus[idx], cfu)
				if fuErr != nil {
					return memoria.SwarmHandoffRecord{}, false, fuErr
				}
				if fuChanged {
					fus[idx] = mergedFU
					changed = true
				}
				continue
			}
			fuByID[cfu.FollowUpID] = len(fus)
		}
		fus = append(fus, cfu)
		changed = true
	}
	out.FollowUps = fus

	var adChanged, noteChanged bool
	out.ArtifactDigests, adChanged = mergeStringSliceUnique(existing.ArtifactDigests, closeout.ArtifactDigests)
	out.Notes, noteChanged = mergeStringSliceUnique(existing.Notes, closeout.Notes)
	if adChanged || noteChanged {
		changed = true
	}
	if len(existing.Metadata) > 0 || len(closeout.Metadata) > 0 {
		meta := maps.Clone(existing.Metadata)
		if meta == nil {
			meta = make(map[string]string, len(closeout.Metadata))
		}
		for k, v := range closeout.Metadata {
			if ev, ok := meta[k]; ok && ev != v {
				return memoria.SwarmHandoffRecord{}, false, fmt.Errorf("%w: conflicting metadata key %q", memoria.ErrHandoffRevisionConflict, k)
			} else if !ok {
				meta[k] = v
				changed = true
			}
		}
		out.Metadata = meta
	}
	return out, changed, nil
}

type fuLifecycleState int

const (
	fuStateInitial fuLifecycleState = iota
	fuStateChained
	fuStateCompleted
	fuStateCancelled
)

func classifyFollowUpLifecycle(fu memoria.HandoffFollowUp) (fuLifecycleState, string) {
	cid := strings.TrimSpace(fu.ChainedSwarmID)
	switch strings.TrimSpace(fu.Status) {
	case memoria.HandoffFollowUpStatusCompleted:
		return fuStateCompleted, cid
	case memoria.HandoffFollowUpStatusCancelled:
		return fuStateCancelled, cid
	case memoria.HandoffFollowUpStatusChained:
		return fuStateChained, cid
	default:
		if cid != "" {
			return fuStateChained, cid
		}
		return fuStateInitial, ""
	}
}

func lifecycleStatusString(st fuLifecycleState) string {
	switch st {
	case fuStateCompleted:
		return memoria.HandoffFollowUpStatusCompleted
	case fuStateCancelled:
		return memoria.HandoffFollowUpStatusCancelled
	case fuStateChained:
		return memoria.HandoffFollowUpStatusChained
	default:
		return ""
	}
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := t.UTC().Round(0)
	return &cp
}

func mergeFollowUpState(existing, incoming memoria.HandoffFollowUp) (memoria.HandoffFollowUp, bool, error) {
	if !equalFollowUpCoreSpec(existing, incoming) {
		return memoria.HandoffFollowUp{}, false, fmt.Errorf("%w: conflicting follow_up_id %q", memoria.ErrHandoffRevisionConflict, incoming.FollowUpID)
	}
	stE, cidE := classifyFollowUpLifecycle(existing)
	stC, cidC := classifyFollowUpLifecycle(incoming)
	if cidE != "" && cidC != "" && cidE != cidC {
		return memoria.HandoffFollowUp{}, false, fmt.Errorf("%w: conflicting chained_swarm_id for follow_up_id %q (%q vs %q)", memoria.ErrHandoffRevisionConflict, incoming.FollowUpID, cidE, cidC)
	}
	if existing.Classification == memoria.HandoffFollowUpClassBlockedInvalid && stC != fuStateInitial && stC != fuStateCancelled {
		return memoria.HandoffFollowUp{}, false, fmt.Errorf("%w: cannot advance blocked_invalid follow_up_id %q", memoria.ErrHandoffRevisionConflict, incoming.FollowUpID)
	}
	if stC == fuStateInitial {
		return existing, false, nil
	}
	if (stE == fuStateCompleted || stE == fuStateCancelled) && stC != stE {
		if stC != fuStateChained || cidE == "" || cidE != cidC {
			return memoria.HandoffFollowUp{}, false, fmt.Errorf("%w: incompatible lifecycle transition (%s -> %s) for follow_up_id %q", memoria.ErrHandoffRevisionConflict, existing.Status, incoming.Status, incoming.FollowUpID)
		}
		return existing, false, nil
	}

	out := memoria.CloneHandoffFollowUp(existing)
	changed := false
	if target := lifecycleStatusString(stC); out.Status != target {
		out.Status = target
		out.Classification, out.ClassificationReason = "", ""
		changed = true
	}
	if cid := nonEmpty(cidE, cidC); out.ChainedSwarmID != cid {
		out.ChainedSwarmID = cid
		changed = true
	}
	if incoming.WovenAt != nil && (out.WovenAt == nil || stC != stE) {
		out.WovenAt = cloneTimePtr(incoming.WovenAt)
		changed = true
	}
	return out, changed, nil
}

// RegisterSwarmFollowUps stages deep-copied annotated follow-ups on a live swarm
// so they are classified via Fari 5 and durably written into SwarmHandoffRecord at closeout.
// Rejects closed swarms and conflicting duplicate follow_up_id entries atomically before staging.
func (m *Manager) RegisterSwarmFollowUps(swarmID string, followUps []memoria.HandoffFollowUp) error {
	if m == nil || m.handoffs == nil || strings.TrimSpace(swarmID) == "" {
		return memoria.ErrHandoffInvalid
	}
	sid := strings.TrimSpace(swarmID)
	m.handoffs.mu.Lock()
	alreadyClosed := m.handoffs.closed[sid] || m.handoffs.published[sid]
	m.handoffs.mu.Unlock()
	if alreadyClosed || m.isSwarmClosedForHandoff(sid) {
		return fmt.Errorf("%w: swarm %s handoff already closing or published", memoria.ErrHandoffRevisionConflict, sid)
	}
	cloned := cloneFollowUps(followUps)
	for i := range cloned {
		cloned[i].FollowUpID = strings.TrimSpace(cloned[i].FollowUpID)
		cloned[i].Status = strings.TrimSpace(cloned[i].Status)
		cloned[i].ChainedSwarmID = strings.TrimSpace(cloned[i].ChainedSwarmID)
		if !isValidStagingFollowUpStatus(cloned[i].Status) {
			return fmt.Errorf("%w: unsupported follow-up status %q", memoria.ErrHandoffInvalid, cloned[i].Status)
		}
		if cloned[i].Status == memoria.HandoffFollowUpStatusChained && cloned[i].ChainedSwarmID == "" {
			return fmt.Errorf("%w: chained follow-up %q missing chained_swarm_id", memoria.ErrHandoffInvalid, cloned[i].FollowUpID)
		}
	}

	m.handoffs.mu.Lock()
	defer m.handoffs.mu.Unlock()
	if m.handoffs.closed[sid] || m.handoffs.published[sid] {
		return fmt.Errorf("%w: swarm %s handoff already closing or published", memoria.ErrHandoffRevisionConflict, sid)
	}
	byID := make(map[string]memoria.HandoffFollowUp, len(m.handoffs.followUps[sid])+len(cloned))
	for _, existing := range m.handoffs.followUps[sid] {
		if id := strings.TrimSpace(existing.FollowUpID); id != "" {
			byID[id] = existing
		}
	}
	toAppend := make([]memoria.HandoffFollowUp, 0, len(cloned))
	for _, fu := range cloned {
		if fu.FollowUpID != "" {
			if prev, exists := byID[fu.FollowUpID]; exists {
				if !equalFollowUpRegistration(prev, fu) {
					return fmt.Errorf("%w: conflicting duplicate follow_up_id %q", memoria.ErrHandoffRevisionConflict, fu.FollowUpID)
				}
				continue
			}
			byID[fu.FollowUpID] = fu
		}
		toAppend = append(toAppend, fu)
	}
	m.handoffs.followUps[sid] = append(m.handoffs.followUps[sid], toAppend...)
	return nil
}

// RegisterSwarmRepoReceipts stages deep-copied verified commit/test/release receipts
// on a live swarm for inclusion in its SwarmHandoffRecord at closeout.
// Rejects closed swarms and empty repo names atomically before staging.
func (m *Manager) RegisterSwarmRepoReceipts(swarmID string, receipts []memoria.RepoReceipt) error {
	if m == nil || m.handoffs == nil || strings.TrimSpace(swarmID) == "" {
		return memoria.ErrHandoffInvalid
	}
	sid := strings.TrimSpace(swarmID)
	m.handoffs.mu.Lock()
	alreadyClosed := m.handoffs.closed[sid] || m.handoffs.published[sid]
	m.handoffs.mu.Unlock()
	if alreadyClosed || m.isSwarmClosedForHandoff(sid) {
		return fmt.Errorf("%w: swarm %s handoff already closing or published", memoria.ErrHandoffRevisionConflict, sid)
	}
	cloned := cloneRepoReceipts(receipts)
	for i := range cloned {
		cloned[i].Repo = strings.TrimSpace(cloned[i].Repo)
		if cloned[i].Repo == "" {
			return fmt.Errorf("%w: repo receipt missing repo name", memoria.ErrHandoffInvalid)
		}
	}
	m.handoffs.mu.Lock()
	defer m.handoffs.mu.Unlock()
	if m.handoffs.closed[sid] || m.handoffs.published[sid] {
		return fmt.Errorf("%w: swarm %s handoff already closing or published", memoria.ErrHandoffRevisionConflict, sid)
	}
	m.handoffs.repoReceipts[sid] = append(m.handoffs.repoReceipts[sid], cloned...)
	return nil
}

// PublishSwarmHandoff writes or updates a SwarmHandoffRecord using the compiled
// Fari 5 classifier.
func (m *Manager) PublishSwarmHandoff(rec memoria.SwarmHandoffRecord, opts memoria.PublishHandoffOptions) (*memoria.SwarmHandoffRecord, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, memoria.ErrHandoffInvalid
	}
	if opts.ClassifyFollowUp == nil {
		opts.ClassifyFollowUp = ClassifyFollowUpWithFari5
	}
	if opts.Now.IsZero() {
		opts.Now = m.nowForLineage().UTC()
	}
	return m.handoffs.store.Publish(opts, rec)
}

// SwarmHandoff loads and SHA-256 verifies the SwarmHandoffRecord for swarmID.
func (m *Manager) SwarmHandoff(swarmID string) (*memoria.SwarmHandoffRecord, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, memoria.ErrHandoffNotFound
	}
	return m.handoffs.store.Load(swarmID)
}

// ListSwarmHandoffs returns all SHA-256 verified SwarmHandoffRecords.
func (m *Manager) ListSwarmHandoffs() ([]*memoria.SwarmHandoffRecord, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, nil
	}
	return m.handoffs.store.List()
}

// ListMemoriaUnresolvedQuestions returns deduplicated unresolved questions
// across all durable SwarmHandoffRecords.
func (m *Manager) ListMemoriaUnresolvedQuestions() ([]memoria.HandoffQuestion, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, nil
	}
	return m.handoffs.store.ListUnresolvedQuestions()
}

// ListWeavingFollowUps returns all question-blocked / parked follow-ups in the
// shared Memoria weaving ledger.
func (m *Manager) ListWeavingFollowUps() ([]memoria.SwarmFollowUpView, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, nil
	}
	return m.handoffs.store.ListWeavingFollowUps()
}

// ListImmediateFollowUps returns all question-independent follow-ups ready for
// immediate successor chaining.
func (m *Manager) ListImmediateFollowUps() ([]memoria.SwarmFollowUpView, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, nil
	}
	return m.handoffs.store.ListImmediateFollowUps()
}

// AnswerMemoriaHandoffQuestion answers an unresolved Memoria handoff question
// with Fari 5 revision/idempotency verification and re-classifies follow-ups.
func (m *Manager) AnswerMemoriaHandoffQuestion(req memoria.AnswerHandoffQuestionRequest) (*memoria.AnswerHandoffQuestionResult, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, memoria.ErrHandoffNotFound
	}
	if req.ClassifyFollowUp == nil {
		req.ClassifyFollowUp = ClassifyFollowUpWithFari5
	}
	if req.CheckRevision == nil {
		req.CheckRevision = func(curStatus, curRev, expectedRev string, reqIDPresent, sameReqSameDecision, sameReqDiffDecision, trustedBypass bool) (bool, bool, bool) {
			out := CheckHandoffQuestionRevisionWithFari5(curStatus, curRev, expectedRev, reqIDPresent, sameReqSameDecision, sameReqDiffDecision, trustedBypass)
			return out.Allowed, out.IdempotentReplay, out.Conflict
		}
	}
	if req.Now.IsZero() {
		req.Now = m.nowForLineage().UTC()
	}
	return m.handoffs.store.AnswerQuestion(req)
}

// MarkHandoffFollowUpChained records an atomic CAS transition of a follow-up to chained/completed.
func (m *Manager) MarkHandoffFollowUpChained(req memoria.MarkFollowUpChainedRequest) (*memoria.SwarmHandoffRecord, error) {
	if m == nil || m.handoffs == nil || m.handoffs.store == nil {
		return nil, memoria.ErrHandoffNotFound
	}
	if req.Now.IsZero() {
		req.Now = m.nowForLineage().UTC()
	}
	return m.handoffs.store.MarkFollowUpChained(req)
}
