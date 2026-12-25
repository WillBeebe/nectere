package memoria

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// HandoffLedgerSchema identifies the content-addressed handoff index format.
	HandoffLedgerSchema = "swarm-handoff-ledger-v1"
	// HandoffRecordSchema identifies the content-addressed SwarmHandoffRecord format.
	HandoffRecordSchema = "swarm-handoff-record-v1"
	// DefaultHandoffRoom is the shared Memoria room storing swarm closeout handoffs.
	DefaultHandoffRoom = "swarm-handoffs"

	HandoffQuestionUnresolved = "unresolved"
	HandoffQuestionAnswered   = "answered"
	HandoffQuestionDismissed  = "dismissed"
	HandoffQuestionSuperseded = "superseded"

	HandoffFollowUpClassImmediateChain = "immediate_chain"
	HandoffFollowUpClassParkWeaving    = "park_weaving"
	HandoffFollowUpClassCompleted      = "completed"
	HandoffFollowUpClassBlockedInvalid = "blocked_invalid"

	HandoffFollowUpStatusPending      = "pending"
	HandoffFollowUpStatusReadyToChain = "ready_to_chain"
	HandoffFollowUpStatusParked       = "parked"
	HandoffFollowUpStatusChained      = "chained"
	HandoffFollowUpStatusCompleted    = "completed"
	HandoffFollowUpStatusCancelled    = "cancelled"

	maxHandoffRecordBytes = 2 << 20
	maxHandoffIndexBytes  = 4 << 20
	maxAppliedRequests    = 512
)

var (
	ErrHandoffNotFound         = errors.New("memoria: handoff record not found")
	ErrHandoffRevisionConflict = errors.New("memoria: handoff revision conflict")
	ErrHandoffCorrupt          = errors.New("memoria: corrupt handoff snapshot or digest mismatch")
	ErrHandoffInvalid          = errors.New("memoria: invalid handoff request")
)

// RepoReceipt records commit, test, and release receipts for one repository
// touched during a swarm run.
type RepoReceipt struct {
	Repo               string    `json:"repo"`
	WorkspaceKey       string    `json:"workspace_key,omitempty"`
	Branch             string    `json:"branch,omitempty"`
	BaseCommitSHA      string    `json:"base_commit_sha,omitempty"`
	CommitSHA          string    `json:"commit_sha,omitempty"`
	HeadSHA            string    `json:"head_sha,omitempty"`
	Merged             bool      `json:"merged,omitempty"`
	Dirty              bool      `json:"dirty,omitempty"`
	DirtyUnchecked     bool      `json:"dirty_unchecked,omitempty"`
	TestStatus         string    `json:"test_status,omitempty"`
	TestCommand        string    `json:"test_command,omitempty"`
	TestEvidenceDigest string    `json:"test_evidence_digest,omitempty"`
	ReleaseTag         string    `json:"release_tag,omitempty"`
	ReleaseStatus      string    `json:"release_status,omitempty"`
	ReleaseDigest      string    `json:"release_digest,omitempty"`
	OwnedPaths         []string  `json:"owned_paths,omitempty"`
	ArtifactDigests    []string  `json:"artifact_digests,omitempty"`
	VerifiedAt         time.Time `json:"verified_at,omitzero"`
}

// HandoffQuestionOption captures one selectable choice for an unresolved question.
type HandoffQuestionOption struct {
	ID          string `json:"id"`
	Text        string `json:"text"`
	Description string `json:"description,omitempty"`
}

// HandoffQuestionPrompt captures a structured prompt entry inside a question.
type HandoffQuestionPrompt struct {
	Question          string                  `json:"question"`
	Options           []HandoffQuestionOption `json:"options,omitempty"`
	IsMultiSelect     bool                    `json:"is_multi_select,omitempty"`
	SelectedOptionIDs []string                `json:"selected_option_ids,omitempty"`
	WriteInResponse   string                  `json:"write_in_response,omitempty"`
	Skipped           bool                    `json:"skipped,omitempty"`
}

// HandoffQuestionAnswer records a structured answer for one prompt index.
type HandoffQuestionAnswer struct {
	QuestionIndex     int      `json:"question_index"`
	SelectedOptionIDs []string `json:"selected_option_ids,omitempty"`
	WriteInResponse   string   `json:"write_in_response,omitempty"`
	Skipped           bool     `json:"skipped,omitempty"`
}

// HandoffQuestion represents a durable human question captured at closeout
// (or synchronized from live attention) with dedup keys and revision guards.
type HandoffQuestion struct {
	QuestionID       string                  `json:"question_id"`
	DedupKey         string                  `json:"dedup_key"`
	Revision         string                  `json:"revision"`
	SwarmID          string                  `json:"swarm_id"`
	TaskName         string                  `json:"task_name,omitempty"`
	MemberName       string                  `json:"member_name,omitempty"`
	AttentionEventID string                  `json:"attention_event_id,omitempty"`
	ConversationID   string                  `json:"conversation_id,omitempty"`
	TrajectoryID     string                  `json:"trajectory_id,omitempty"`
	StepIndex        uint32                  `json:"step_index,omitempty"`
	Summary          string                  `json:"summary"`
	Prompt           string                  `json:"prompt,omitempty"`
	Prompts          []HandoffQuestionPrompt `json:"prompts,omitempty"`
	Status           string                  `json:"status"`
	Answer           string                  `json:"answer,omitempty"`
	Answers          []HandoffQuestionAnswer `json:"answers,omitempty"`
	AnsweredBy       string                  `json:"answered_by,omitempty"`
	AnswerRequestID  string                  `json:"answer_request_id,omitempty"`
	AnsweredAt       *time.Time              `json:"answered_at,omitempty"`
	CreatedAt        time.Time               `json:"created_at,omitzero"`
	UpdatedAt        time.Time               `json:"updated_at,omitzero"`
}

// HandoffFollowUp represents an annotated post-swarm follow-up task or successor
// swarm candidate classified into immediate_chain vs park_weaving.
type HandoffFollowUp struct {
	FollowUpID           string            `json:"follow_up_id"`
	Title                string            `json:"title"`
	GoalPurpose          string            `json:"goal_purpose"`
	Constraints          string            `json:"constraints,omitempty"`
	DependsOnQuestions   []string          `json:"depends_on_questions,omitempty"`
	TargetRepos          []string          `json:"target_repos,omitempty"`
	OwnedPaths           []string          `json:"owned_paths,omitempty"`
	AutoChain            bool              `json:"auto_chain"`
	RequiresCleanRepos   bool              `json:"requires_clean_repos,omitempty"`
	Priority             int               `json:"priority,omitempty"`
	Classification       string            `json:"classification,omitempty"`
	ClassificationReason string            `json:"classification_reason,omitempty"`
	Status               string            `json:"status,omitempty"`
	ChainedSwarmID       string            `json:"chained_swarm_id,omitempty"`
	WovenAt              *time.Time        `json:"woven_at,omitempty"`
	Metadata             map[string]string `json:"metadata,omitempty"`
}

// SwarmHandoffRecord is the durable content-addressed end-of-swarm handoff
// stored in shared Memoria. RecordSHA256 carries the SHA-256 hex digest of the
// canonical serialized JSON body (with RecordSHA256 cleared prior to hashing).
type SwarmHandoffRecord struct {
	Schema              string            `json:"schema"`
	SwarmID             string            `json:"swarm_id"`
	RootSwarmID         string            `json:"root_swarm_id,omitempty"`
	ParentSwarmID       string            `json:"parent_swarm_id,omitempty"`
	Title               string            `json:"title"`
	GoalPurpose         string            `json:"goal_purpose,omitempty"`
	FinalStatus         string            `json:"final_status"`
	Revision            uint64            `json:"revision"`
	PreviousSHA256      *string           `json:"previous_sha256"`
	RecordSHA256        string            `json:"record_sha256,omitempty"`
	CreatedAt           time.Time         `json:"created_at,omitzero"`
	RecordedAt          time.Time         `json:"recorded_at"`
	RepoReceipts        []RepoReceipt     `json:"repo_receipts,omitempty"`
	UnresolvedQuestions []HandoffQuestion `json:"unresolved_questions,omitempty"`
	ResolvedQuestions   []HandoffQuestion `json:"resolved_questions,omitempty"`
	FollowUps           []HandoffFollowUp `json:"follow_ups,omitempty"`
	ArtifactDigests     []string          `json:"artifact_digests,omitempty"`
	Notes               []string          `json:"notes,omitempty"`
	Metadata            map[string]string `json:"metadata,omitempty"`
}

// AllQuestions returns UnresolvedQuestions followed by ResolvedQuestions.
func (r SwarmHandoffRecord) AllQuestions() []HandoffQuestion {
	return slices.Concat(r.UnresolvedQuestions, r.ResolvedQuestions)
}

// HandoffSwarmRef indexes the latest content-addressed SwarmHandoffRecord for one swarm.
type HandoffSwarmRef struct {
	SwarmID         string    `json:"swarm_id"`
	Title           string    `json:"title,omitempty"`
	FinalStatus     string    `json:"final_status"`
	RecordVersion   string    `json:"record_version"`
	Revision        uint64    `json:"revision"`
	UnresolvedCount int       `json:"unresolved_count"`
	FollowUpCount   int       `json:"follow_up_count"`
	ImmediateCount  int       `json:"immediate_count"`
	ParkedCount     int       `json:"parked_count"`
	ChainedCount    int       `json:"chained_count"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// HandoffLedgerIndex is the content-addressed manifest at <room>/<version>.json
// referenced by <room>/current.
type HandoffLedgerIndex struct {
	Schema          string                     `json:"schema"`
	Room            string                     `json:"room"`
	Previous        *string                    `json:"previous"`
	Revision        uint64                     `json:"revision"`
	UpdatedAt       time.Time                  `json:"updated_at"`
	Swarms          map[string]HandoffSwarmRef `json:"swarms"`
	AppliedRequests map[string]string          `json:"applied_requests,omitempty"`
}

// FollowUpClassifier classifies a single follow-up given the full question and
// repository receipt context of a SwarmHandoffRecord.
type FollowUpClassifier func(fu HandoffFollowUp, questions []HandoffQuestion, repos []RepoReceipt) HandoffFollowUp

// QuestionRevisionChecker validates question revision guards and idempotency.
type QuestionRevisionChecker func(curStatus, curRev, expectedRev string, reqIDPresent, sameReqSameDecision, sameReqDiffDecision, trustedBypass bool) (allowed, idempotentReplay, conflict bool)

// PublishHandoffOptions configures optimistic concurrency and classification for PublishHandoff.
type PublishHandoffOptions struct {
	ExpectedNew            bool
	ExpectedRecordRevision uint64
	ExpectedRecordSHA256   string
	IdempotentIfExists     bool
	RequestID              string
	ClassifyFollowUp       FollowUpClassifier
	Now                    time.Time
}

// AnswerHandoffQuestionRequest resolves one or more matching unresolved questions
// with revision guards and idempotency.
type AnswerHandoffQuestionRequest struct {
	SwarmID                string
	QuestionID             string
	DedupKey               string
	ExpectedQuestionRev    string
	ExpectedRecordRevision uint64
	TrustedBypassRevision  bool
	MatchAllByDedupKey     bool
	RequestID              string
	Status                 string // defaults to HandoffQuestionAnswered; may be HandoffQuestionDismissed
	Answer                 string
	Answers                []HandoffQuestionAnswer
	AnsweredBy             string
	ClassifyFollowUp       FollowUpClassifier
	CheckRevision          QuestionRevisionChecker
	Now                    time.Time
}

// SwarmFollowUpView pairs a swarm handoff reference with an individual follow-up.
type SwarmFollowUpView struct {
	SwarmID       string          `json:"swarm_id"`
	Title         string          `json:"title,omitempty"`
	RecordVersion string          `json:"record_version"`
	Revision      uint64          `json:"revision"`
	FollowUp      HandoffFollowUp `json:"follow_up"`
}

// AnswerHandoffQuestionResult reports the updated records and any follow-ups
// newly unblocked into immediate_chain by the answer.
type AnswerHandoffQuestionResult struct {
	IndexVersion      string                `json:"index_version"`
	IdempotentReplay  bool                  `json:"idempotent_replay,omitempty"`
	UpdatedRecords    []*SwarmHandoffRecord `json:"updated_records,omitempty"`
	UnblockedFollowUp []SwarmFollowUpView   `json:"unblocked_follow_ups,omitempty"`
}

// MarkFollowUpChainedRequest atomically records that an unblocked follow-up was
// chained to a successor swarm (or marked completed/cancelled).
type MarkFollowUpChainedRequest struct {
	SwarmID                string
	FollowUpID             string
	ExpectedRecordRevision uint64
	ExpectedFollowUpStatus string
	ChainedSwarmID         string
	Status                 string // defaults to HandoffFollowUpStatusChained
	RequestID              string
	Now                    time.Time
}

// HandoffStore serializes in-process access to a shared Memoria handoff room.
type HandoffStore struct {
	dir  string
	room string
	mu   sync.Mutex
}

// NewHandoffStore returns a thread-safe handle to a Memoria handoff room.
func NewHandoffStore(dir, room string) *HandoffStore {
	if strings.TrimSpace(room) == "" {
		room = DefaultHandoffRoom
	}
	return &HandoffStore{dir: strings.TrimSpace(dir), room: strings.TrimSpace(room)}
}

func (s *HandoffStore) Dir() string  { return s.dir }
func (s *HandoffStore) Room() string { return s.room }

func withStoreLock[T any](s *HandoffStore, fn func() (T, error)) (T, error) {
	if s == nil {
		var zero T
		return zero, ErrHandoffInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return fn()
}

func (s *HandoffStore) HasPublishRequest(swarmID, requestID string) (bool, error) {
	return withStoreLock(s, func() (bool, error) {
		return HasPublishHandoffRequest(s.dir, s.room, swarmID, requestID)
	})
}

func (s *HandoffStore) Publish(opts PublishHandoffOptions, rec SwarmHandoffRecord) (*SwarmHandoffRecord, error) {
	return withStoreLock(s, func() (*SwarmHandoffRecord, error) { return PublishHandoff(s.dir, s.room, opts, rec) })
}

func (s *HandoffStore) Load(swarmID string) (*SwarmHandoffRecord, error) {
	return withStoreLock(s, func() (*SwarmHandoffRecord, error) { return LoadSwarmHandoff(s.dir, s.room, swarmID) })
}

func (s *HandoffStore) List() ([]*SwarmHandoffRecord, error) {
	return withStoreLock(s, func() ([]*SwarmHandoffRecord, error) { return ListHandoffs(s.dir, s.room) })
}

func (s *HandoffStore) ListUnresolvedQuestions() ([]HandoffQuestion, error) {
	return withStoreLock(s, func() ([]HandoffQuestion, error) { return ListUnresolvedQuestions(s.dir, s.room) })
}

func (s *HandoffStore) ListWeavingFollowUps() ([]SwarmFollowUpView, error) {
	return withStoreLock(s, func() ([]SwarmFollowUpView, error) {
		return ListFollowUpsByClass(s.dir, s.room, HandoffFollowUpClassParkWeaving)
	})
}

func (s *HandoffStore) ListImmediateFollowUps() ([]SwarmFollowUpView, error) {
	return withStoreLock(s, func() ([]SwarmFollowUpView, error) {
		return ListFollowUpsByClass(s.dir, s.room, HandoffFollowUpClassImmediateChain)
	})
}

func (s *HandoffStore) AnswerQuestion(req AnswerHandoffQuestionRequest) (*AnswerHandoffQuestionResult, error) {
	return withStoreLock(s, func() (*AnswerHandoffQuestionResult, error) { return AnswerHandoffQuestion(s.dir, s.room, req) })
}

func (s *HandoffStore) MarkFollowUpChained(req MarkFollowUpChainedRequest) (*SwarmHandoffRecord, error) {
	return withStoreLock(s, func() (*SwarmHandoffRecord, error) { return MarkFollowUpChained(s.dir, s.room, req) })
}

// ComputeQuestionDedupKey computes a stable deterministic dedup key for a human
// question. When attentionEventID is set, it binds (swarmID, attentionEventID);
// otherwise it hashes the normalized prompt and options.
func ComputeQuestionDedupKey(swarmID, attentionEventID, taskName, prompt string, options []string) string {
	sid := strings.TrimSpace(swarmID)
	evID := strings.TrimSpace(attentionEventID)
	normTask := strings.ToLower(strings.TrimSpace(taskName))
	normPrompt := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(prompt))), " ")
	normOpts := make([]string, 0, len(options))
	for _, o := range options {
		if t := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(o))), " "); t != "" {
			normOpts = append(normOpts, t)
		}
	}
	slices.Sort(normOpts)
	payload, _ := json.Marshal([]any{"qdk-v1", sid, evID, normTask, normPrompt, normOpts})
	sum := sha256.Sum256(payload)
	return "qdk-" + hex.EncodeToString(sum[:16])
}

// ComputeQuestionRevision computes a deterministic revision tag for a question
// state so concurrent stale answers fail closed.
func ComputeQuestionRevision(recordRev uint64, q HandoffQuestion) string {
	clean := q
	clean.Revision = ""
	clean.UpdatedAt = time.Time{}
	raw, _ := json.Marshal(clean)
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("r%d.%s", recordRev, hex.EncodeToString(sum[:12]))
}

// EvalFollowUpRepos checks repository cleanliness for targetRepos against repos,
// failing closed on missing or unchecked receipts. When targetRepos contains no
// non-empty entries, all repos are checked (and an empty repos slice counts as unknown).
func EvalFollowUpRepos(targetRepos []string, repos []RepoReceipt) (dirty, failed, unknown int, firstBadRepo string) {
	repoMap := make(map[string]RepoReceipt, len(repos))
	for _, r := range repos {
		name := strings.TrimSpace(r.Repo)
		if name == "" {
			continue
		}
		if prev, ok := repoMap[name]; ok {
			r.Dirty = r.Dirty || prev.Dirty
			if r.Dirty {
				r.DirtyUnchecked = false
			} else {
				r.DirtyUnchecked = r.DirtyUnchecked && prev.DirtyUnchecked
			}
			if strings.EqualFold(strings.TrimSpace(prev.TestStatus), "failed") {
				r.TestStatus = prev.TestStatus
			}
		}
		repoMap[name] = r
	}
	targets := make([]string, 0, len(targetRepos))
	for _, t := range targetRepos {
		if name := strings.TrimSpace(t); name != "" {
			targets = append(targets, name)
		}
	}
	if len(targets) == 0 {
		if len(repoMap) == 0 {
			return 0, 0, 1, ""
		}
		targets = slices.Sorted(maps.Keys(repoMap))
	}
	var firstUnknown string
	for _, name := range targets {
		r, ok := repoMap[name]
		if !ok {
			unknown++
			if firstUnknown == "" {
				firstUnknown = name
			}
			continue
		}
		isFailed := strings.EqualFold(strings.TrimSpace(r.TestStatus), "failed")
		if r.Dirty || isFailed {
			if r.Dirty {
				dirty++
			}
			if isFailed {
				failed++
			}
			if firstBadRepo == "" {
				firstBadRepo = name
			}
			continue
		}
		if r.DirtyUnchecked {
			unknown++
			if firstUnknown == "" {
				firstUnknown = name
			}
		}
	}
	if firstBadRepo == "" {
		firstBadRepo = firstUnknown
	}
	return dirty, failed, unknown, firstBadRepo
}

// DefaultClassifyFollowUp classifies a follow-up deterministically using pure
// Go rules mirroring the compiled Fari 5 handoff policy. Callers in internal/swarm
// pass the compiled Fari 5 classifier explicitly.
func DefaultClassifyFollowUp(fu HandoffFollowUp, questions []HandoffQuestion, repos []RepoReceipt) HandoffFollowUp {
	out := fu
	set := func(cls, st, reason string) HandoffFollowUp {
		out.Classification, out.Status, out.ClassificationReason = cls, st, reason
		return out
	}
	switch out.Status {
	case HandoffFollowUpStatusCompleted:
		return set(HandoffFollowUpClassCompleted, HandoffFollowUpStatusCompleted, "follow-up already completed")
	case HandoffFollowUpStatusCancelled:
		return set(HandoffFollowUpClassCompleted, HandoffFollowUpStatusCancelled, "follow-up cancelled")
	}
	if strings.TrimSpace(out.ChainedSwarmID) != "" || out.Status == HandoffFollowUpStatusChained {
		return set(HandoffFollowUpClassImmediateChain, HandoffFollowUpStatusChained, "follow-up already chained to successor swarm")
	}
	if strings.TrimSpace(out.FollowUpID) == "" || strings.TrimSpace(out.GoalPurpose) == "" {
		return set(HandoffFollowUpClassBlockedInvalid, HandoffFollowUpStatusParked, "follow-up missing follow_up_id or goal_purpose")
	}
	for _, p := range out.OwnedPaths {
		if trimmed := strings.TrimSpace(p); trimmed == "" || hasPathTraversal(trimmed) {
			return set(HandoffFollowUpClassBlockedInvalid, HandoffFollowUpStatusParked, "follow-up contains invalid owned_path")
		}
	}
	qByID := make(map[string]HandoffQuestion, len(questions)*2)
	for _, q := range questions {
		if q.QuestionID != "" {
			qByID[q.QuestionID] = q
		}
		if q.DedupKey != "" {
			qByID[q.DedupKey] = q
		}
	}
	var unresolvedDeps, missingDeps int
	for _, dep := range out.DependsOnQuestions {
		key := strings.TrimSpace(dep)
		if key == "" {
			continue
		}
		q, ok := qByID[key]
		if !ok {
			missingDeps++
			continue
		}
		if q.Status != HandoffQuestionAnswered && q.Status != HandoffQuestionDismissed {
			unresolvedDeps++
		}
	}
	if unresolvedDeps > 0 || missingDeps > 0 {
		if missingDeps > 0 {
			return set(HandoffFollowUpClassParkWeaving, HandoffFollowUpStatusParked,
				fmt.Sprintf("parked in weaving ledger: %d unresolved and %d unknown dependency question(s)", unresolvedDeps, missingDeps))
		}
		return set(HandoffFollowUpClassParkWeaving, HandoffFollowUpStatusParked,
			fmt.Sprintf("parked in weaving ledger: waiting on %d unresolved dependency question(s)", unresolvedDeps))
	}
	if out.RequiresCleanRepos {
		dirty, failed, unknown, badRepo := EvalFollowUpRepos(out.TargetRepos, repos)
		if dirty > 0 || failed > 0 {
			return set(HandoffFollowUpClassParkWeaving, HandoffFollowUpStatusParked,
				fmt.Sprintf("parked in weaving ledger: target repo %q dirty or failed tests", badRepo))
		}
		if unknown > 0 {
			if badRepo != "" {
				return set(HandoffFollowUpClassParkWeaving, HandoffFollowUpStatusParked,
					fmt.Sprintf("parked in weaving ledger: target repo %q clean state unknown", badRepo))
			}
			return set(HandoffFollowUpClassParkWeaving, HandoffFollowUpStatusParked,
				"parked in weaving ledger: target repo clean state unknown")
		}
	}
	if !out.AutoChain {
		return set(HandoffFollowUpClassParkWeaving, HandoffFollowUpStatusParked, "parked in weaving ledger: auto_chain=false")
	}
	return set(HandoffFollowUpClassImmediateChain, HandoffFollowUpStatusReadyToChain,
		"question-independent follow-up ready for immediate successor chaining")
}

func hasPathTraversal(p string) bool {
	if strings.HasPrefix(p, "/") || strings.ContainsRune(p, '\x00') {
		return true
	}
	cleaned := path.Clean(strings.ReplaceAll(p, "\\", "/"))
	return strings.HasPrefix(cleaned, "/") || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../")
}

func loadCurrentIndex(dir, room string) (*os.Root, string, *HandoffLedgerIndex, error) {
	if strings.TrimSpace(dir) == "" || !roomName.MatchString(room) {
		return nil, "", nil, ErrHandoffInvalid
	}
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, "", nil, nil
	}
	if err != nil {
		return nil, "", nil, err
	}
	ver, err := current(root, room)
	if err != nil {
		_ = root.Close()
		return nil, "", nil, fmt.Errorf("%w: %v", ErrHandoffCorrupt, err)
	}
	if ver == "" {
		return root, "", nil, nil
	}
	idx, err := OpenHandoffIndex(root.FS(), room, ver)
	if err != nil {
		_ = root.Close()
		return nil, "", nil, err
	}
	return root, ver, idx, nil
}

// HasPublishHandoffRequest reports whether requestID was already committed for swarmID.
func HasPublishHandoffRequest(dir, room, swarmID, requestID string) (bool, error) {
	sid := strings.TrimSpace(swarmID)
	reqKey := publishRequestDigest(sid, requestID)
	if sid == "" || reqKey == "" {
		return false, nil
	}
	root, _, idx, err := loadCurrentIndex(dir, room)
	if err != nil {
		return false, err
	}
	if root == nil {
		return false, nil
	}
	defer root.Close()
	if idx == nil || idx.AppliedRequests == nil {
		return false, nil
	}
	_, ok := idx.AppliedRequests[reqKey]
	return ok, nil
}

// CurrentHandoffIndex returns the current index version and decoded index for room,
// or ("", nil, nil) if the room has not been initialized yet.
func CurrentHandoffIndex(dir, room string) (string, *HandoffLedgerIndex, error) {
	root, ver, idx, err := loadCurrentIndex(dir, room)
	if err != nil || root == nil {
		return "", nil, err
	}
	_ = root.Close()
	return ver, idx, nil
}

// OpenHandoffIndex reads and SHA-256 verifies a pinned HandoffLedgerIndex version.
func OpenHandoffIndex(root fs.FS, room, version string) (*HandoffLedgerIndex, error) {
	if !roomName.MatchString(room) || !digest.MatchString(version) {
		return nil, ErrHandoffInvalid
	}
	raw, err := readVerifiedJSONFile(root, room+"/"+version+".json", version, maxHandoffIndexBytes)
	if err != nil {
		return nil, err
	}
	var idx HandoffLedgerIndex
	if err := unmarshalCanonical(raw, &idx); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHandoffCorrupt, err)
	}
	if idx.Schema != HandoffLedgerSchema || idx.Room != room || idx.Revision < 1 || idx.Swarms == nil {
		return nil, ErrHandoffCorrupt
	}
	if idx.Previous != nil && !digest.MatchString(*idx.Previous) {
		return nil, ErrHandoffCorrupt
	}
	return &idx, nil
}

// OpenHandoffRecord reads and SHA-256 verifies a pinned SwarmHandoffRecord version.
func OpenHandoffRecord(root fs.FS, room, version string) (*SwarmHandoffRecord, error) {
	if !roomName.MatchString(room) || !digest.MatchString(version) {
		return nil, ErrHandoffInvalid
	}
	raw, err := readVerifiedJSONFile(root, room+"/"+version+".json", version, maxHandoffRecordBytes)
	if err != nil {
		return nil, err
	}
	var rec SwarmHandoffRecord
	if err := unmarshalCanonical(raw, &rec); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHandoffCorrupt, err)
	}
	if rec.Schema != HandoffRecordSchema || strings.TrimSpace(rec.SwarmID) == "" || rec.Revision < 1 {
		return nil, ErrHandoffCorrupt
	}
	if rec.PreviousSHA256 != nil && !digest.MatchString(*rec.PreviousSHA256) {
		return nil, ErrHandoffCorrupt
	}
	rec.RecordSHA256 = version
	return &rec, nil
}

// LoadSwarmHandoff loads and SHA-256 verifies the latest SwarmHandoffRecord for swarmID.
func LoadSwarmHandoff(dir, room, swarmID string) (*SwarmHandoffRecord, error) {
	if strings.TrimSpace(swarmID) == "" {
		return nil, ErrHandoffInvalid
	}
	root, _, idx, err := loadCurrentIndex(dir, room)
	if err != nil {
		return nil, err
	}
	if root == nil {
		return nil, ErrHandoffNotFound
	}
	defer root.Close()
	if idx == nil {
		return nil, ErrHandoffNotFound
	}
	ref, ok := idx.Swarms[strings.TrimSpace(swarmID)]
	if !ok {
		return nil, ErrHandoffNotFound
	}
	return OpenHandoffRecord(root.FS(), room, ref.RecordVersion)
}

// ListHandoffs returns all SHA-256 verified SwarmHandoffRecords in room, sorted by SwarmID.
func ListHandoffs(dir, room string) ([]*SwarmHandoffRecord, error) {
	root, _, idx, err := loadCurrentIndex(dir, room)
	if err != nil {
		return nil, err
	}
	if root == nil {
		return nil, nil
	}
	defer root.Close()
	if idx == nil {
		return nil, nil
	}
	ids := slices.Sorted(maps.Keys(idx.Swarms))
	out := make([]*SwarmHandoffRecord, 0, len(ids))
	for _, sid := range ids {
		ref := idx.Swarms[sid]
		rec, err := OpenHandoffRecord(root.FS(), room, ref.RecordVersion)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

// ListUnresolvedQuestions returns deduplicated unresolved human questions across
// all handoff records in room.
func ListUnresolvedQuestions(dir, room string) ([]HandoffQuestion, error) {
	recs, err := ListHandoffs(dir, room)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]int)
	var out []HandoffQuestion
	for _, rec := range recs {
		for _, q := range rec.UnresolvedQuestions {
			if q.Status != HandoffQuestionUnresolved {
				continue
			}
			key := q.DedupKey
			if key == "" {
				key = q.SwarmID + ":" + q.QuestionID
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = len(out)
			out = append(out, CloneHandoffQuestion(q))
		}
	}
	return out, nil
}

// ListFollowUpsByClass returns follow-ups matching classification across all
// swarms in room. For HandoffFollowUpClassImmediateChain, only ready_to_chain
// follow-ups are returned (excluding chained, completed, and cancelled items).
// For HandoffFollowUpClassParkWeaving, only parked follow-ups are returned.
func ListFollowUpsByClass(dir, room, classification string) ([]SwarmFollowUpView, error) {
	recs, err := ListHandoffs(dir, room)
	if err != nil {
		return nil, err
	}
	var out []SwarmFollowUpView
	for _, rec := range recs {
		for _, fu := range rec.FollowUps {
			if classification != "" && fu.Classification != classification {
				continue
			}
			if classification == HandoffFollowUpClassImmediateChain && fu.Status != HandoffFollowUpStatusReadyToChain {
				continue
			}
			if classification == HandoffFollowUpClassParkWeaving && fu.Status != HandoffFollowUpStatusParked {
				continue
			}
			out = append(out, SwarmFollowUpView{
				SwarmID:       rec.SwarmID,
				Title:         rec.Title,
				RecordVersion: rec.RecordSHA256,
				Revision:      rec.Revision,
				FollowUp:      CloneHandoffFollowUp(fu),
			})
		}
	}
	return out, nil
}

// PublishHandoff durably writes a content-addressed SwarmHandoffRecord into room
// under the .publishing directory lock, classifying all follow-ups and enforcing
// revision guards.
func PublishHandoff(dir, room string, opts PublishHandoffOptions, rec SwarmHandoffRecord) (*SwarmHandoffRecord, error) {
	if strings.TrimSpace(dir) == "" || !roomName.MatchString(room) || strings.TrimSpace(rec.SwarmID) == "" {
		return nil, ErrHandoffInvalid
	}
	now := opts.Now.UTC().Round(0)
	if now.IsZero() {
		now = time.Now().UTC().Round(0)
	}
	classifier := opts.ClassifyFollowUp
	if classifier == nil {
		classifier = DefaultClassifyFollowUp
	}

	root, lock, curVer, curIdx, err := openRoomForPublish(dir, room)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Remove(lock)
		_ = root.Close()
	}()

	idx := initNextIndex(room, curVer, curIdx, now)
	sid := strings.TrimSpace(rec.SwarmID)
	reqKey := publishRequestDigest(sid, opts.RequestID)
	payloadDigest := publishPayloadDigest(rec)
	if reqKey != "" && idx.AppliedRequests != nil {
		if prevSig, ok := idx.AppliedRequests[reqKey]; ok {
			var receipt appliedPublishReceipt
			if strings.HasPrefix(prevSig, "{") {
				if uErr := json.Unmarshal([]byte(prevSig), &receipt); uErr != nil {
					return nil, ErrHandoffCorrupt
				}
			} else {
				receipt.Ver = prevSig
			}
			existing, oErr := OpenHandoffRecord(root.FS(), room, receipt.Ver)
			if oErr == nil {
				matches := (receipt.Payload != "" && receipt.Payload == payloadDigest) ||
					(receipt.Payload == "" && existingMatchesRequest(existing, rec))
				if matches {
					if curRef, curOK := idx.Swarms[sid]; curOK && curRef.RecordVersion != receipt.Ver {
						if latest, lErr := OpenHandoffRecord(root.FS(), room, curRef.RecordVersion); lErr == nil {
							return latest, nil
						}
					}
					return existing, nil
				}
			}
			return nil, ErrHandoffRevisionConflict
		}
	}

	var prevRec *SwarmHandoffRecord
	if ref, exists := idx.Swarms[sid]; exists {
		prevRec, err = OpenHandoffRecord(root.FS(), room, ref.RecordVersion)
		if err != nil {
			return nil, err
		}
		if opts.ExpectedNew {
			return nil, ErrHandoffRevisionConflict
		}
		if opts.IdempotentIfExists && opts.ExpectedRecordRevision == 0 && opts.ExpectedRecordSHA256 == "" {
			if existingMatchesPublishPayload(prevRec, rec, classifier) {
				return prevRec, nil
			}
			return nil, ErrHandoffRevisionConflict
		}
		if opts.ExpectedRecordRevision > 0 && prevRec.Revision != opts.ExpectedRecordRevision {
			return nil, ErrHandoffRevisionConflict
		}
		if opts.ExpectedRecordSHA256 != "" && prevRec.RecordSHA256 != opts.ExpectedRecordSHA256 {
			return nil, ErrHandoffRevisionConflict
		}
	} else {
		if opts.ExpectedRecordRevision > 0 || opts.ExpectedRecordSHA256 != "" {
			return nil, ErrHandoffRevisionConflict
		}
	}

	normRec, err := normalizeAndClassifyRecord(rec, prevRec, classifier, now)
	if err != nil {
		return nil, err
	}
	recVer, recRaw, err := encodeHandoffRecord(normRec)
	if err != nil {
		return nil, err
	}
	if reqKey != "" {
		rawReceipt, mErr := json.Marshal(appliedPublishReceipt{Ver: recVer, Payload: payloadDigest})
		if mErr != nil {
			return nil, mErr
		}
		recordAppliedRequest(idx, reqKey, string(rawReceipt))
	}
	idx.Swarms[sid] = buildSwarmRef(normRec, recVer, now)
	idxVer, idxRaw, err := encodeHandoffIndex(idx)
	if err != nil {
		return nil, err
	}
	if err := commitRoomFiles(root, room, lock, recVer, recRaw, idxVer, idxRaw); err != nil {
		return nil, err
	}
	normRec.RecordSHA256 = recVer
	return &normRec, nil
}

type appliedAnswerReceipt struct {
	Decision string   `json:"d"`
	Swarms   []string `json:"s"`
}

func validateAnswerSelector(sidFilter, qIDFilter, dedupFilter string, matchAll bool) error {
	switch {
	case qIDFilter == "" && dedupFilter == "":
		return fmt.Errorf("%w: question_id or dedup_key is required", ErrHandoffInvalid)
	case matchAll && dedupFilter == "":
		return fmt.Errorf("%w: dedup_key is required when match_all_by_dedup_key is set", ErrHandoffInvalid)
	case qIDFilter != "" && sidFilter == "":
		return fmt.Errorf("%w: swarm_id is required when matching by question_id", ErrHandoffInvalid)
	case sidFilter == "" && !matchAll:
		return fmt.Errorf("%w: swarm_id is required unless match_all_by_dedup_key is set", ErrHandoffInvalid)
	}
	return nil
}

func matchesAnswerSelector(recordSwarmID string, q HandoffQuestion, sidFilter, qIDFilter, dedupFilter string, matchAll bool) bool {
	qSID := strings.TrimSpace(q.SwarmID)
	if qSID == "" {
		qSID = recordSwarmID
	}
	if sidFilter != "" && recordSwarmID == sidFilter && qSID == sidFilter {
		if qIDFilter != "" && q.QuestionID != qIDFilter {
			return false
		}
		return dedupFilter == "" || q.DedupKey == dedupFilter
	}
	return matchAll && dedupFilter != "" && q.DedupKey == dedupFilter
}

// AnswerHandoffQuestion resolves an unresolved human question with strict
// revision guards and idempotency, then re-classifies dependent follow-ups.
func AnswerHandoffQuestion(dir, room string, req AnswerHandoffQuestionRequest) (*AnswerHandoffQuestionResult, error) {
	if strings.TrimSpace(dir) == "" || !roomName.MatchString(room) {
		return nil, ErrHandoffInvalid
	}
	sidFilter := strings.TrimSpace(req.SwarmID)
	qIDFilter := strings.TrimSpace(req.QuestionID)
	dedupFilter := strings.TrimSpace(req.DedupKey)
	if err := validateAnswerSelector(sidFilter, qIDFilter, dedupFilter, req.MatchAllByDedupKey); err != nil {
		return nil, err
	}
	targetStatus := strings.TrimSpace(req.Status)
	if targetStatus == "" {
		targetStatus = HandoffQuestionAnswered
	}
	if targetStatus != HandoffQuestionAnswered && targetStatus != HandoffQuestionDismissed {
		return nil, fmt.Errorf("%w: unsupported target question status %q", ErrHandoffInvalid, targetStatus)
	}
	if targetStatus == HandoffQuestionAnswered && strings.TrimSpace(req.Answer) == "" && len(req.Answers) == 0 {
		return nil, fmt.Errorf("%w: answer or answers required", ErrHandoffInvalid)
	}
	if targetStatus == HandoffQuestionDismissed && len(req.Answers) > 0 {
		return nil, fmt.Errorf("%w: structured answers not allowed when dismissing", ErrHandoffInvalid)
	}
	checkRev := req.CheckRevision
	if checkRev == nil {
		checkRev = defaultCheckQuestionRevision
	}
	reqIDPresent := strings.TrimSpace(req.RequestID) != ""
	if !req.TrustedBypassRevision && (!reqIDPresent || strings.TrimSpace(req.ExpectedQuestionRev) == "") {
		return nil, fmt.Errorf("%w: expected_question_rev and request_id required", ErrHandoffRevisionConflict)
	}
	now := utcNowOr(req.Now)
	classifier := req.ClassifyFollowUp
	if classifier == nil {
		classifier = DefaultClassifyFollowUp
	}

	root, lock, curVer, curIdx, err := openRoomForPublish(dir, room)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Remove(lock)
		_ = root.Close()
	}()
	if curIdx == nil {
		return nil, ErrHandoffNotFound
	}

	idx := initNextIndex(room, curVer, curIdx, now)
	reqKey := answerRequestDigest(req)
	decisionDigest := hashAny(struct {
		SwarmID    string                  `json:"swarm_id"`
		QuestionID string                  `json:"question_id"`
		DedupKey   string                  `json:"dedup_key"`
		MatchAll   bool                    `json:"match_all"`
		Status     string                  `json:"status"`
		Answer     string                  `json:"answer"`
		Answers    []HandoffQuestionAnswer `json:"answers"`
	}{sidFilter, qIDFilter, dedupFilter, req.MatchAllByDedupKey, targetStatus, strings.TrimSpace(req.Answer), req.Answers})

	if reqKey != "" && idx.AppliedRequests != nil {
		if prevSig, ok := idx.AppliedRequests[reqKey]; ok {
			var receipt appliedAnswerReceipt
			if strings.HasPrefix(prevSig, "{") {
				if uErr := json.Unmarshal([]byte(prevSig), &receipt); uErr != nil {
					return nil, ErrHandoffCorrupt
				}
			} else {
				receipt.Decision = prevSig
			}
			if receipt.Decision != decisionDigest {
				return nil, ErrHandoffRevisionConflict
			}
			replayed, rErr := loadRecordsByIDs(root.FS(), room, idx, receipt.Swarms)
			if rErr != nil {
				return nil, rErr
			}
			return &AnswerHandoffQuestionResult{IndexVersion: curVer, IdempotentReplay: true, UpdatedRecords: replayed}, nil
		}
	}

	if sidFilter != "" {
		if _, ok := idx.Swarms[sidFilter]; !ok {
			return nil, ErrHandoffNotFound
		}
	}
	targetSwarms := slices.Sorted(maps.Keys(idx.Swarms))
	if sidFilter != "" && !req.MatchAllByDedupKey {
		targetSwarms = []string{sidFilter}
	}

	type pendingWrite struct {
		sid    string
		rec    SwarmHandoffRecord
		recVer string
		recRaw []byte
	}
	var writes []pendingWrite
	var unblocked []SwarmFollowUpView
	matchedAny := false
	matchedPrimary := sidFilter == ""

	for _, sid := range targetSwarms {
		rec, oErr := OpenHandoffRecord(root.FS(), room, idx.Swarms[sid].RecordVersion)
		if oErr != nil {
			return nil, oErr
		}
		if req.ExpectedRecordRevision > 0 && sid == sidFilter && rec.Revision != req.ExpectedRecordRevision {
			return nil, ErrHandoffRevisionConflict
		}
		updated := cloneSwarmHandoffRecord(*rec)
		changed := false
		for i := range updated.UnresolvedQuestions {
			q := &updated.UnresolvedQuestions[i]
			if !matchesAnswerSelector(sid, *q, sidFilter, qIDFilter, dedupFilter, req.MatchAllByDedupKey) {
				continue
			}
			matchedAny = true
			if sid == sidFilter {
				matchedPrimary = true
			}
			allowed, _, conflict := checkRev(q.Status, q.Revision, req.ExpectedQuestionRev, reqIDPresent, false, false, req.TrustedBypassRevision)
			if conflict || !allowed {
				return nil, ErrHandoffRevisionConflict
			}
			if err := applyQuestionAnswer(q, targetStatus, req, now, updated.Revision+1); err != nil {
				return nil, err
			}
			changed = true
		}
		for _, q := range updated.ResolvedQuestions {
			if matchesAnswerSelector(sid, q, sidFilter, qIDFilter, dedupFilter, req.MatchAllByDedupKey) {
				matchedAny = true
				return nil, ErrHandoffRevisionConflict
			}
		}
		if !changed {
			continue
		}

		prevStatus := make(map[string]string, len(updated.FollowUps))
		for _, fu := range updated.FollowUps {
			prevStatus[fu.FollowUpID] = fu.Status
		}
		prevVer := rec.RecordSHA256
		updated.PreviousSHA256 = &prevVer
		updated.Revision = rec.Revision + 1
		updated.RecordedAt = now
		allQuestions := updated.AllQuestions()
		for i := range updated.FollowUps {
			updated.FollowUps[i] = classifier(updated.FollowUps[i], allQuestions, updated.RepoReceipts)
		}
		recVer, recRaw, eErr := encodeHandoffRecord(updated)
		if eErr != nil {
			return nil, eErr
		}
		updated.RecordSHA256 = recVer
		for _, fu := range updated.FollowUps {
			if prevStatus[fu.FollowUpID] != HandoffFollowUpStatusReadyToChain &&
				fu.Classification == HandoffFollowUpClassImmediateChain &&
				fu.Status == HandoffFollowUpStatusReadyToChain {
				unblocked = append(unblocked, SwarmFollowUpView{
					SwarmID: updated.SwarmID, Title: updated.Title,
					RecordVersion: recVer, Revision: updated.Revision,
					FollowUp: CloneHandoffFollowUp(fu),
				})
			}
		}
		writes = append(writes, pendingWrite{sid: sid, rec: updated, recVer: recVer, recRaw: recRaw})
	}

	if !matchedAny || !matchedPrimary {
		return nil, ErrHandoffNotFound
	}
	affected := make([]string, 0, len(writes))
	for _, w := range writes {
		affected = append(affected, w.sid)
		idx.Swarms[w.sid] = buildSwarmRef(w.rec, w.recVer, now)
	}
	if reqKey != "" {
		rawReceipt, mErr := json.Marshal(appliedAnswerReceipt{Decision: decisionDigest, Swarms: affected})
		if mErr != nil {
			return nil, mErr
		}
		recordAppliedRequest(idx, reqKey, string(rawReceipt))
	}
	idxVer, idxRaw, err := encodeHandoffIndex(idx)
	if err != nil {
		return nil, err
	}
	for _, w := range writes {
		if err := replace(root, lock+"/next", room+"/"+w.recVer+".json", w.recRaw); err != nil {
			return nil, err
		}
	}
	if err := replace(root, lock+"/next", room+"/"+idxVer+".json", idxRaw); err != nil {
		return nil, err
	}
	if err := replace(root, lock+"/next", room+"/current", []byte(idxVer)); err != nil {
		return nil, err
	}
	resRecords := make([]*SwarmHandoffRecord, len(writes))
	for i := range writes {
		cp := writes[i].rec
		resRecords[i] = &cp
	}
	return &AnswerHandoffQuestionResult{IndexVersion: idxVer, UpdatedRecords: resRecords, UnblockedFollowUp: unblocked}, nil
}

// MarkFollowUpChained atomically updates a follow-up's ChainedSwarmID and Status
// with revision-guarded CAS and synchronized classification/index counts.
func MarkFollowUpChained(dir, room string, req MarkFollowUpChainedRequest) (*SwarmHandoffRecord, error) {
	sid := strings.TrimSpace(req.SwarmID)
	fuID := strings.TrimSpace(req.FollowUpID)
	if strings.TrimSpace(dir) == "" || !roomName.MatchString(room) || sid == "" || fuID == "" {
		return nil, ErrHandoffInvalid
	}
	nextStatus := strings.TrimSpace(req.Status)
	if nextStatus == "" {
		nextStatus = HandoffFollowUpStatusChained
	}
	switch nextStatus {
	case HandoffFollowUpStatusChained, HandoffFollowUpStatusCompleted, HandoffFollowUpStatusCancelled:
	default:
		return nil, fmt.Errorf("%w: unsupported target follow-up status %q", ErrHandoffInvalid, nextStatus)
	}
	cid := strings.TrimSpace(req.ChainedSwarmID)
	if nextStatus == HandoffFollowUpStatusChained && cid == "" {
		return nil, fmt.Errorf("%w: chained_swarm_id required", ErrHandoffInvalid)
	}
	now := utcNowOr(req.Now)

	root, lock, curVer, curIdx, err := openRoomForPublish(dir, room)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Remove(lock)
		_ = root.Close()
	}()
	if curIdx == nil {
		return nil, ErrHandoffNotFound
	}
	ref, ok := curIdx.Swarms[sid]
	if !ok {
		return nil, ErrHandoffNotFound
	}
	rec, err := OpenHandoffRecord(root.FS(), room, ref.RecordVersion)
	if err != nil {
		return nil, err
	}
	idx := initNextIndex(room, curVer, curIdx, now)
	var reqKey string
	if trimmedReq := strings.TrimSpace(req.RequestID); trimmedReq != "" {
		reqKey = hashAny("chain", sid, fuID, trimmedReq)
	}
	sig := hashAny(cid, nextStatus)
	if reqKey != "" && idx.AppliedRequests != nil {
		if prevSig, exists := idx.AppliedRequests[reqKey]; exists {
			if prevSig == sig {
				return rec, nil
			}
			return nil, ErrHandoffRevisionConflict
		}
	}
	if req.ExpectedRecordRevision > 0 && rec.Revision != req.ExpectedRecordRevision {
		return nil, ErrHandoffRevisionConflict
	}

	updated := cloneSwarmHandoffRecord(*rec)
	found := false
	for i := range updated.FollowUps {
		fu := &updated.FollowUps[i]
		if fu.FollowUpID != fuID {
			continue
		}
		found = true
		if req.ExpectedFollowUpStatus != "" && fu.Status != req.ExpectedFollowUpStatus {
			return nil, ErrHandoffRevisionConflict
		}
		if fu.Status == HandoffFollowUpStatusCompleted || fu.Status == HandoffFollowUpStatusCancelled {
			return nil, ErrHandoffRevisionConflict
		}
		if fu.ChainedSwarmID != "" && cid != "" && fu.ChainedSwarmID != cid {
			return nil, ErrHandoffRevisionConflict
		}
		switch nextStatus {
		case HandoffFollowUpStatusChained:
			if fu.Status != HandoffFollowUpStatusReadyToChain || fu.Classification != HandoffFollowUpClassImmediateChain || strings.TrimSpace(fu.ChainedSwarmID) != "" {
				return nil, ErrHandoffRevisionConflict
			}
			fu.ChainedSwarmID = cid
		case HandoffFollowUpStatusCompleted:
			if fu.Classification == HandoffFollowUpClassBlockedInvalid {
				return nil, ErrHandoffRevisionConflict
			}
		}
		fu.Status = nextStatus
		*fu = DefaultClassifyFollowUp(*fu, nil, nil)
		t := now
		fu.WovenAt = &t
		break
	}
	if !found {
		return nil, ErrHandoffNotFound
	}

	prevVer := rec.RecordSHA256
	updated.PreviousSHA256 = &prevVer
	updated.Revision = rec.Revision + 1
	updated.RecordedAt = now
	recVer, recRaw, err := encodeHandoffRecord(updated)
	if err != nil {
		return nil, err
	}
	if reqKey != "" {
		recordAppliedRequest(idx, reqKey, sig)
	}
	idx.Swarms[sid] = buildSwarmRef(updated, recVer, now)
	idxVer, idxRaw, err := encodeHandoffIndex(idx)
	if err != nil {
		return nil, err
	}
	if err := commitRoomFiles(root, room, lock, recVer, recRaw, idxVer, idxRaw); err != nil {
		return nil, err
	}
	updated.RecordSHA256 = recVer
	return &updated, nil
}

func defaultCheckQuestionRevision(curStatus, curRev, expectedRev string, reqIDPresent, sameReqSameDecision, sameReqDiffDecision, trustedBypass bool) (allowed, idempotentReplay, conflict bool) {
	if sameReqSameDecision {
		return true, true, false
	}
	if sameReqDiffDecision {
		return false, false, true
	}
	if curStatus != HandoffQuestionUnresolved {
		return false, false, true
	}
	if !trustedBypass && (!reqIDPresent || expectedRev == "" || expectedRev != curRev) {
		return false, false, true
	}
	return true, false, false
}

func utcNowOr(t time.Time) time.Time {
	if u := t.UTC().Round(0); !u.IsZero() {
		return u
	}
	return time.Now().UTC().Round(0)
}

func isValidFollowUpStatus(st string) bool {
	switch st {
	case "", HandoffFollowUpStatusPending, HandoffFollowUpStatusReadyToChain, HandoffFollowUpStatusParked,
		HandoffFollowUpStatusChained, HandoffFollowUpStatusCompleted, HandoffFollowUpStatusCancelled:
		return true
	}
	return false
}

func isResolvedQuestionStatus(st string) bool {
	return st == HandoffQuestionAnswered || st == HandoffQuestionDismissed
}

func openRoomForPublish(dir, room string) (*os.Root, string, string, *HandoffLedgerIndex, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, "", "", nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, "", "", nil, err
	}
	if err := root.Mkdir(room, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		_ = root.Close()
		return nil, "", "", nil, err
	}
	if info, err := root.Lstat(room); err != nil || !info.IsDir() {
		_ = root.Close()
		return nil, "", "", nil, errors.New("memoria: invalid handoff room directory")
	}
	lock := room + "/.publishing"
	if err := root.Mkdir(lock, 0o700); err != nil {
		_ = root.Close()
		return nil, "", "", nil, fmt.Errorf("memoria: acquire publisher lock: %w", err)
	}
	curVer, err := current(root, room)
	if err != nil {
		_ = root.Remove(lock)
		_ = root.Close()
		return nil, "", "", nil, fmt.Errorf("%w: %v", ErrHandoffCorrupt, err)
	}
	if curVer == "" {
		return root, lock, "", nil, nil
	}
	curIdx, err := OpenHandoffIndex(root.FS(), room, curVer)
	if err != nil {
		_ = root.Remove(lock)
		_ = root.Close()
		return nil, "", "", nil, err
	}
	return root, lock, curVer, curIdx, nil
}

func initNextIndex(room, curVer string, curIdx *HandoffLedgerIndex, now time.Time) *HandoffLedgerIndex {
	next := &HandoffLedgerIndex{
		Schema:    HandoffLedgerSchema,
		Room:      room,
		Revision:  1,
		UpdatedAt: now.UTC().Round(0),
		Swarms:    make(map[string]HandoffSwarmRef),
	}
	if curIdx != nil {
		next.Previous = &curVer
		next.Revision = curIdx.Revision + 1
		maps.Copy(next.Swarms, curIdx.Swarms)
		if len(curIdx.AppliedRequests) > 0 {
			next.AppliedRequests = make(map[string]string, len(curIdx.AppliedRequests))
			maps.Copy(next.AppliedRequests, curIdx.AppliedRequests)
		}
	}
	return next
}

func recordAppliedRequest(idx *HandoffLedgerIndex, key, val string) {
	if idx.AppliedRequests == nil {
		idx.AppliedRequests = make(map[string]string)
	}
	if len(idx.AppliedRequests) >= maxAppliedRequests {
		// Deterministically evict oldest lexical keys to stay bounded.
		keys := slices.Sorted(maps.Keys(idx.AppliedRequests))
		for i := 0; i < len(keys) && len(idx.AppliedRequests) >= maxAppliedRequests; i++ {
			delete(idx.AppliedRequests, keys[i])
		}
	}
	idx.AppliedRequests[key] = val
}

func commitRoomFiles(root *os.Root, room, lock, recVer string, recRaw []byte, idxVer string, idxRaw []byte) error {
	for _, file := range []struct {
		name string
		data []byte
	}{
		{recVer + ".json", recRaw},
		{idxVer + ".json", idxRaw},
		{"current", []byte(idxVer)},
	} {
		if err := replace(root, lock+"/next", room+"/"+file.name, file.data); err != nil {
			return err
		}
	}
	return nil
}

func readVerifiedJSONFile(root fs.FS, name, expectedSHA string, maxBytes int64) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrHandoffNotFound
		}
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes || hash(raw) != expectedSHA {
		return nil, ErrHandoffCorrupt
	}
	return raw, nil
}

func unmarshalCanonical(raw []byte, dst any) error {
	if err := json.Unmarshal(raw, dst); err != nil {
		return err
	}
	canonical, err := json.Marshal(dst)
	if err != nil || !bytes.Equal(canonical, raw) {
		return ErrHandoffCorrupt
	}
	return nil
}

func normalizeQuestionList(swarmID string, rev uint64, raw []HandoffQuestion, resolvedOnly bool, seenDedup, seenQID map[string]bool, now time.Time) ([]HandoffQuestion, error) {
	deduped := make([]HandoffQuestion, 0, len(raw))
	localDedup := make(map[string]int, len(raw))
	for _, rawQ := range raw {
		q := CloneHandoffQuestion(rawQ)
		if q.SwarmID = strings.TrimSpace(q.SwarmID); q.SwarmID == "" {
			q.SwarmID = swarmID
		} else if q.SwarmID != swarmID {
			return nil, fmt.Errorf("%w: question swarm_id %q does not match record %q", ErrHandoffInvalid, q.SwarmID, swarmID)
		}
		if q.QuestionID = strings.TrimSpace(q.QuestionID); q.QuestionID == "" {
			return nil, fmt.Errorf("%w: question missing question_id", ErrHandoffInvalid)
		}
		q.Status = strings.TrimSpace(q.Status)
		if q.Status == "" {
			if resolvedOnly {
				q.Status = HandoffQuestionAnswered
			} else {
				q.Status = HandoffQuestionUnresolved
			}
		}
		switch q.Status {
		case HandoffQuestionAnswered, HandoffQuestionDismissed, HandoffQuestionSuperseded:
		case HandoffQuestionUnresolved:
			if resolvedOnly {
				return nil, fmt.Errorf("%w: resolved_questions cannot contain unresolved question %q", ErrHandoffInvalid, q.QuestionID)
			}
		default:
			return nil, fmt.Errorf("%w: unsupported question status %q", ErrHandoffInvalid, q.Status)
		}
		if strings.TrimSpace(q.Prompt) == "" {
			if len(q.Prompts) > 0 {
				q.Prompt = strings.TrimSpace(q.Prompts[0].Question)
			} else {
				q.Prompt = strings.TrimSpace(q.Summary)
			}
		}
		if strings.TrimSpace(q.Summary) == "" {
			q.Summary = q.Prompt
		}
		if strings.TrimSpace(q.DedupKey) == "" {
			var opts []string
			if len(q.Prompts) > 0 {
				for _, opt := range q.Prompts[0].Options {
					opts = append(opts, opt.Text)
				}
			}
			q.DedupKey = ComputeQuestionDedupKey(q.SwarmID, q.AttentionEventID, q.TaskName, q.Prompt, opts)
		}
		if rawQ.CreatedAt.IsZero() {
			q.CreatedAt = now
		} else {
			q.CreatedAt = q.CreatedAt.UTC().Round(0)
		}
		if rawQ.UpdatedAt.IsZero() {
			q.UpdatedAt = now
		} else {
			q.UpdatedAt = q.UpdatedAt.UTC().Round(0)
		}
		if q.AnsweredAt != nil {
			t := q.AnsweredAt.UTC().Round(0)
			q.AnsweredAt = &t
		}
		if strings.TrimSpace(q.Revision) == "" {
			q.Revision = ComputeQuestionRevision(rev, q)
		}
		if idx, exists := localDedup[q.DedupKey]; exists {
			if len(deduped[idx].Prompts) == 0 && len(q.Prompts) > 0 {
				deduped[idx].Prompts = q.Prompts
			}
			if !isResolvedQuestionStatus(deduped[idx].Status) && isResolvedQuestionStatus(q.Status) {
				deduped[idx].Status = q.Status
				deduped[idx].Answer = q.Answer
				deduped[idx].Answers = q.Answers
				deduped[idx].AnsweredAt = q.AnsweredAt
			}
			continue
		}
		if seenDedup[q.DedupKey] {
			return nil, fmt.Errorf("%w: duplicate dedup_key %q across question lists", ErrHandoffInvalid, q.DedupKey)
		}
		if seenQID[q.QuestionID] {
			return nil, fmt.Errorf("%w: duplicate question_id %q", ErrHandoffInvalid, q.QuestionID)
		}
		localDedup[q.DedupKey] = len(deduped)
		seenDedup[q.DedupKey] = true
		seenQID[q.QuestionID] = true
		deduped = append(deduped, q)
	}
	return deduped, nil
}

func normalizeAndClassifyRecord(rec SwarmHandoffRecord, prev *SwarmHandoffRecord, classifier FollowUpClassifier, now time.Time) (SwarmHandoffRecord, error) {
	out := cloneSwarmHandoffRecord(rec)
	out.Schema = HandoffRecordSchema
	out.SwarmID = strings.TrimSpace(out.SwarmID)
	out.RootSwarmID = strings.TrimSpace(out.RootSwarmID)
	out.ParentSwarmID = strings.TrimSpace(out.ParentSwarmID)
	out.Title = strings.TrimSpace(out.Title)
	out.GoalPurpose = strings.TrimSpace(out.GoalPurpose)
	out.FinalStatus = strings.TrimSpace(out.FinalStatus)
	out.RecordSHA256 = ""
	if !out.CreatedAt.IsZero() {
		out.CreatedAt = out.CreatedAt.UTC().Round(0)
	}
	out.RecordedAt = now.UTC().Round(0)
	if prev != nil {
		pv := prev.RecordSHA256
		out.PreviousSHA256, out.Revision = &pv, prev.Revision+1
	} else {
		out.PreviousSHA256, out.Revision = nil, 1
	}
	for i := range out.RepoReceipts {
		r := &out.RepoReceipts[i]
		if r.Repo = strings.TrimSpace(r.Repo); r.Repo == "" {
			return SwarmHandoffRecord{}, fmt.Errorf("%w: repo receipt missing repo name", ErrHandoffInvalid)
		}
		if !r.VerifiedAt.IsZero() {
			r.VerifiedAt = r.VerifiedAt.UTC().Round(0)
		}
	}
	slices.SortStableFunc(out.RepoReceipts, func(a, b RepoReceipt) int { return strings.Compare(a.Repo, b.Repo) })

	totalQ := len(out.UnresolvedQuestions) + len(out.ResolvedQuestions)
	seenDedup := make(map[string]bool, totalQ)
	seenQID := make(map[string]bool, totalQ)
	var err error
	if out.UnresolvedQuestions, err = normalizeQuestionList(out.SwarmID, out.Revision, out.UnresolvedQuestions, false, seenDedup, seenQID, now); err != nil {
		return SwarmHandoffRecord{}, err
	}
	if out.ResolvedQuestions, err = normalizeQuestionList(out.SwarmID, out.Revision, out.ResolvedQuestions, true, seenDedup, seenQID, now); err != nil {
		return SwarmHandoffRecord{}, err
	}

	allQuestions := out.AllQuestions()
	seenFU := make(map[string]bool, len(out.FollowUps))
	classified := make([]HandoffFollowUp, 0, len(out.FollowUps))
	for _, rawFU := range out.FollowUps {
		fu := CloneHandoffFollowUp(rawFU)
		fu.FollowUpID = strings.TrimSpace(fu.FollowUpID)
		fu.Status = strings.TrimSpace(fu.Status)
		if !isValidFollowUpStatus(fu.Status) {
			return SwarmHandoffRecord{}, fmt.Errorf("%w: unsupported follow-up status %q", ErrHandoffInvalid, fu.Status)
		}
		if fu.FollowUpID != "" {
			if seenFU[fu.FollowUpID] {
				return SwarmHandoffRecord{}, fmt.Errorf("%w: duplicate follow_up_id %q", ErrHandoffInvalid, fu.FollowUpID)
			}
			seenFU[fu.FollowUpID] = true
		}
		if fu.WovenAt != nil {
			t := fu.WovenAt.UTC().Round(0)
			fu.WovenAt = &t
		}
		classified = append(classified, classifier(fu, allQuestions, out.RepoReceipts))
	}
	out.FollowUps = classified
	return out, nil
}

func applyQuestionAnswer(q *HandoffQuestion, targetStatus string, req AnswerHandoffQuestionRequest, now time.Time, nextRecRev uint64) error {
	trimmedAns := strings.TrimSpace(req.Answer)
	var normAnswers []HandoffQuestionAnswer
	if targetStatus == HandoffQuestionDismissed {
		if len(req.Answers) > 0 {
			return fmt.Errorf("%w: structured answers not allowed when dismissing", ErrHandoffInvalid)
		}
	} else if len(q.Prompts) == 0 {
		if len(req.Answers) > 0 {
			return fmt.Errorf("%w: structured answers require question prompts", ErrHandoffInvalid)
		}
		if trimmedAns == "" {
			return fmt.Errorf("%w: answer required", ErrHandoffInvalid)
		}
	} else if len(req.Answers) == 0 {
		if len(q.Prompts) > 1 {
			return fmt.Errorf("%w: structured answers required for multi-prompt question", ErrHandoffInvalid)
		}
		if trimmedAns == "" {
			return fmt.Errorf("%w: answer required", ErrHandoffInvalid)
		}
		q.Prompts[0].SelectedOptionIDs = nil
		q.Prompts[0].WriteInResponse = trimmedAns
		q.Prompts[0].Skipped = false
	} else {
		seen := make(map[int]bool, len(q.Prompts))
		normAnswers = make([]HandoffQuestionAnswer, 0, len(req.Answers))
		for _, ans := range req.Answers {
			if ans.QuestionIndex < 0 || ans.QuestionIndex >= len(q.Prompts) {
				return fmt.Errorf("%w: question_index %d out of range", ErrHandoffInvalid, ans.QuestionIndex)
			}
			if seen[ans.QuestionIndex] {
				return fmt.Errorf("%w: duplicate answer for question_index %d", ErrHandoffInvalid, ans.QuestionIndex)
			}
			seen[ans.QuestionIndex] = true
			p := &q.Prompts[ans.QuestionIndex]
			if ans.Skipped {
				p.SelectedOptionIDs, p.WriteInResponse, p.Skipped = nil, "", true
				normAnswers = append(normAnswers, HandoffQuestionAnswer{QuestionIndex: ans.QuestionIndex, Skipped: true})
				continue
			}
			validOpts := make(map[string]bool, len(p.Options))
			for _, o := range p.Options {
				validOpts[o.ID] = true
			}
			dedup := make([]string, 0, len(ans.SelectedOptionIDs))
			picked := make(map[string]bool, len(ans.SelectedOptionIDs))
			for _, rawID := range ans.SelectedOptionIDs {
				id := strings.TrimSpace(rawID)
				if id == "" || picked[id] {
					continue
				}
				if !validOpts[id] {
					return fmt.Errorf("%w: unknown option %q", ErrHandoffInvalid, id)
				}
				picked[id] = true
				dedup = append(dedup, id)
			}
			if !p.IsMultiSelect && len(dedup) > 1 {
				return fmt.Errorf("%w: multiple options selected for single-select prompt", ErrHandoffInvalid)
			}
			writeIn := strings.TrimSpace(ans.WriteInResponse)
			if len(dedup) == 0 && writeIn == "" {
				return fmt.Errorf("%w: answer requires selection, write-in, or skip", ErrHandoffInvalid)
			}
			p.SelectedOptionIDs = slices.Clone(dedup)
			p.WriteInResponse = writeIn
			p.Skipped = false
			normAnswers = append(normAnswers, HandoffQuestionAnswer{
				QuestionIndex:     ans.QuestionIndex,
				SelectedOptionIDs: dedup,
				WriteInResponse:   writeIn,
			})
		}
		for i := range q.Prompts {
			if !seen[i] {
				return fmt.Errorf("%w: missing answer for question_index %d", ErrHandoffInvalid, i)
			}
		}
		slices.SortFunc(normAnswers, func(a, b HandoffQuestionAnswer) int { return a.QuestionIndex - b.QuestionIndex })
	}
	q.Status = targetStatus
	q.Answer = trimmedAns
	q.Answers = normAnswers
	q.AnsweredBy = strings.TrimSpace(req.AnsweredBy)
	q.AnswerRequestID = strings.TrimSpace(req.RequestID)
	t := now.UTC().Round(0)
	q.AnsweredAt = &t
	q.UpdatedAt = t
	q.Revision = ComputeQuestionRevision(nextRecRev, *q)
	return nil
}

func loadRecordsByIDs(root fs.FS, room string, idx *HandoffLedgerIndex, swarmIDs []string) ([]*SwarmHandoffRecord, error) {
	if len(swarmIDs) == 0 {
		return nil, ErrHandoffNotFound
	}
	out := make([]*SwarmHandoffRecord, 0, len(swarmIDs))
	for _, sid := range swarmIDs {
		ref, ok := idx.Swarms[sid]
		if !ok {
			return nil, ErrHandoffNotFound
		}
		rec, err := OpenHandoffRecord(root, room, ref.RecordVersion)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func encodeBoundedJSON(v any, maxBytes int, label string) (string, []byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", nil, err
	}
	if len(raw) > maxBytes {
		return "", nil, fmt.Errorf("%w: %s exceeds max size (%d bytes)", ErrHandoffInvalid, label, len(raw))
	}
	return hash(raw), raw, nil
}

func encodeHandoffRecord(rec SwarmHandoffRecord) (string, []byte, error) {
	rec.RecordSHA256 = ""
	return encodeBoundedJSON(rec, maxHandoffRecordBytes, "record")
}

func encodeHandoffIndex(idx *HandoffLedgerIndex) (string, []byte, error) {
	return encodeBoundedJSON(idx, maxHandoffIndexBytes, "index")
}

func buildSwarmRef(rec SwarmHandoffRecord, ver string, now time.Time) HandoffSwarmRef {
	ref := HandoffSwarmRef{
		SwarmID:       rec.SwarmID,
		Title:         rec.Title,
		FinalStatus:   rec.FinalStatus,
		RecordVersion: ver,
		Revision:      rec.Revision,
		FollowUpCount: len(rec.FollowUps),
		UpdatedAt:     now.UTC().Round(0),
	}
	for _, q := range rec.UnresolvedQuestions {
		if q.Status == HandoffQuestionUnresolved {
			ref.UnresolvedCount++
		}
	}
	for _, fu := range rec.FollowUps {
		switch {
		case fu.Status == HandoffFollowUpStatusChained:
			ref.ChainedCount++
		case fu.Classification == HandoffFollowUpClassImmediateChain && fu.Status == HandoffFollowUpStatusReadyToChain:
			ref.ImmediateCount++
		case fu.Classification == HandoffFollowUpClassParkWeaving && fu.Status == HandoffFollowUpStatusParked:
			ref.ParkedCount++
		}
	}
	return ref
}

func publishRequestDigest(scope, reqID string) string {
	trimmed := strings.TrimSpace(reqID)
	if trimmed == "" {
		return ""
	}
	return hashAny("pub", scope, trimmed)
}

func answerRequestDigest(req AnswerHandoffQuestionRequest) string {
	trimmed := strings.TrimSpace(req.RequestID)
	if trimmed == "" {
		return ""
	}
	return hashAny("ans", strings.TrimSpace(req.SwarmID), strings.TrimSpace(req.QuestionID), strings.TrimSpace(req.DedupKey), trimmed)
}

func hashAny(vals ...any) string {
	raw, _ := json.Marshal(vals)
	return hash(raw)
}

type appliedPublishReceipt struct {
	Ver     string `json:"v"`
	Payload string `json:"p"`
}

func publishPayloadDigest(rec SwarmHandoffRecord) string {
	cp := cloneSwarmHandoffRecord(rec)
	cp.Schema = HandoffRecordSchema
	cp.SwarmID = strings.TrimSpace(cp.SwarmID)
	cp.RootSwarmID = strings.TrimSpace(cp.RootSwarmID)
	cp.ParentSwarmID = strings.TrimSpace(cp.ParentSwarmID)
	cp.Title = strings.TrimSpace(cp.Title)
	cp.GoalPurpose = strings.TrimSpace(cp.GoalPurpose)
	cp.FinalStatus = strings.TrimSpace(cp.FinalStatus)
	cp.Revision = 0
	cp.PreviousSHA256 = nil
	cp.RecordSHA256 = ""
	cp.RecordedAt = time.Time{}
	if !cp.CreatedAt.IsZero() {
		cp.CreatedAt = cp.CreatedAt.UTC().Round(0)
	}
	for i := range cp.RepoReceipts {
		cp.RepoReceipts[i].Repo = strings.TrimSpace(cp.RepoReceipts[i].Repo)
		if !cp.RepoReceipts[i].VerifiedAt.IsZero() {
			cp.RepoReceipts[i].VerifiedAt = cp.RepoReceipts[i].VerifiedAt.UTC().Round(0)
		}
	}
	slices.SortStableFunc(cp.RepoReceipts, func(a, b RepoReceipt) int { return strings.Compare(a.Repo, b.Repo) })
	stripQ := func(qs []HandoffQuestion) {
		for i := range qs {
			q := &qs[i]
			if q.SwarmID = strings.TrimSpace(q.SwarmID); q.SwarmID == "" {
				q.SwarmID = cp.SwarmID
			}
			q.QuestionID = strings.TrimSpace(q.QuestionID)
			q.Revision = ""
			q.UpdatedAt = time.Time{}
			if !q.CreatedAt.IsZero() {
				q.CreatedAt = q.CreatedAt.UTC().Round(0)
			}
			if q.AnsweredAt != nil {
				t := q.AnsweredAt.UTC().Round(0)
				q.AnsweredAt = &t
			}
		}
	}
	stripQ(cp.UnresolvedQuestions)
	stripQ(cp.ResolvedQuestions)
	for i := range cp.FollowUps {
		fu := &cp.FollowUps[i]
		fu.FollowUpID = strings.TrimSpace(fu.FollowUpID)
		fu.Classification = ""
		fu.ClassificationReason = ""
		if fu.WovenAt != nil {
			t := fu.WovenAt.UTC().Round(0)
			fu.WovenAt = &t
		}
	}
	return hashAny(cp)
}

func existingMatchesPublishPayload(prevRec *SwarmHandoffRecord, incoming SwarmHandoffRecord, classifier FollowUpClassifier) bool {
	if prevRec == nil || prevRec.Revision != 1 {
		return false
	}
	norm, err := normalizeAndClassifyRecord(incoming, nil, classifier, prevRec.RecordedAt)
	if err != nil {
		return false
	}
	ver, _, err := encodeHandoffRecord(norm)
	if err != nil {
		return false
	}
	return ver == prevRec.RecordSHA256
}

func existingMatchesRequest(existing *SwarmHandoffRecord, incoming SwarmHandoffRecord) bool {
	if existing == nil {
		return false
	}
	return existing.SwarmID == strings.TrimSpace(incoming.SwarmID) &&
		existing.Title == strings.TrimSpace(incoming.Title) &&
		existing.FinalStatus == strings.TrimSpace(incoming.FinalStatus)
}

// CloneRepoReceipt returns a deep copy of r.
func CloneRepoReceipt(r RepoReceipt) RepoReceipt {
	r.OwnedPaths = slices.Clone(r.OwnedPaths)
	r.ArtifactDigests = slices.Clone(r.ArtifactDigests)
	return r
}

func cloneQuestionSlice(qs []HandoffQuestion) []HandoffQuestion {
	if qs == nil {
		return nil
	}
	cp := make([]HandoffQuestion, len(qs))
	for i, q := range qs {
		cp[i] = CloneHandoffQuestion(q)
	}
	return cp
}

func cloneSwarmHandoffRecord(rec SwarmHandoffRecord) SwarmHandoffRecord {
	cp := rec
	cp.RepoReceipts = slices.Clone(rec.RepoReceipts)
	for i, r := range cp.RepoReceipts {
		cp.RepoReceipts[i] = CloneRepoReceipt(r)
	}
	cp.UnresolvedQuestions = cloneQuestionSlice(rec.UnresolvedQuestions)
	cp.ResolvedQuestions = cloneQuestionSlice(rec.ResolvedQuestions)
	if rec.FollowUps != nil {
		cp.FollowUps = make([]HandoffFollowUp, len(rec.FollowUps))
		for i, fu := range rec.FollowUps {
			cp.FollowUps[i] = CloneHandoffFollowUp(fu)
		}
	}
	cp.ArtifactDigests = slices.Clone(rec.ArtifactDigests)
	cp.Notes = slices.Clone(rec.Notes)
	cp.Metadata = maps.Clone(rec.Metadata)
	if rec.PreviousSHA256 != nil {
		pv := *rec.PreviousSHA256
		cp.PreviousSHA256 = &pv
	}
	return cp
}

// CloneHandoffQuestion returns a deep copy of q.
func CloneHandoffQuestion(q HandoffQuestion) HandoffQuestion {
	cp := q
	if q.Prompts != nil {
		cp.Prompts = make([]HandoffQuestionPrompt, len(q.Prompts))
		for i, p := range q.Prompts {
			p.Options = slices.Clone(p.Options)
			p.SelectedOptionIDs = slices.Clone(p.SelectedOptionIDs)
			cp.Prompts[i] = p
		}
	}
	if q.Answers != nil {
		cp.Answers = make([]HandoffQuestionAnswer, len(q.Answers))
		for i, a := range q.Answers {
			a.SelectedOptionIDs = slices.Clone(a.SelectedOptionIDs)
			cp.Answers[i] = a
		}
	}
	if q.AnsweredAt != nil {
		t := *q.AnsweredAt
		cp.AnsweredAt = &t
	}
	return cp
}

// CloneHandoffFollowUp returns a deep copy of fu.
func CloneHandoffFollowUp(fu HandoffFollowUp) HandoffFollowUp {
	cp := fu
	cp.DependsOnQuestions = slices.Clone(fu.DependsOnQuestions)
	cp.TargetRepos = slices.Clone(fu.TargetRepos)
	cp.OwnedPaths = slices.Clone(fu.OwnedPaths)
	if fu.WovenAt != nil {
		t := *fu.WovenAt
		cp.WovenAt = &t
	}
	cp.Metadata = maps.Clone(fu.Metadata)
	return cp
}
