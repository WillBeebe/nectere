package swarm

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/worktree"
)

const (
	WorkspaceEventMessage       = "message"
	WorkspaceEventOverlapNotice = "overlap_notice"
	WorkspaceEventLeaseRequest  = "lease_request"
	WorkspaceEventLeaseYielded  = "lease_yielded"
	WorkspaceEventNote          = "note"

	workspaceEventCompactionBoundary = "compaction_boundary"
)

const (
	maxRemoteReposPerPeer    = 64
	maxRemoteSessionsPerPeer = 2048
	envMaxRemoteSessions     = "NECTERE_WS_MAX_REMOTE_SESSIONS"
	maxPathsPerRemoteSession = 128

	defaultRemoteSessionTTL = 90 * time.Second
	minRemoteSessionTTL     = 15 * time.Second
	maxRemoteSessionTTL     = 300 * time.Second

	defaultSoloSessionTTL   = 15 * time.Minute
	minSoloSessionTTL       = 60 * time.Second
	maxSoloSessionTTL       = 3600 * time.Second
	defaultRecentTouchTTL   = 2 * time.Hour
	maxRecentTouchesPerRoom = 4096

	overlapNoticeCooldown     = 60 * time.Second
	repoIdentityCacheTTL      = 15 * time.Second
	repoIdentityStaleTTL      = 5 * time.Minute
	dirtyPathsCacheTTL        = 1500 * time.Millisecond
	dirtyPathsStaleTTL        = 30 * time.Second
	workspaceSnapshotCacheTTL = 1500 * time.Millisecond
	workspaceSnapshotStaleTTL = 30 * time.Second
	listWorkspacesWorkers     = 8
	maxWorkspaceSeenCache     = 4096
	hookRepoIdentityTimeout = 80 * time.Millisecond
	repoIdentityTimeout     = 2 * time.Second
	workspaceSeenMaxAge     = 24 * time.Hour

	workspaceLogMaxEvents   = 4000
	workspaceLogCompactKeep = 2000
	workspaceLogMaxBytes    = 4 << 20

	maxWorkspaceHookLeaseLines = 12
	maxWorkspaceHookEventLines = 6
)

// SoftPathClaim tracks an advisory (non-blocking) soft claim or recent file edit
// recorded by a solo session or out-of-lease edit touch.
type SoftPathClaim struct {
	Path      string    `json:"path"`
	Source    string    `json:"source,omitempty"` // "claim" | "post_tool_use"
	UpdatedAt time.Time `json:"updated_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// WorkspaceSoloSession tracks a non-swarm (or out-of-lease) local conversation
// participating in a workspace room.
type WorkspaceSoloSession struct {
	SessionID      string                   `json:"session_id"`
	ConvID         string                   `json:"conv_id"`
	RootConvID     string                   `json:"root_conv_id,omitempty"`
	WSKey          string                   `json:"ws_key"`
	Label          string                   `json:"label,omitempty"`
	Goal           string                   `json:"goal,omitempty"`
	Branch         string                   `json:"branch,omitempty"`
	SoftClaims     map[string]SoftPathClaim `json:"soft_claims,omitempty"`
	JoinedExplicit bool                     `json:"joined_explicit,omitempty"`
	LastReadSeq    uint64                   `json:"last_read_seq,omitempty"`
	LastActiveAt   time.Time                `json:"last_active_at"`
	ExpiresAt      time.Time                `json:"expires_at"`
}

// RemoteWorkspaceSession is the read-only projection of a remote Comlink peer's
// active swarm or solo session matched by root-commit repo_fingerprint.
type RemoteWorkspaceSession struct {
	PeerNumber      string    `json:"peer_number"`
	PeerPrefix      string    `json:"peer_prefix"`
	PeerPubID       string    `json:"peer_pub_id,omitempty"`
	HostLabel       string    `json:"host_label,omitempty"`
	RepoFingerprint string    `json:"repo_fingerprint"`
	RootSwarmID     string    `json:"root_swarm_id,omitempty"`
	SessionID       string    `json:"session_id"`
	FullSessionID   string    `json:"full_session_id"`
	Kind            string    `json:"kind,omitempty"` // "swarm" | "solo"
	Title           string    `json:"title,omitempty"`
	Goal            string    `json:"goal,omitempty"`
	Branch          string    `json:"branch,omitempty"`
	HeadSHA         string    `json:"head_sha,omitempty"`
	WritePaths      []string  `json:"write_paths,omitempty"`
	ReadPaths       []string  `json:"read_paths,omitempty"`
	SoftPaths       []string  `json:"soft_paths,omitempty"`
	LeaseSeq        uint64    `json:"lease_seq"`
	UpdatedAt       time.Time `json:"updated_at"`
	ExpiresAt       time.Time `json:"expires_at"`
}

// RemoteWorkspaceAnnounce carries a host's full workspace session snapshot for a
// single repo_fingerprint over Comlink v2 (never including local absolute paths).
type RemoteWorkspaceAnnounce struct {
	HostLabel       string                   `json:"host_label,omitempty"`
	RepoFingerprint string                   `json:"repo_fingerprint"`
	Branch          string                   `json:"branch,omitempty"`
	HeadSHA         string                   `json:"head_sha,omitempty"`
	Sessions        []RemoteWorkspaceSession `json:"sessions"`
	Timestamp       time.Time                `json:"timestamp"`
	TTLSeconds      int                      `json:"ttl_seconds,omitempty"`
	Truncated       bool                     `json:"truncated,omitempty"`
}

// RemoteWorkspaceLeaseDelta carries an incremental monotonic lease/claim update
// for one remote session matched by repo_fingerprint.
type RemoteWorkspaceLeaseDelta struct {
	HostLabel       string    `json:"host_label,omitempty"`
	RepoFingerprint string    `json:"repo_fingerprint"`
	RootSwarmID     string    `json:"root_swarm_id,omitempty"`
	SessionID       string    `json:"session_id"`
	Kind            string    `json:"kind,omitempty"`
	Title           string    `json:"title,omitempty"`
	Goal            string    `json:"goal,omitempty"`
	Branch          string    `json:"branch,omitempty"`
	HeadSHA         string    `json:"head_sha,omitempty"`
	LeaseSeq        uint64    `json:"lease_seq"`
	WritePaths      []string  `json:"write_paths,omitempty"`
	ReadPaths       []string  `json:"read_paths,omitempty"`
	SoftPaths       []string  `json:"soft_paths,omitempty"`
	Removed         bool      `json:"removed,omitempty"`
	Timestamp       time.Time `json:"timestamp"`
}

// WorkspaceArtifactRef is an optional read-only digest pointer attached to a
// workspace note or peer handoff message.
type WorkspaceArtifactRef struct {
	SwarmID  string `json:"swarm_id"`
	TaskName string `json:"task_name"`
	Slot     string `json:"slot,omitempty"`
	SHA256   string `json:"sha256"`
}

// WorkspaceEvent is a hash-chained append-only event persisted to
// ${PLUGIN_DATA}/workspaces/<sha256(wsKey)>.jsonl.
type WorkspaceEvent struct {
	Seq             uint64                `json:"seq"`
	Timestamp       time.Time             `json:"timestamp"`
	WSKey           string                `json:"ws_key,omitempty"`
	RepoFingerprint string                `json:"repo_fingerprint,omitempty"`
	Kind            string                `json:"kind"`
	Intent          string                `json:"intent,omitempty"`
	Title           string                `json:"title,omitempty"`
	Status          string                `json:"status,omitempty"`
	SupersedesID    string                `json:"supersedes_id,omitempty"`
	ID              string                `json:"id,omitempty"`
	FromSession     string                `json:"from_session"`
	FromHost        string                `json:"from_host,omitempty"`
	FromLabel       string                `json:"from_label,omitempty"`
	ToSession       string                `json:"to_session,omitempty"`
	ToMember        string                `json:"to_member,omitempty"`
	ThreadID        string                `json:"thread_id,omitempty"`
	TTLHops         int                   `json:"ttl_hops,omitempty"`
	Silent          bool                  `json:"silent,omitempty"`
	Paths           []string              `json:"paths,omitempty"`
	Body            string                `json:"body"`
	Branch          string                `json:"branch,omitempty"`
	CommitSHA       string                `json:"commit_sha,omitempty"`
	ArtifactRef     *WorkspaceArtifactRef `json:"artifact_ref,omitempty"`
	OriginMsgID     string                `json:"origin_msg_id,omitempty"`
	OriginPubID     string                `json:"origin_pub_id,omitempty"`
	OriginSig       []byte                `json:"origin_sig,omitempty"`
	PrevSHA256      string                `json:"prev_sha256"`
	EntrySHA256     string                `json:"entry_sha256"`
}

// WorkspaceSwarmPeer summarizes an active local swarm sharing the workspace or git common dir.
type WorkspaceSwarmPeer struct {
	SwarmID          string            `json:"swarm_id"`
	RootSwarmID      string            `json:"root_swarm_id,omitempty"`
	Title            string            `json:"title"`
	Goal             string            `json:"goal,omitempty"`
	WSKey            string            `json:"ws_key"`
	Branch           string            `json:"branch,omitempty"`
	IsolatedWorktree bool              `json:"isolated_worktree,omitempty"`
	ActiveTasks      int               `json:"active_tasks"`
	ActiveMembers    int               `json:"active_members"`
	Leases           []ActivePathLease `json:"leases,omitempty"`
}

// WorkspaceDirtyFile maps a dirty working-tree path to its attributed peer owner(s).
type WorkspaceDirtyFile struct {
	Path          string     `json:"path"`
	Owners        []string   `json:"owners"`
	Scope         string     `json:"scope,omitempty"` // local_hard | local_soft | isolated_worktree | remote_host | last_touched | unattributed
	LastTouchedAt *time.Time `json:"last_touched_at,omitempty"`
}

// WorkspaceStatusRequest requests a live peer summary for a workspace.
type WorkspaceStatusRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id,omitempty"`
	RootConvID    string   `json:"root_conv_id,omitempty"`
	IncludeDirty  *bool    `json:"include_dirty,omitempty"`
}

// WorkspaceStatusReport aggregates local swarms, solo sessions, remote Comlink
// peers, active path leases, dirty-file attributions, notes, and peer blackboard entries.
type WorkspaceStatusReport struct {
	WSKey           string                   `json:"ws_key"`
	GitCommonDir    string                   `json:"git_common_dir,omitempty"`
	RepoFingerprint string                   `json:"repo_fingerprint,omitempty"`
	Branch          string                   `json:"branch,omitempty"`
	HeadSHA         string                   `json:"head_sha,omitempty"`
	Version         uint64                   `json:"version"`
	BusSeq          uint64                   `json:"bus_seq"`
	UnreadCount     int                      `json:"unread_count"`
	Swarms          []WorkspaceSwarmPeer     `json:"swarms,omitempty"`
	Solos           []WorkspaceSoloSession   `json:"solos,omitempty"`
	Remotes         []RemoteWorkspaceSession `json:"remotes,omitempty"`
	Leases          []ActivePathLease        `json:"leases,omitempty"`
	DirtyFiles      []WorkspaceDirtyFile     `json:"dirty_files,omitempty"`
	DirtyUnmerged   bool                     `json:"dirty_unmerged,omitempty"`
	Notes           []WorkspaceEvent         `json:"notes,omitempty"`
	PeerBlackboard  []BlackboardEntry        `json:"peer_blackboard,omitempty"`
	UpdatedAt       time.Time                `json:"updated_at"`
}

// WorkspaceJoinRequest registers a solo conversation on a workspace room.
type WorkspaceJoinRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id"`
	RootConvID    string   `json:"root_conv_id,omitempty"`
	Label         string   `json:"label,omitempty"`
	Goal          string   `json:"goal,omitempty"`
	Paths         []string `json:"paths,omitempty"`
	TTLSeconds    int      `json:"ttl_seconds,omitempty"`
}

// WorkspaceClaimRequest adds or refreshes advisory soft path claims for a solo session.
type WorkspaceClaimRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id"`
	RootConvID    string   `json:"root_conv_id,omitempty"`
	Label         string   `json:"label,omitempty"`
	Goal          string   `json:"goal,omitempty"`
	Paths         []string `json:"paths"`
	TTLSeconds    int      `json:"ttl_seconds,omitempty"`
}

// WorkspaceReleaseRequest drops soft path claims (all when Paths is empty) for a solo session.
type WorkspaceReleaseRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id"`
	Paths         []string `json:"paths,omitempty"`
}

// WorkspaceNoteRequest posts a durable workspace-scoped contract/hazard/interface_reservation/handoff note.
type WorkspaceNoteRequest struct {
	WSKey         string                `json:"ws_key,omitempty"`
	WorkspaceURIs []string              `json:"workspace_uris,omitempty"`
	CallerConvID  string                `json:"caller_conv_id,omitempty"`
	SwarmID       string                `json:"swarm_id,omitempty"`
	ID            string                `json:"id,omitempty"`
	Kind          string                `json:"kind,omitempty"` // contract | hazard | interface_reservation | handoff
	Title         string                `json:"title"`
	Body          string                `json:"body"`
	Status        string                `json:"status,omitempty"` // open | confirmed | superseded | resolved
	SupersedesID  string                `json:"supersedes_id,omitempty"`
	Paths         []string              `json:"paths,omitempty"`
	Branch        string                `json:"branch,omitempty"`
	CommitSHA     string                `json:"commit_sha,omitempty"`
	ArtifactRef   *WorkspaceArtifactRef `json:"artifact_ref,omitempty"`
	FromLabel     string                `json:"from_label,omitempty"`
}

// WorkspaceMessageRequest sends a peer-to-peer message across autonomous local or remote sessions.
type WorkspaceMessageRequest struct {
	WSKey         string                `json:"ws_key,omitempty"`
	WorkspaceURIs []string              `json:"workspace_uris,omitempty"`
	CallerConvID  string                `json:"caller_conv_id,omitempty"`
	RootConvID    string                `json:"root_conv_id,omitempty"`
	SwarmID       string                `json:"swarm_id,omitempty"`
	FromLabel     string                `json:"from_label,omitempty"`
	To            string                `json:"to"`
	ToMember      string                `json:"to_member,omitempty"`
	Intent        string                `json:"intent,omitempty"`
	Paths         []string              `json:"paths,omitempty"`
	Text          string                `json:"text"`
	ThreadID      string                `json:"thread_id,omitempty"`
	TTLHops       *int                  `json:"ttl_hops,omitempty"`
	Silent        bool                  `json:"silent,omitempty"`
	Wake          bool                  `json:"wake,omitempty"`
	Branch        string                `json:"branch,omitempty"`
	CommitSHA     string                `json:"commit_sha,omitempty"`
	ArtifactRef   *WorkspaceArtifactRef `json:"artifact_ref,omitempty"`
}

// WorkspaceReadRequest reads events from a workspace bus log.
type WorkspaceReadRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id,omitempty"`
	SwarmID       string   `json:"swarm_id,omitempty"`
	SinceSeq      uint64   `json:"since_seq,omitempty"`
	UnreadOnly    bool     `json:"unread_only,omitempty"`
	Kind          string   `json:"kind,omitempty"`
	Path          string   `json:"path,omitempty"`
	From          string   `json:"from,omitempty"`
	Limit         int      `json:"limit,omitempty"`
}

// WorkspaceReadResult returns matching workspace events and cursor metadata.
type WorkspaceReadResult struct {
	WSKey          string           `json:"ws_key"`
	HeadSeq        uint64           `json:"head_seq"`
	AppliedSince   uint64           `json:"applied_since"`
	NextSinceSeq   uint64           `json:"next_since_seq"`
	CursorAdvanced bool             `json:"cursor_advanced"`
	Events         []WorkspaceEvent `json:"events"`
}

// WorkspaceLeaveRequest removes a solo conversation from a workspace room.
type WorkspaceLeaveRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id"`
}

// FileEditHookRequest describes a completed file-edit tool invocation reported by PostToolUse.
type FileEditHookRequest struct {
	ConversationID     string   `json:"conversation_id"`
	RootConversationID string   `json:"root_conversation_id,omitempty"`
	WorkspacePaths     []string `json:"workspace_paths,omitempty"`
	ToolName           string   `json:"tool_name,omitempty"`
	EditedPath         string   `json:"edited_path"`
	StepIdx            int      `json:"step_idx,omitempty"`
}

// FileEditOverlap describes a single peer overlap detected for an edited path.
type FileEditOverlap struct {
	Scope      string `json:"scope"` // local_hard | local_soft | isolated_worktree | remote_host
	SessionID  string `json:"session_id"`
	SwarmID    string `json:"swarm_id,omitempty"`
	SwarmTitle string `json:"swarm_title,omitempty"`
	TaskName   string `json:"task_name,omitempty"`
	Assignee   string `json:"assignee,omitempty"`
	Label      string `json:"label,omitempty"`
	HostLabel  string `json:"host_label,omitempty"`
	Branch     string `json:"branch,omitempty"`
	Path       string `json:"path"`
	Mode       string `json:"mode,omitempty"`
	ReviewPin  bool   `json:"review_pin,omitempty"`
}

// FileEditAdvisory carries advisory-only overlap warnings for PostToolUse overwriteResult.
type FileEditAdvisory struct {
	WSKey            string            `json:"ws_key"`
	RelPath          string            `json:"rel_path"`
	OutsideOwnedPath bool              `json:"outside_owned_path,omitempty"`
	Overlaps         []FileEditOverlap `json:"overlaps,omitempty"`
	NoticePosted     bool              `json:"notice_posted,omitempty"`
	AdvisoryText     string            `json:"advisory_text,omitempty"`
}

type repoIdentityInfo struct {
	topLevel    string
	commonDir   string
	branch      string
	headSHA     string
	fingerprint string
	fetchedAt   time.Time
}

type localSwarmMeta struct {
	SwarmID     string
	RootSwarmID string
	Title       string
	Goal        string
	WSKeys      []string
}

type dirtyPathsResult struct {
	paths       []string
	hasUnmerged bool
	fetchedAt   time.Time
}

func maxRemoteSessionsLimit() int {
	if raw := strings.TrimSpace(os.Getenv(envMaxRemoteSessions)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 16 && n <= 65536 {
			return n
		}
	}
	return maxRemoteSessionsPerPeer
}

type recentPathTouch struct {
	Path      string
	Owner     string
	TouchedAt time.Time
	ExactEdit bool
}

type workspaceRoom struct {
	wsKey           string
	gitCommonDir    string
	repoFingerprint string
	branch          string
	headSHA         string
	version         uint64
	busSeq          uint64
	lastHash        string
	logLoaded       bool
	events          []WorkspaceEvent
	originMsgIDs    map[string]struct{}
	localSwarms     map[string]struct{}
	solos           map[string]*WorkspaceSoloSession // convID -> solo session
	swarmCursors    map[string]uint64                // swarmID -> lastReadSeq
	threadTTL       map[string]int                   // threadID -> remaining ttl_hops
	overlapCooldown map[string]time.Time             // callerKey|ownerKey|relPath -> expiresAt
	soloWakeLog     map[string][]time.Time           // sender->convID -> timestamps
	leaseSeqs       map[string]uint64                // sessionID -> monotonic local lease seq
	recentTouches   map[string]recentPathTouch       // canon path -> most recent edit/claim/lease attribution (2h TTL)
	lastMarkerKey   string
	updatedAt       time.Time
}

var workspaceLogTmpSeq atomic.Uint64

type workspaceStatusCacheEntry struct {
	report    *WorkspaceStatusReport
	fetchedAt time.Time
	epoch     uint64
}

type workspaceListCacheEntry struct {
	reports   []*WorkspaceStatusReport
	fetchedAt time.Time
	epoch     uint64
	hasValue  bool
}

// workspaceBus is a Manager-owned, strictly leaf-locked peer workspace coordinator.
// LOCK INVARIANT: NEVER acquire Manager.mu, liveSwarm.mu, pathLeaseIndex.mu, or run
// external git/network I/O while holding wb.mu.
type workspaceBus struct {
	pluginDataDir string
	nowFn         func() time.Time
	hostLabel     string

	mu               sync.Mutex
	rooms            map[string]*workspaceRoom                     // wsKey -> room
	swarms           map[string]localSwarmMeta                     // swarmID -> shallow metadata (title, wsKeys)
	byCommonDir      map[string]map[string]struct{}                // gitCommonDir -> set of wsKeys
	byRepoFP         map[string]map[string]struct{}                // repoFingerprint -> set of wsKeys
	remoteByFP       map[string]map[string]*RemoteWorkspaceSession // repoFP -> (peerNum|sessionID -> session)
	repoCache        map[string]repoIdentityInfo                   // wsKey -> cached RepoIdentity
	dirtyCache       map[string]dirtyPathsResult                   // wsKey -> short-TTL singleflight git status snapshot
	statusCache      map[string]workspaceStatusCacheEntry          // cacheKey -> SWR WorkspaceStatusReport snapshot
	listCache        workspaceListCacheEntry                       // SWR ListActiveWorkspaces snapshot
	seenCache        map[string]activeconv.WorkspaceSeen           // convID -> in-memory PreInvocation cursor cache
	repoRefreshing   map[string]bool
	dirtyRefreshing  map[string]bool
	statusRefreshing map[string]bool
	listRefreshing   atomic.Bool
	stateEpoch       atomic.Uint64
	bgClosing        bool
	bgWG             sync.WaitGroup

	repoFlight   usageFlightGroup[repoIdentityInfo]
	dirtyFlight  usageFlightGroup[dirtyPathsResult]
	dirtyPathsFn func(context.Context, string) ([]string, bool, error)
}

func newWorkspaceBus(pluginDataDir string, nowFn func() time.Time) *workspaceBus {
	if nowFn == nil {
		nowFn = time.Now
	}
	host := strings.TrimSpace(os.Getenv("NECTERE_HOST_LABEL"))
	if host == "" {
		if h, err := os.Hostname(); err == nil {
			host = strings.TrimSpace(strings.Split(h, ".")[0])
		}
	}
	return &workspaceBus{
		pluginDataDir:    pluginDataDir,
		nowFn:            nowFn,
		hostLabel:        host,
		rooms:            make(map[string]*workspaceRoom),
		swarms:           make(map[string]localSwarmMeta),
		byCommonDir:      make(map[string]map[string]struct{}),
		byRepoFP:         make(map[string]map[string]struct{}),
		remoteByFP:       make(map[string]map[string]*RemoteWorkspaceSession),
		repoCache:        make(map[string]repoIdentityInfo),
		dirtyCache:       make(map[string]dirtyPathsResult),
		statusCache:      make(map[string]workspaceStatusCacheEntry),
		seenCache:        make(map[string]activeconv.WorkspaceSeen),
		repoRefreshing:   make(map[string]bool),
		dirtyRefreshing:  make(map[string]bool),
		statusRefreshing: make(map[string]bool),
	}
}

func (wb *workspaceBus) bumpStateEpoch() {
	if wb != nil {
		wb.stateEpoch.Add(1)
	}
}

func (wb *workspaceBus) spawnAsync(fn func()) bool {
	if wb == nil || fn == nil {
		return false
	}
	wb.mu.Lock()
	if wb.bgClosing {
		wb.mu.Unlock()
		return false
	}
	wb.bgWG.Add(1)
	wb.mu.Unlock()
	go func() {
		defer wb.bgWG.Done()
		fn()
	}()
	return true
}

func (wb *workspaceBus) close() {
	if wb == nil {
		return
	}
	wb.mu.Lock()
	wb.bgClosing = true
	wb.mu.Unlock()
	wb.bgWG.Wait()
}

func (wb *workspaceBus) waitAsyncForTests() {
	if wb != nil {
		wb.bgWG.Wait()
	}
}

func (wb *workspaceBus) invalidateDirtyCacheLocked(wsKey string) {
	if wb != nil && wb.dirtyCache != nil && wsKey != "" {
		delete(wb.dirtyCache, wsKey)
		wb.stateEpoch.Add(1)
	}
}

func (wb *workspaceBus) fetchAndStoreDirtyPaths(ctx context.Context, wsKey string, fn func(context.Context, string) ([]string, bool, error)) (dirtyPathsResult, error) {
	if fn == nil {
		fn = worktree.DirtyPaths
	}
	return wb.dirtyFlight.do(ctx, wsKey, func(fctx context.Context) (dirtyPathsResult, error) {
		dirtyCtx, cancel := context.WithTimeout(fctx, 500*time.Millisecond)
		defer cancel()
		dPaths, hasUnmerged, dErr := fn(dirtyCtx, wsKey)
		if dErr != nil {
			return dirtyPathsResult{}, dErr
		}
		out := dirtyPathsResult{
			paths:       slices.Clone(dPaths),
			hasUnmerged: hasUnmerged,
			fetchedAt:   wb.now(),
		}
		wb.mu.Lock()
		if wb.dirtyCache == nil {
			wb.dirtyCache = make(map[string]dirtyPathsResult)
		}
		wb.dirtyCache[wsKey] = out
		// Invalidate downstream snapshot caches so the next poll reflects fresh git status.
		for k := range wb.statusCache {
			if strings.HasPrefix(k, wsKey+"|") {
				delete(wb.statusCache, k)
			}
		}
		wb.listCache.hasValue = false
		wb.stateEpoch.Add(1)
		wb.mu.Unlock()
		return out, nil
	})
}

func (wb *workspaceBus) triggerDirtyRefreshAsync(wsKey string, fn func(context.Context, string) ([]string, bool, error)) {
	if wb == nil || wsKey == "" {
		return
	}
	started := wb.spawnAsync(func() {
		defer func() {
			wb.mu.Lock()
			delete(wb.dirtyRefreshing, wsKey)
			wb.mu.Unlock()
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = wb.fetchAndStoreDirtyPaths(bgCtx, wsKey, fn)
	})
	if !started {
		wb.mu.Lock()
		delete(wb.dirtyRefreshing, wsKey)
		wb.mu.Unlock()
	}
}

func (wb *workspaceBus) cachedDirtyPaths(ctx context.Context, wsKey string) ([]string, bool, error) {
	if wb == nil || wsKey == "" {
		return nil, false, nil
	}
	now := wb.now()
	wb.mu.Lock()
	if ent, ok := wb.dirtyCache[wsKey]; ok && !ent.fetchedAt.IsZero() {
		age := now.Sub(ent.fetchedAt)
		if age < dirtyPathsCacheTTL {
			cp := slices.Clone(ent.paths)
			unm := ent.hasUnmerged
			wb.mu.Unlock()
			return cp, unm, nil
		}
		if age < dirtyPathsStaleTTL {
			cp := slices.Clone(ent.paths)
			unm := ent.hasUnmerged
			shouldRefresh := !wb.dirtyRefreshing[wsKey]
			var fn func(context.Context, string) ([]string, bool, error)
			if shouldRefresh {
				if wb.dirtyRefreshing == nil {
					wb.dirtyRefreshing = make(map[string]bool)
				}
				wb.dirtyRefreshing[wsKey] = true
				fn = wb.dirtyPathsFn
			}
			wb.mu.Unlock()
			if shouldRefresh {
				wb.triggerDirtyRefreshAsync(wsKey, fn)
			}
			return cp, unm, nil
		}
	}
	fn := wb.dirtyPathsFn
	wb.mu.Unlock()
	res, err := wb.fetchAndStoreDirtyPaths(ctx, wsKey, fn)
	if err != nil {
		return nil, false, err
	}
	return slices.Clone(res.paths), res.hasUnmerged, nil
}

func (wb *workspaceBus) now() time.Time {
	if wb != nil && wb.nowFn != nil {
		return wb.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (wb *workspaceBus) workspacesLogDir() string {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return ""
	}
	return filepath.Join(wb.pluginDataDir, "workspaces")
}

func (wb *workspaceBus) roomLogPath(wsKey string) string {
	dir := wb.workspacesLogDir()
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if dir == "" || norm == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(norm))
	return filepath.Join(dir, hex.EncodeToString(sum[:])+".jsonl")
}

func (wb *workspaceBus) ensureRoomLocked(wsKey string) *workspaceRoom {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" {
		return nil
	}
	r, ok := wb.rooms[norm]
	if ok && r != nil {
		return r
	}
	now := wb.now()
	var seedVer uint64
	if um := now.UnixMicro(); um > 0 {
		seedVer = uint64(um)
	}
	if prev, ok, err := activeconv.ReadWorkspaceMarker(wb.pluginDataDir, norm); err == nil && ok && prev.Version > seedVer {
		seedVer = prev.Version
	}
	r = &workspaceRoom{
		wsKey:           norm,
		version:         seedVer,
		localSwarms:     make(map[string]struct{}),
		solos:           make(map[string]*WorkspaceSoloSession),
		swarmCursors:    make(map[string]uint64),
		threadTTL:       make(map[string]int),
		overlapCooldown: make(map[string]time.Time),
		soloWakeLog:     make(map[string][]time.Time),
		leaseSeqs:       make(map[string]uint64),
		recentTouches:   make(map[string]recentPathTouch),
		originMsgIDs:    make(map[string]struct{}),
		updatedAt:       now,
	}
	wb.loadRoomLogLocked(r)
	wb.rooms[norm] = r
	wb.stateEpoch.Add(1)
	return r
}

func (wb *workspaceBus) loadRoomLogLocked(r *workspaceRoom) {
	if r == nil || r.logLoaded {
		return
	}
	r.logLoaded = true
	p := wb.roomLogPath(r.wsKey)
	if p == "" {
		return
	}
	info, err := os.Lstat(p)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return
	}
	f, err := os.Open(p)
	if err != nil {
		return
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev WorkspaceEvent
		if json.Unmarshal([]byte(line), &ev) != nil {
			continue
		}
		if ev.Seq > r.busSeq {
			r.busSeq = ev.Seq
		}
		if ev.EntrySHA256 != "" {
			r.lastHash = ev.EntrySHA256
		}
		if ev.OriginMsgID != "" {
			r.originMsgIDs[ev.OriginMsgID] = struct{}{}
		}
		if ev.ThreadID != "" {
			r.threadTTL[ev.ThreadID] = ev.TTLHops
		}
		if ev.Kind == workspaceEventCompactionBoundary {
			continue
		}
		r.events = append(r.events, ev)
	}
}

func computeWorkspaceEventHash(ev WorkspaceEvent) string {
	cp := ev
	cp.EntrySHA256 = ""
	raw, _ := json.Marshal(cp)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func ensureNonSymlinkWorkspaceDir(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return mkErr
		}
		_ = os.Chmod(dir, 0o700)
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("workspaces log dir %q is not a regular directory", dir)
	}
	return nil
}

func (wb *workspaceBus) appendEventLocked(r *workspaceRoom, ev WorkspaceEvent) (WorkspaceEvent, error) {
	if r == nil {
		return WorkspaceEvent{}, errors.New("workspace room is nil")
	}
	if !r.logLoaded {
		wb.loadRoomLogLocked(r)
	}
	now := wb.now()
	nextSeq := r.busSeq + 1
	ev.Seq = nextSeq
	if ev.Timestamp.IsZero() {
		ev.Timestamp = now
	}
	ev.WSKey = r.wsKey
	if ev.RepoFingerprint == "" {
		ev.RepoFingerprint = r.repoFingerprint
	}
	ev.PrevSHA256 = r.lastHash
	ev.EntrySHA256 = computeWorkspaceEventHash(ev)

	if err := wb.persistEventLocked(r, ev); err != nil {
		return WorkspaceEvent{}, err
	}

	r.busSeq = nextSeq
	r.version++
	r.updatedAt = now
	wb.stateEpoch.Add(1)
	r.lastHash = ev.EntrySHA256
	if ev.OriginMsgID != "" {
		r.originMsgIDs[ev.OriginMsgID] = struct{}{}
	}
	r.events = append(r.events, ev)

	// Auto-compact once exceeding 1,000 events or 1 MiB.
	if p := wb.roomLogPath(r.wsKey); p != "" && len(r.events) > workspaceLogCompactKeep {
		needCompact := len(r.events) > workspaceLogMaxEvents
		if !needCompact {
			if st, err := os.Stat(p); err == nil && st.Size() > workspaceLogMaxBytes {
				needCompact = true
			}
		}
		if needCompact {
			_ = wb.compactRoomLogLocked(r, p)
		}
	}
	wb.syncRoomMarkerLocked(r, now)
	return ev, nil
}

func (wb *workspaceBus) persistEventLocked(r *workspaceRoom, ev WorkspaceEvent) error {
	dir := wb.workspacesLogDir()
	p := wb.roomLogPath(r.wsKey)
	if dir == "" || p == "" {
		return nil
	}
	if err := ensureNonSymlinkWorkspaceDir(dir); err != nil {
		return err
	}
	if info, err := os.Lstat(p); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("workspace log %q is not a regular file", p)
		}
	}

	line, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(append(line, '\n'))
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	if cerr != nil {
		return cerr
	}
	_ = os.Chmod(p, 0o600)
	return nil
}

func (wb *workspaceBus) compactRoomLogLocked(r *workspaceRoom, p string) error {
	keep := workspaceLogCompactKeep
	if len(r.events) <= keep {
		return nil
	}
	dropped := len(r.events) - keep
	kept := slices.Clone(r.events[dropped:])
	boundarySeq := uint64(0)
	if kept[0].Seq > 0 {
		boundarySeq = kept[0].Seq - 1
	}
	boundary := WorkspaceEvent{
		Seq:         boundarySeq,
		Timestamp:   wb.now(),
		WSKey:       r.wsKey,
		Kind:        workspaceEventCompactionBoundary,
		FromSession: "system",
		Body:        fmt.Sprintf("compacted %d earlier workspace events", dropped),
		PrevSHA256:  "",
		EntrySHA256: kept[0].PrevSHA256,
	}

	tmp := fmt.Sprintf("%s.tmp.%d.%d", p, os.Getpid(), workspaceLogTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	writeRow := func(row WorkspaceEvent) error {
		b, mErr := json.Marshal(row)
		if mErr != nil {
			return mErr
		}
		_, wErr := f.Write(append(b, '\n'))
		return wErr
	}
	if err := writeRow(boundary); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	for _, row := range kept {
		if err := writeRow(row); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Chmod(p, 0o600)
	r.events = kept
	return nil
}

func (wb *workspaceBus) countActiveSolosLocked(r *workspaceRoom, now time.Time) int {
	if r == nil {
		return 0
	}
	n := 0
	for _, s := range r.solos {
		if s == nil {
			continue
		}
		if !s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now) {
			continue
		}
		n++
	}
	return n
}

func (wb *workspaceBus) countActiveRemotesForFPLocked(repoFP string, now time.Time) int {
	if repoFP == "" {
		return 0
	}
	m := wb.remoteByFP[repoFP]
	n := 0
	for _, s := range m {
		if s == nil {
			continue
		}
		if !s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now) {
			continue
		}
		n++
	}
	return n
}

func (wb *workspaceBus) syncRoomMarkerLocked(r *workspaceRoom, now time.Time) {
	if wb == nil || r == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	activeSwarms := len(r.localSwarms)
	activeSolos := wb.countActiveSolosLocked(r, now)
	activeRemotes := wb.countActiveRemotesForFPLocked(r.repoFingerprint, now)
	if activeSwarms == 0 && activeSolos == 0 && activeRemotes == 0 {
		if r.lastMarkerKey != "" {
			_ = activeconv.RemoveWorkspaceMarker(wb.pluginDataDir, r.wsKey)
			r.lastMarkerKey = ""
			wb.stateEpoch.Add(1)
		} else {
			_ = activeconv.RemoveWorkspaceMarker(wb.pluginDataDir, r.wsKey)
		}
		return
	}
	key := fmt.Sprintf("%d:%d:%d:%d:%d:%s:%s", r.version, r.busSeq, activeSwarms, activeSolos, activeRemotes, r.gitCommonDir, r.repoFingerprint)
	if key == r.lastMarkerKey {
		return
	}
	wb.stateEpoch.Add(1)
	m := activeconv.WorkspaceMarker{
		WSKey:         r.wsKey,
		GitCommonDir:  r.gitCommonDir,
		RepoFP:        r.repoFingerprint,
		Version:       r.version,
		BusSeq:        r.busSeq,
		ActiveSwarms:  activeSwarms,
		ActiveSolos:   activeSolos,
		ActiveRemotes: activeRemotes,
		UpdatedAt:     now,
	}
	if err := activeconv.WriteWorkspaceMarker(wb.pluginDataDir, r.wsKey, m); err == nil {
		r.lastMarkerKey = key
	}
}

func (wb *workspaceBus) updateRoomRepoIdentityLocked(r *workspaceRoom, id repoIdentityInfo, now time.Time) {
	if r == nil {
		return
	}
	prevCommon := r.gitCommonDir
	prevFP := r.repoFingerprint

	if id.commonDir != "" && id.commonDir != prevCommon {
		if prevCommon != "" {
			if set := wb.byCommonDir[prevCommon]; set != nil {
				delete(set, r.wsKey)
				if len(set) == 0 {
					delete(wb.byCommonDir, prevCommon)
				}
			}
		}
		set := wb.byCommonDir[id.commonDir]
		if set == nil {
			set = make(map[string]struct{})
			wb.byCommonDir[id.commonDir] = set
		}
		set[r.wsKey] = struct{}{}
		r.gitCommonDir = id.commonDir
	}
	if id.fingerprint != "" && id.fingerprint != prevFP {
		if prevFP != "" {
			if set := wb.byRepoFP[prevFP]; set != nil {
				delete(set, r.wsKey)
				if len(set) == 0 {
					delete(wb.byRepoFP, prevFP)
				}
			}
		}
		set := wb.byRepoFP[id.fingerprint]
		if set == nil {
			set = make(map[string]struct{})
			wb.byRepoFP[id.fingerprint] = set
		}
		set[r.wsKey] = struct{}{}
		r.repoFingerprint = id.fingerprint
		if wb.countActiveRemotesForFPLocked(id.fingerprint, now) > 0 {
			r.version++
		}
	}
	if id.branch != "" && id.branch != r.branch {
		r.branch = id.branch
		wb.stateEpoch.Add(1)
	}
	if id.headSHA != "" && id.headSHA != r.headSHA {
		r.headSHA = id.headSHA
		wb.stateEpoch.Add(1)
	}
	wb.syncRoomMarkerLocked(r, now)
}

func (wb *workspaceBus) fetchAndStoreRepoIdentity(ctx context.Context, norm string, maxWait time.Duration) repoIdentityInfo {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxWait > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, maxWait)
		defer cancel()
	}
	info, err := wb.repoFlight.do(ctx, norm, func(fctx context.Context) (repoIdentityInfo, error) {
		top, common, br, head, fp, gErr := worktree.RepoIdentity(fctx, norm)
		if gErr != nil {
			return repoIdentityInfo{fetchedAt: wb.now()}, gErr
		}
		return repoIdentityInfo{
			topLevel:    activeconv.NormalizeWorkspaceKey(top),
			commonDir:   activeconv.NormalizeWorkspaceKey(common),
			branch:      br,
			headSHA:     head,
			fingerprint: fp,
			fetchedAt:   wb.now(),
		}, nil
	})
	if err != nil {
		// Cache negative result briefly ONLY if not deadline exceeded, so non-git dirs don't re-spawn git every call.
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			wb.mu.Lock()
			wb.repoCache[norm] = repoIdentityInfo{fetchedAt: wb.now()}
			wb.mu.Unlock()
		}
		return repoIdentityInfo{}
	}

	wb.mu.Lock()
	wb.repoCache[norm] = info
	if r := wb.rooms[norm]; r != nil {
		wb.updateRoomRepoIdentityLocked(r, info, wb.now())
	}
	for k := range wb.statusCache {
		if strings.HasPrefix(k, norm+"|") {
			delete(wb.statusCache, k)
		}
	}
	wb.listCache.hasValue = false
	wb.stateEpoch.Add(1)
	wb.mu.Unlock()
	return info
}

func (wb *workspaceBus) triggerRepoRefreshAsync(norm string) {
	if wb == nil || norm == "" {
		return
	}
	started := wb.spawnAsync(func() {
		defer func() {
			wb.mu.Lock()
			delete(wb.repoRefreshing, norm)
			wb.mu.Unlock()
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), repoIdentityTimeout)
		defer cancel()
		_ = wb.fetchAndStoreRepoIdentity(bgCtx, norm, repoIdentityTimeout)
	})
	if !started {
		wb.mu.Lock()
		delete(wb.repoRefreshing, norm)
		wb.mu.Unlock()
	}
}

// resolveRepoIdentity fetches worktree.RepoIdentity with 15s TTL caching, 5m stale-while-revalidate
// async refresh, and singleflight deduplication. NEVER called while holding wb.mu.
func (wb *workspaceBus) resolveRepoIdentity(ctx context.Context, wsKey string, maxWait time.Duration) repoIdentityInfo {
	if wb == nil {
		return repoIdentityInfo{}
	}
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" || norm == defaultWorkspaceTrieKey {
		return repoIdentityInfo{}
	}
	now := wb.now()
	wb.mu.Lock()
	if cached, ok := wb.repoCache[norm]; ok && !cached.fetchedAt.IsZero() {
		age := now.Sub(cached.fetchedAt)
		if age < repoIdentityCacheTTL {
			wb.mu.Unlock()
			return cached
		}
		if age < repoIdentityStaleTTL {
			shouldRefresh := !wb.repoRefreshing[norm]
			if shouldRefresh {
				if wb.repoRefreshing == nil {
					wb.repoRefreshing = make(map[string]bool)
				}
				wb.repoRefreshing[norm] = true
			}
			wb.mu.Unlock()
			if shouldRefresh {
				wb.triggerRepoRefreshAsync(norm)
			}
			return cached
		}
	}
	wb.mu.Unlock()

	return wb.fetchAndStoreRepoIdentity(ctx, norm, maxWait)
}

// SwarmTitle returns the cached title of swarmID under leaf lock wb.mu (never acquires Manager.mu or liveSwarm.mu).
func (wb *workspaceBus) SwarmTitle(swarmID string) string {
	if wb == nil || swarmID == "" {
		return ""
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return wb.swarms[swarmID].Title
}

// ReconcileMarkersOnStartup reconciles active_workspaces/ marker shards with
// hydrated active swarms and prunes stale seen/ shards older than 24h.
func (wb *workspaceBus) ReconcileMarkersOnStartup() {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	now := wb.now()
	wb.mu.Lock()
	activeKeys := make(map[string]struct{})
	for wk, r := range wb.rooms {
		if r == nil {
			continue
		}
		if len(r.localSwarms) > 0 || wb.countActiveSolosLocked(r, now) > 0 || wb.countActiveRemotesForFPLocked(r.repoFingerprint, now) > 0 {
			activeKeys[wk] = struct{}{}
			wb.syncRoomMarkerLocked(r, now)
		}
	}
	wb.mu.Unlock()

	_ = activeconv.ReconcileWorkspaceMarkers(wb.pluginDataDir, activeKeys)
	_ = activeconv.PruneWorkspaceSeen(wb.pluginDataDir, workspaceSeenMaxAge)
}

// ReapExpired expires idle solo sessions, expired soft claims, stale remote Comlink
// sessions, expired overlap cooldowns, and expired soloWakeLog windows, updating or
// removing disk markers cleanly.
func (wb *workspaceBus) ReapExpired(now time.Time) []string {
	return wb.reapExpiredWithWindow(now, defaultPeerWakeWindow)
}

func (wb *workspaceBus) reapExpiredWithWindow(now time.Time, wakeWindow time.Duration) []string {
	if wb == nil {
		return nil
	}
	if now.IsZero() {
		now = wb.now()
	}
	if wakeWindow <= 0 {
		wakeWindow = defaultPeerWakeWindow
	}
	wakeCutoff := now.Add(-wakeWindow)
	var changedWS []string
	wb.mu.Lock()
	defer wb.mu.Unlock()

	// 1. Reap expired remote sessions.
	expiredFPs := make(map[string]struct{})
	for fp, sessions := range wb.remoteByFP {
		for k, s := range sessions {
			if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
				delete(sessions, k)
				expiredFPs[fp] = struct{}{}
			}
		}
		if len(sessions) == 0 {
			delete(wb.remoteByFP, fp)
		}
	}

	if len(expiredFPs) > 0 {
		wb.stateEpoch.Add(1)
	}
	// 2. Reap expired solo claims, idle solos, and overlap cooldowns per room.
	for wk, r := range wb.rooms {
		if r == nil {
			continue
		}
		mutated := false
		if _, fpExpired := expiredFPs[r.repoFingerprint]; fpExpired {
			mutated = true
		}
		for convID, s := range r.solos {
			if s == nil {
				delete(r.solos, convID)
				mutated = true
				continue
			}
			for p, c := range s.SoftClaims {
				if !c.ExpiresAt.IsZero() && !c.ExpiresAt.After(now) {
					ts := c.UpdatedAt
					if ts.IsZero() {
						ts = c.ExpiresAt
					}
					recordRecentTouchLocked(r, p, soloOwnerTag(s), ts, c.Source == "post_tool_use", now)
					delete(s.SoftClaims, p)
					mutated = true
				}
			}
			if !s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now) {
				for p, c := range s.SoftClaims {
					ts := c.UpdatedAt
					if ts.IsZero() {
						ts = s.LastActiveAt
					}
					recordRecentTouchLocked(r, p, soloOwnerTag(s), ts, c.Source == "post_tool_use", now)
				}
				delete(r.solos, convID)
				mutated = true
			}
		}
		for p, rt := range r.recentTouches {
			if !rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
				delete(r.recentTouches, p)
			}
		}
		for ck, exp := range r.overlapCooldown {
			if !exp.After(now) {
				delete(r.overlapCooldown, ck)
			}
		}
		for wkKey, hist := range r.soloWakeLog {
			kept := hist[:0]
			for _, ts := range hist {
				if ts.After(wakeCutoff) {
					kept = append(kept, ts)
				}
			}
			if len(kept) == 0 {
				delete(r.soloWakeLog, wkKey)
			} else {
				r.soloWakeLog[wkKey] = kept
			}
		}
		if mutated {
			r.version++
			r.updatedAt = now
			wb.stateEpoch.Add(1)
			wb.syncRoomMarkerLocked(r, now)
			changedWS = append(changedWS, wk)
		}
	}
	return changedWS
}

func (wb *workspaceBus) allocateSoloSessionIDLocked(r *workspaceRoom, convID string) string {
	if existing, ok := r.solos[convID]; ok && existing != nil && existing.SessionID != "" {
		return existing.SessionID
	}
	clean := strings.TrimSpace(convID)
	inUse := func(candidate string) bool {
		for otherConv, s := range r.solos {
			if otherConv != convID && s != nil && s.SessionID == candidate {
				return true
			}
		}
		return false
	}
	for _, n := range []int{8, 12, 16, len(clean)} {
		if n > len(clean) {
			n = len(clean)
		}
		cand := "conv:" + clean[:n]
		if !inUse(cand) {
			return cand
		}
	}
	return "conv:" + clean
}

func clampSoloTTL(ttlSeconds int) time.Duration {
	if ttlSeconds <= 0 {
		return defaultSoloSessionTTL
	}
	d := time.Duration(ttlSeconds) * time.Second
	if d < minSoloSessionTTL {
		return minSoloSessionTTL
	}
	if d > maxSoloSessionTTL {
		return maxSoloSessionTTL
	}
	return d
}

func clampRemoteTTL(ttlSeconds int) time.Duration {
	if ttlSeconds <= 0 {
		return defaultRemoteSessionTTL
	}
	d := time.Duration(ttlSeconds) * time.Second
	if d < minRemoteSessionTTL {
		return minRemoteSessionTTL
	}
	if d > maxRemoteSessionTTL {
		return maxRemoteSessionTTL
	}
	return d
}

func cloneSoloSession(s *WorkspaceSoloSession) WorkspaceSoloSession {
	if s == nil {
		return WorkspaceSoloSession{}
	}
	cp := *s
	if len(s.SoftClaims) > 0 {
		cp.SoftClaims = make(map[string]SoftPathClaim, len(s.SoftClaims))
		for k, v := range s.SoftClaims {
			cp.SoftClaims[k] = v
		}
	}
	return cp
}

func cloneRemoteSession(s *RemoteWorkspaceSession) RemoteWorkspaceSession {
	if s == nil {
		return RemoteWorkspaceSession{}
	}
	cp := *s
	cp.WritePaths = slices.Clone(s.WritePaths)
	cp.ReadPaths = slices.Clone(s.ReadPaths)
	cp.SoftPaths = slices.Clone(s.SoftPaths)
	return cp
}

func canonicalPathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func pathsOverlapAny(relPath string, candidates []string) (string, bool) {
	for _, c := range candidates {
		if canonicalPathsOverlap(relPath, c) {
			return c, true
		}
	}
	return "", false
}

func sanitizeRemotePaths(in []string, remaining int) ([]string, int) {
	if len(in) == 0 || remaining <= 0 {
		return nil, 0
	}
	var out []string
	for _, raw := range in {
		if len(out) >= remaining {
			break
		}
		canon, _, err := SanitizePathPattern(raw)
		if err != nil {
			continue
		}
		if !slices.Contains(out, canon) {
			out = append(out, canon)
		}
	}
	sort.Strings(out)
	return out, len(out)
}

func remoteSessionProjectionEqual(a, b *RemoteWorkspaceSession) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.PeerPubID == b.PeerPubID &&
		a.HostLabel == b.HostLabel &&
		a.SessionID == b.SessionID &&
		a.Kind == b.Kind &&
		a.Title == b.Title &&
		a.Goal == b.Goal &&
		a.Branch == b.Branch &&
		a.HeadSHA == b.HeadSHA &&
		slices.Equal(a.WritePaths, b.WritePaths) &&
		slices.Equal(a.ReadPaths, b.ReadPaths) &&
		slices.Equal(a.SoftPaths, b.SoftPaths)
}

func randomWorkspaceID(prefix string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}

// --- Manager Integration Helpers ---

func (m *Manager) registerSwarmWorkspace(swarmID, title, goal string, wsURIs []string) {
	m.registerSwarmWorkspaceWithRoot(swarmID, swarmID, title, goal, wsURIs)
}

func (m *Manager) registerSwarmWorkspaceWithRoot(swarmID, rootSwarmID, title, goal string, wsURIs []string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	if strings.TrimSpace(rootSwarmID) == "" {
		rootSwarmID = swarmID
	}
	isChild := rootSwarmID != swarmID
	var keys []string
	for _, raw := range wsURIs {
		wk := activeconv.NormalizeWorkspaceKey(raw)
		if wk == "" || wk == defaultWorkspaceTrieKey {
			continue
		}
		if !slices.Contains(keys, wk) {
			keys = append(keys, wk)
		}
	}
	if len(keys) == 0 {
		return
	}
	now := m.wsBus.now()
	var changed []struct {
		wsKey  string
		busSeq uint64
	}
	m.wsBus.mu.Lock()
	m.wsBus.swarms[swarmID] = localSwarmMeta{
		SwarmID:     swarmID,
		RootSwarmID: rootSwarmID,
		Title:       title,
		Goal:        goal,
		WSKeys:      slices.Clone(keys),
	}
	for _, wk := range keys {
		r := m.wsBus.ensureRoomLocked(wk)
		if r == nil {
			continue
		}
		_, rootAlreadyPresent := r.localSwarms[rootSwarmID]
		r.localSwarms[swarmID] = struct{}{}
		m.wsBus.stateEpoch.Add(1)
		// Avoid busting every peer agent's PreInvocation cursor when a lease-less nested child
		// swarm sprouts under an already-announced root tree; hard leases still bump r.version.
		if !isChild || !rootAlreadyPresent {
			r.version++
			r.updatedAt = now
			m.wsBus.stateEpoch.Add(1)
			m.wsBus.syncRoomMarkerLocked(r, now)
			changed = append(changed, struct {
				wsKey  string
				busSeq uint64
			}{wk, r.busSeq})
		}
	}
	m.wsBus.mu.Unlock()

	for _, c := range changed {
		// Populate git identity eagerly (cached 15s).
		_ = m.wsBus.resolveRepoIdentity(context.Background(), c.wsKey, repoIdentityTimeout)
		m.notifyChange("workspace:"+c.wsKey, c.busSeq)
		m.scheduleWorkspaceLeaseBroadcast(c.wsKey, swarmID)
	}
}

// registerWorktreeWorkspace links a spawned member's isolated git worktree path
// into wsBus.byCommonDir immediately using wtInfo metadata (zero extra git execs).
func (m *Manager) registerWorktreeWorkspace(swarmID string, wt *worktree.Info) {
	if m == nil || m.wsBus == nil || wt == nil {
		return
	}
	wtKey := activeconv.NormalizeWorkspaceKey(wt.Path)
	if wtKey == "" || wtKey == defaultWorkspaceTrieKey {
		return
	}
	commonDir := activeconv.NormalizeWorkspaceKey(wt.CommonGitDir)
	repoRootKey := activeconv.NormalizeWorkspaceKey(wt.RepoRoot)
	now := m.wsBus.now()

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wtKey)
	if r != nil {
		if commonDir == "" && repoRootKey != "" {
			if pr := m.wsBus.rooms[repoRootKey]; pr != nil && pr.gitCommonDir != "" {
				commonDir = pr.gitCommonDir
			}
		}
		var repoFP string
		if repoRootKey != "" {
			if pr := m.wsBus.rooms[repoRootKey]; pr != nil {
				repoFP = pr.repoFingerprint
			}
		}
		m.wsBus.updateRoomRepoIdentityLocked(r, repoIdentityInfo{
			topLevel:    wtKey,
			commonDir:   commonDir,
			branch:      wt.Branch,
			headSHA:     wt.BaseCommit,
			fingerprint: repoFP,
			fetchedAt:   now,
		}, now)
	}
	m.wsBus.mu.Unlock()
}

func (m *Manager) unregisterSwarmWorkspace(swarmID string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	now := m.wsBus.now()
	var changed []struct {
		wsKey  string
		busSeq uint64
	}
	m.wsBus.mu.Lock()
	meta := m.wsBus.swarms[swarmID]
	delete(m.wsBus.swarms, swarmID)
	for wk, r := range m.wsBus.rooms {
		if r == nil {
			continue
		}
		if _, had := r.localSwarms[swarmID]; had {
			delete(r.localSwarms, swarmID)
			delete(r.swarmCursors, swarmID)
			r.version++
			r.updatedAt = now
			m.wsBus.stateEpoch.Add(1)
			m.wsBus.syncRoomMarkerLocked(r, now)
			changed = append(changed, struct {
				wsKey  string
				busSeq uint64
			}{wk, r.busSeq})
		}
	}
	m.wsBus.mu.Unlock()

	for _, c := range changed {
		m.notifyChange("workspace:"+c.wsKey, c.busSeq)
		m.scheduleWorkspaceLeaseBroadcast(c.wsKey, swarmID)
	}
	_ = meta
}

// notifyWorkspaceLeaseChanged bumps room version + disk marker for swarmID's workspaces
// and schedules a debounced Comlink workspace_lease_delta broadcast.
// Safe to call while holding liveSwarm.mu because wb.mu is a strict leaf lock and
// scheduleWorkspaceLeaseBroadcast never acquires Manager.mu or liveSwarm.mu.
func (m *Manager) notifyWorkspaceLeaseChanged(swarmID string, wsURIs []string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	var keys []string
	for _, raw := range wsURIs {
		wk := activeconv.NormalizeWorkspaceKey(raw)
		if wk != "" && wk != defaultWorkspaceTrieKey && !slices.Contains(keys, wk) {
			keys = append(keys, wk)
		}
	}
	now := m.wsBus.now()
	if len(keys) == 0 {
		m.wsBus.mu.Lock()
		if meta, ok := m.wsBus.swarms[swarmID]; ok {
			keys = slices.Clone(meta.WSKeys)
		}
		m.wsBus.mu.Unlock()
	}
	// Snapshot active write leases strictly before acquiring wb.mu (leaf-lock invariant).
	var activeWriteLeases []ActivePathLease
	if m.pathIndex != nil && len(keys) > 0 {
		activeWriteLeases = m.pathIndex.Snapshot(keys)
	}
	var changed []struct {
		wsKey  string
		busSeq uint64
	}
	m.wsBus.mu.Lock()
	for _, wk := range keys {
		m.wsBus.invalidateDirtyCacheLocked(wk)
		r := m.wsBus.ensureRoomLocked(wk)
		if r == nil {
			continue
		}
		for _, l := range activeWriteLeases {
			if l.WorkspaceKey != wk || l.Mode != "write" || l.Pending {
				continue
			}
			owner := l.SwarmID
			if l.Assignee != "" {
				owner = l.SwarmID + "/@" + l.Assignee
			}
			recordRecentTouchLocked(r, l.Path, owner, now, false, now)
		}
		r.version++
		r.updatedAt = now
		m.wsBus.syncRoomMarkerLocked(r, now)
		changed = append(changed, struct {
			wsKey  string
			busSeq uint64
		}{wk, r.busSeq})
	}
	m.wsBus.mu.Unlock()

	for _, c := range changed {
		m.notifyChange("workspace:"+c.wsKey, c.busSeq)
		m.scheduleWorkspaceLeaseBroadcast(c.wsKey, swarmID)
	}
}

func (m *Manager) reapWorkspaceBus(now time.Time) {
	if m == nil || m.wsBus == nil {
		return
	}
	m.mu.RLock()
	wakeWindow := m.peerWakeWindow
	m.mu.RUnlock()
	changed := m.wsBus.reapExpiredWithWindow(now, wakeWindow)
	for _, wk := range changed {
		m.notifyChange("workspace:"+wk, 0)
	}
	_ = activeconv.PruneWorkspaceSeen(m.pluginDataDir, workspaceSeenMaxAge)
}

func (m *Manager) resolveWSKey(wsKey string, wsURIs []string, callerConvID string) string {
	if k := activeconv.NormalizeWorkspaceKey(wsKey); k != "" && k != defaultWorkspaceTrieKey {
		return k
	}
	for _, raw := range wsURIs {
		if k := activeconv.NormalizeWorkspaceKey(raw); k != "" && k != defaultWorkspaceTrieKey {
			return k
		}
	}
	if strings.TrimSpace(callerConvID) != "" {
		// Check enrolled swarm memberships first.
		for _, cm := range m.MembershipsForConversation(callerConvID) {
			ls, err := m.getLiveShallow(cm.SwarmID)
			if err != nil || ls == nil {
				continue
			}
			ls.mu.RLock()
			uris := slices.Clone(ls.state.WorkspaceURIs)
			ls.mu.RUnlock()
			for _, raw := range uris {
				if k := activeconv.NormalizeWorkspaceKey(raw); k != "" && k != defaultWorkspaceTrieKey {
					return k
				}
			}
		}
		// Fall back to any solo room containing callerConvID.
		if m.wsBus != nil {
			m.wsBus.mu.Lock()
			for wk, r := range m.wsBus.rooms {
				if r != nil {
					if _, ok := r.solos[callerConvID]; ok {
						m.wsBus.mu.Unlock()
						return wk
					}
				}
			}
			m.wsBus.mu.Unlock()
		}
	}
	return ""
}

func (m *Manager) formatPathConflictErrorLocked(ls *liveSwarm, conflict *pathConflict) error {
	if conflict == nil {
		return nil
	}
	if conflict.SwarmID != "" && ls != nil && ls.state != nil && conflict.SwarmID != ls.state.SwarmID {
		peerTitle := ""
		if ls.mgr != nil && ls.mgr.wsBus != nil {
			peerTitle = ls.mgr.wsBus.SwarmTitle(conflict.SwarmID)
		}
		titlePart := ""
		if peerTitle != "" {
			titlePart = fmt.Sprintf(" %q", peerTitle)
		}
		return fmt.Errorf(
			"owned_paths lease conflict on %q: held by sibling swarm %s%s (task %q, @%s); wait until %q settles, use workspace=worktree, or coordinate via nex_workspace(action=\"message\", to=%q, intent=\"lease_request\", paths=[%q], text=\"...\")",
			conflict.Path, conflict.SwarmID, titlePart, conflict.TaskName, conflict.Assignee, conflict.TaskName, conflict.SwarmID, conflict.Path,
		)
	}
	return fmt.Errorf(
		"owned_paths lease conflict on %q: overlaps in-flight task %q (owned by @%s); wait until %q settles or use workspace=worktree",
		conflict.Path, conflict.TaskName, conflict.Assignee, conflict.TaskName,
	)
}

// --- Public Workspace Bus Methods on Manager ---

// WorkspaceJoin registers or refreshes a solo session in a workspace room.
func (m *Manager) WorkspaceJoin(req WorkspaceJoinRequest) (*WorkspaceSoloSession, error) {
	if m == nil || m.wsBus == nil {
		return nil, errors.New("workspace bus unavailable")
	}
	convID := strings.TrimSpace(req.CallerConvID)
	if activeconv.IsSyntheticConvID(convID) {
		return nil, errors.New("caller_conv_id is required to join workspace")
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, convID)
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	cleanPaths, err := SanitizePathList(req.Paths)
	if err != nil {
		return nil, fmt.Errorf("invalid paths: %w", err)
	}
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	now := m.wsBus.now()
	ttl := clampSoloTTL(req.TTLSeconds)

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wsKey)
	if id.commonDir != "" || id.fingerprint != "" || id.branch != "" {
		m.wsBus.updateRoomRepoIdentityLocked(r, id, now)
	}
	s := r.solos[convID]
	if s == nil {
		s = &WorkspaceSoloSession{
			SessionID:  m.wsBus.allocateSoloSessionIDLocked(r, convID),
			ConvID:     convID,
			WSKey:      wsKey,
			SoftClaims: make(map[string]SoftPathClaim),
		}
		r.solos[convID] = s
	}
	if rc := strings.TrimSpace(req.RootConvID); rc != "" {
		s.RootConvID = rc
	}
	if lbl := strings.TrimSpace(req.Label); lbl != "" {
		s.Label = truncateText(lbl, 80)
	}
	if g := strings.TrimSpace(req.Goal); g != "" {
		s.Goal = truncateText(g, 240)
	}
	if r.branch != "" {
		s.Branch = r.branch
	}
	s.JoinedExplicit = true
	s.LastActiveAt = now
	s.ExpiresAt = now.Add(ttl)
	if s.SoftClaims == nil {
		s.SoftClaims = make(map[string]SoftPathClaim)
	}
	for _, p := range cleanPaths {
		s.SoftClaims[p] = SoftPathClaim{
			Path:      p,
			Source:    "claim",
			UpdatedAt: now,
			ExpiresAt: now.Add(ttl),
		}
	}
	r.version++
	r.updatedAt = now
	m.wsBus.stateEpoch.Add(1)
	m.wsBus.syncRoomMarkerLocked(r, now)
	out := cloneSoloSession(s)
	busSeq := r.busSeq
	m.wsBus.mu.Unlock()

	m.notifyChange("workspace:"+wsKey, busSeq)
	m.scheduleWorkspaceLeaseBroadcast(wsKey, out.SessionID)
	return &out, nil
}

// WorkspaceClaim adds or refreshes advisory soft path claims for a solo session.
func (m *Manager) WorkspaceClaim(req WorkspaceClaimRequest) (*WorkspaceSoloSession, error) {
	if len(req.Paths) == 0 {
		return nil, errors.New("paths is required for workspace claim")
	}
	return m.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey:         req.WSKey,
		WorkspaceURIs: req.WorkspaceURIs,
		CallerConvID:  req.CallerConvID,
		RootConvID:    req.RootConvID,
		Label:         req.Label,
		Goal:          req.Goal,
		Paths:         req.Paths,
		TTLSeconds:    req.TTLSeconds,
	})
}

// WorkspaceRelease removes specified soft path claims (or all claims when Paths is empty).
func (m *Manager) WorkspaceRelease(req WorkspaceReleaseRequest) (*WorkspaceSoloSession, error) {
	if m == nil || m.wsBus == nil {
		return nil, errors.New("workspace bus unavailable")
	}
	convID := strings.TrimSpace(req.CallerConvID)
	if activeconv.IsSyntheticConvID(convID) {
		return nil, errors.New("caller_conv_id is required to release workspace claims")
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, convID)
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	cleanPaths, err := SanitizePathList(req.Paths)
	if err != nil {
		return nil, fmt.Errorf("invalid paths: %w", err)
	}
	now := m.wsBus.now()

	m.wsBus.mu.Lock()
	r := m.wsBus.rooms[wsKey]
	if r == nil || r.solos[convID] == nil {
		m.wsBus.mu.Unlock()
		return &WorkspaceSoloSession{ConvID: convID, WSKey: wsKey}, nil
	}
	s := r.solos[convID]
	ownerTag := soloOwnerTag(s)
	if len(cleanPaths) == 0 {
		for p, c := range s.SoftClaims {
			ts := c.UpdatedAt
			if ts.IsZero() {
				ts = now
			}
			recordRecentTouchLocked(r, p, ownerTag, ts, c.Source == "post_tool_use", now)
		}
		clear(s.SoftClaims)
	} else {
		for _, p := range cleanPaths {
			if c, ok := s.SoftClaims[p]; ok {
				ts := c.UpdatedAt
				if ts.IsZero() {
					ts = now
				}
				recordRecentTouchLocked(r, p, ownerTag, ts, c.Source == "post_tool_use", now)
			}
			delete(s.SoftClaims, p)
		}
	}
	s.LastActiveAt = now
	r.version++
	r.updatedAt = now
	m.wsBus.stateEpoch.Add(1)
	m.wsBus.syncRoomMarkerLocked(r, now)
	out := cloneSoloSession(s)
	busSeq := r.busSeq
	m.wsBus.mu.Unlock()

	m.notifyChange("workspace:"+wsKey, busSeq)
	m.scheduleWorkspaceLeaseBroadcast(wsKey, out.SessionID)
	return &out, nil
}

// WorkspaceLeave unregisters a solo session from a workspace room and removes the
// workspace marker if no other local swarms, solos, or remote peers remain.
func (m *Manager) WorkspaceLeave(req WorkspaceLeaveRequest) error {
	if m == nil || m.wsBus == nil {
		return errors.New("workspace bus unavailable")
	}
	convID := strings.TrimSpace(req.CallerConvID)
	if activeconv.IsSyntheticConvID(convID) {
		return errors.New("caller_conv_id is required to leave workspace")
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, convID)
	if wsKey == "" {
		return errors.New("ws_key or workspace_uris is required")
	}
	now := m.wsBus.now()

	var removedSessionID string
	var busSeq uint64
	m.wsBus.mu.Lock()
	r := m.wsBus.rooms[wsKey]
	if r != nil {
		if s, ok := r.solos[convID]; ok {
			removedSessionID = s.SessionID
			ownerTag := soloOwnerTag(s)
			for p, c := range s.SoftClaims {
				ts := c.UpdatedAt
				if ts.IsZero() {
					ts = now
				}
				recordRecentTouchLocked(r, p, ownerTag, ts, c.Source == "post_tool_use", now)
			}
			delete(r.solos, convID)
			r.version++
			r.updatedAt = now
			m.wsBus.stateEpoch.Add(1)
			m.wsBus.syncRoomMarkerLocked(r, now)
			busSeq = r.busSeq
		}
	}
	m.wsBus.mu.Unlock()

	if removedSessionID != "" {
		m.notifyChange("workspace:"+wsKey, busSeq)
		m.scheduleWorkspaceLeaseBroadcast(wsKey, removedSessionID)
	}
	return nil
}

func validateWorkspaceNoteKind(kind string) (string, error) {
	k := strings.ToLower(strings.TrimSpace(kind))
	if k == "" {
		return "contract", nil
	}
	switch k {
	case "contract", "hazard", "interface_reservation", "handoff":
		return k, nil
	default:
		return "", fmt.Errorf("invalid workspace note kind %q (want contract, hazard, interface_reservation, or handoff)", kind)
	}
}

func validateWorkspaceMessageIntent(intent string) (string, error) {
	it := strings.ToLower(strings.TrimSpace(intent))
	if it == "" {
		return "fyi", nil
	}
	switch it {
	case "fyi", "request_reply", "lease_request", "lease_yielded", "handoff", "contract", "hazard", "interface_reservation":
		return it, nil
	default:
		return "", fmt.Errorf("invalid workspace message intent %q", intent)
	}
}

func (m *Manager) resolveCallerSessionIdentity(wsKey, swarmIDHint, callerConvID, fromLabel string) (fromSession, label string) {
	if sid := strings.TrimSpace(swarmIDHint); sid != "" {
		if m.wsBus != nil {
			if title := m.wsBus.SwarmTitle(sid); title != "" {
				return sid, nonEmpty(strings.TrimSpace(fromLabel), title)
			}
		}
		return sid, nonEmpty(strings.TrimSpace(fromLabel), sid)
	}
	if strings.TrimSpace(callerConvID) != "" {
		mems := m.MembershipsForConversation(callerConvID)
		for _, cm := range mems {
			ls, err := m.getLiveShallow(cm.SwarmID)
			if err != nil || ls == nil || !ls.active.Load() {
				continue
			}
			ls.mu.RLock()
			st := ls.state
			matchesWS := wsKey == ""
			for _, u := range st.WorkspaceURIs {
				if activeconv.NormalizeWorkspaceKey(u) == wsKey {
					matchesWS = true
					break
				}
			}
			title := st.Title
			ls.mu.RUnlock()
			if matchesWS {
				lbl := strings.TrimSpace(fromLabel)
				if lbl == "" {
					if cm.MemberName != "" && cm.MemberName != RoleCoordinator {
						lbl = "@" + cm.MemberName + "@" + nonEmpty(title, cm.SwarmID)
					} else {
						lbl = nonEmpty(title, cm.SwarmID)
					}
				}
				return cm.SwarmID, lbl
			}
		}
		if len(mems) > 0 {
			cm := mems[0]
			return cm.SwarmID, nonEmpty(strings.TrimSpace(fromLabel), cm.SwarmID)
		}
		if m.wsBus != nil {
			m.wsBus.mu.Lock()
			r := m.wsBus.ensureRoomLocked(wsKey)
			if r != nil {
				if s := r.solos[callerConvID]; s != nil {
					sid := s.SessionID
					lbl := nonEmpty(strings.TrimSpace(fromLabel), s.Label)
					m.wsBus.mu.Unlock()
					return sid, lbl
				}
				sid := m.wsBus.allocateSoloSessionIDLocked(r, callerConvID)
				m.wsBus.mu.Unlock()
				return sid, strings.TrimSpace(fromLabel)
			}
			m.wsBus.mu.Unlock()
		}
		return "conv:" + shortStr(callerConvID, 8), strings.TrimSpace(fromLabel)
	}
	lbl := nonEmpty(strings.TrimSpace(fromLabel), "operator")
	return lbl, lbl
}

// WorkspaceNote appends a durable workspace-scoped note (contract, hazard,
// interface_reservation, or handoff) and broadcasts it to connected Comlink peers.
func (m *Manager) WorkspaceNote(req WorkspaceNoteRequest) (*WorkspaceEvent, error) {
	if m == nil || m.wsBus == nil {
		return nil, errors.New("workspace bus unavailable")
	}
	if strings.TrimSpace(req.Title) == "" && strings.TrimSpace(req.Body) == "" {
		return nil, errors.New("title or body is required for workspace note")
	}
	noteKind, err := validateWorkspaceNoteKind(req.Kind)
	if err != nil {
		return nil, err
	}
	status := strings.ToLower(strings.TrimSpace(req.Status))
	if status == "" {
		status = BlackboardStatusOpen
	}
	if err := ValidateBlackboardStatus(status); err != nil {
		return nil, err
	}
	cleanPaths, err := SanitizePathList(req.Paths)
	if err != nil {
		return nil, fmt.Errorf("invalid paths: %w", err)
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID)
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	fromSession, fromLabel := m.resolveCallerSessionIdentity(wsKey, req.SwarmID, req.CallerConvID, req.FromLabel)
	noteID := strings.TrimSpace(req.ID)
	if noteID == "" {
		noteID = randomWorkspaceID("note")
	}
	now := m.wsBus.now()

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wsKey)
	if id.commonDir != "" || id.fingerprint != "" || id.branch != "" {
		m.wsBus.updateRoomRepoIdentityLocked(r, id, now)
	}
	branch := nonEmpty(strings.TrimSpace(req.Branch), r.branch)
	commitSHA := nonEmpty(strings.TrimSpace(req.CommitSHA), r.headSHA)
	stored, err := m.wsBus.appendEventLocked(r, WorkspaceEvent{
		Timestamp:       now,
		RepoFingerprint: r.repoFingerprint,
		Kind:            WorkspaceEventNote,
		Intent:          noteKind,
		Title:           strings.TrimSpace(req.Title),
		Status:          status,
		SupersedesID:    strings.TrimSpace(req.SupersedesID),
		ID:              noteID,
		FromSession:     fromSession,
		FromHost:        "local",
		FromLabel:       fromLabel,
		Paths:           cleanPaths,
		Body:            req.Body,
		Branch:          branch,
		CommitSHA:       commitSHA,
		ArtifactRef:     req.ArtifactRef,
	})
	m.wsBus.mu.Unlock()
	if err != nil {
		return nil, err
	}

	m.notifyChange("workspace:"+wsKey, stored.Seq)
	if disp := m.getWorkspaceMeshDispatcher(); disp != nil && stored.RepoFingerprint != "" && !m.closing.Load() {
		evCopy := stored
		evCopy.WSKey = "" // never leak local absolute path over Comlink
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = disp.BroadcastWorkspaceBlackboard(ctx, evCopy)
		}()
	}
	return &stored, nil
}

func (wb *workspaceBus) resolveThreadTTLLocked(r *workspaceRoom, threadID string, reqTTL *int, explicitSilent bool) (effectiveTTL int, silent bool) {
	if explicitSilent {
		if threadID != "" {
			r.threadTTL[threadID] = 0
		}
		return 0, true
	}
	if threadID != "" {
		prev, exists := r.threadTTL[threadID]
		if exists {
			nextMax := prev - 1
			if nextMax < 0 {
				nextMax = 0
			}
			eff := nextMax
			if reqTTL != nil {
				c := clampTTLHops(*reqTTL)
				if c < eff {
					eff = c
				}
			}
			r.threadTTL[threadID] = eff
			return eff, eff == 0
		}
		eff := defaultThreadRootTTLHops
		if reqTTL != nil {
			eff = clampTTLHops(*reqTTL)
		}
		r.threadTTL[threadID] = eff
		return eff, eff == 0
	}
	if reqTTL != nil {
		eff := clampTTLHops(*reqTTL)
		return eff, eff == 0
	}
	return defaultThreadRootTTLHops, false
}

func (wb *workspaceBus) allowSoloWakeLocked(r *workspaceRoom, sender, recipientConv string, now time.Time, maxCap int, window time.Duration) bool {
	if maxCap <= 0 {
		maxCap = defaultPeerWakeCap
	}
	if window <= 0 {
		window = defaultPeerWakeWindow
	}
	key := sender + "->" + recipientConv
	cutoff := now.Add(-window)
	hist := r.soloWakeLog[key]
	kept := hist[:0]
	for _, ts := range hist {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= maxCap {
		r.soloWakeLog[key] = kept
		return false
	}
	kept = append(kept, now)
	r.soloWakeLog[key] = kept
	return true
}

// WorkspaceMessage appends a peer coordination message to the workspace bus,
// enforces monotonic ttl_hops (downgrading to silent at 0), and delivers to
// local swarms (external attributed board card + rate-limited wake), local solo
// sessions (marker bump + wake on request_reply/lease_request/Wake), and/or
// remote Comlink peers.
func (m *Manager) WorkspaceMessage(req WorkspaceMessageRequest) (*WorkspaceEvent, error) {
	if m == nil || m.wsBus == nil {
		return nil, errors.New("workspace bus unavailable")
	}
	text := strings.TrimSpace(req.Text)
	if text == "" {
		return nil, errors.New("message text is required")
	}
	to := strings.TrimSpace(req.To)
	if to == "" {
		to = "all"
	}
	intent, err := validateWorkspaceMessageIntent(req.Intent)
	if err != nil {
		return nil, err
	}
	cleanPaths, err := SanitizePathList(req.Paths)
	if err != nil {
		return nil, fmt.Errorf("invalid paths: %w", err)
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID)
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	fromSession, fromLabel := m.resolveCallerSessionIdentity(wsKey, req.SwarmID, req.CallerConvID, req.FromLabel)
	now := m.wsBus.now()

	evKind := WorkspaceEventMessage
	switch intent {
	case "lease_request":
		evKind = WorkspaceEventLeaseRequest
	case "lease_yielded":
		evKind = WorkspaceEventLeaseYielded
	}
	threadID := strings.TrimSpace(req.ThreadID)

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wsKey)
	if id.commonDir != "" || id.fingerprint != "" || id.branch != "" {
		m.wsBus.updateRoomRepoIdentityLocked(r, id, now)
	}
	effTTL, effSilent := m.wsBus.resolveThreadTTLLocked(r, threadID, req.TTLHops, req.Silent)
	stored, err := m.wsBus.appendEventLocked(r, WorkspaceEvent{
		Timestamp:       now,
		RepoFingerprint: r.repoFingerprint,
		Kind:            evKind,
		Intent:          intent,
		FromSession:     fromSession,
		FromHost:        "local",
		FromLabel:       fromLabel,
		ToSession:       to,
		ToMember:        normalizeMemberName(req.ToMember),
		ThreadID:        threadID,
		TTLHops:         effTTL,
		Silent:          effSilent,
		Paths:           cleanPaths,
		Body:            text,
		Branch:          nonEmpty(strings.TrimSpace(req.Branch), r.branch),
		CommitSHA:       nonEmpty(strings.TrimSpace(req.CommitSHA), r.headSHA),
		ArtifactRef:     req.ArtifactRef,
	})
	m.wsBus.mu.Unlock()
	if err != nil {
		return nil, err
	}

	m.notifyChange("workspace:"+wsKey, stored.Seq)
	m.deliverWorkspaceEventLocal(wsKey, stored, req.CallerConvID, req.RootConvID, req.Wake)
	m.deliverWorkspaceEventRemote(wsKey, stored)
	return &stored, nil
}

// deliverWorkspaceEventLocal routes ev to matching local swarms and local solo sessions.
// NEVER holds wb.mu while touching liveSwarm.mu or wakeRouter.
func (m *Manager) deliverWorkspaceEventLocal(wsKey string, ev WorkspaceEvent, senderConvID, senderRootConvID string, explicitWake bool) {
	m.deliverWorkspaceEventLocalDedup(wsKey, ev, senderConvID, senderRootConvID, explicitWake, make(map[string]struct{}), make(map[string]struct{}))
}

func (m *Manager) deliverWorkspaceEventLocalDedup(wsKey string, ev WorkspaceEvent, senderConvID, senderRootConvID string, explicitWake bool, seenSwarm, seenSolo map[string]struct{}) {
	if m == nil || m.wsBus == nil {
		return
	}
	to := strings.TrimSpace(ev.ToSession)
	if to == "" {
		to = "all"
	}
	// If explicitly addressed to a remote peer ("peer:..."), skip local delivery.
	if strings.HasPrefix(to, "peer:") {
		return
	}
	if seenSwarm == nil {
		seenSwarm = make(map[string]struct{})
	}
	if seenSolo == nil {
		seenSolo = make(map[string]struct{})
	}

	now := m.wsBus.now()
	isLocalSender := ev.FromHost == "" || ev.FromHost == "local"
	var targetSwarms []string
	var targetSolos []WorkspaceSoloSession
	var relatedWS []string

	m.wsBus.mu.Lock()
	var fromRoot string
	if isLocalSender {
		if fm, ok := m.wsBus.swarms[ev.FromSession]; ok {
			fromRoot = nonEmpty(fm.RootSwarmID, ev.FromSession)
		}
	}
	r := m.wsBus.rooms[wsKey]
	if r != nil {
		relatedWS = append(relatedWS, wsKey)
		if r.gitCommonDir != "" {
			for otherWK := range m.wsBus.byCommonDir[r.gitCommonDir] {
				if otherWK != wsKey {
					relatedWS = append(relatedWS, otherWK)
				}
			}
		}
		for _, wk := range relatedWS {
			rm := m.wsBus.rooms[wk]
			if rm == nil {
				continue
			}
			for sid := range rm.localSwarms {
				if sid == ev.FromSession {
					continue
				}
				if to != "all" && to != sid {
					continue
				}
				if to == "all" {
					// Broadcasts target peer root swarms only (depth == 0) and never bounce
					// a local child swarm's broadcast back to its own root swarm.
					targetRoot := sid
					if sm, ok := m.wsBus.swarms[sid]; ok {
						targetRoot = nonEmpty(sm.RootSwarmID, sid)
					}
					if targetRoot != sid {
						continue
					}
					if fromRoot != "" && targetRoot == fromRoot {
						continue
					}
				}
				if _, dup := seenSwarm[sid]; !dup {
					seenSwarm[sid] = struct{}{}
					targetSwarms = append(targetSwarms, sid)
				}
			}
			for _, s := range rm.solos {
				if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
					continue
				}
				if s.ConvID == senderConvID || (senderRootConvID != "" && (s.RootConvID == senderRootConvID || s.ConvID == senderRootConvID)) {
					continue
				}
				if s.SessionID == ev.FromSession {
					continue
				}
				if to != "all" && to != s.SessionID && to != s.ConvID {
					continue
				}
				if _, dup := seenSolo[s.ConvID]; !dup {
					seenSolo[s.ConvID] = struct{}{}
					targetSolos = append(targetSolos, cloneSoloSession(s))
				}
			}
		}
	}
	m.wsBus.mu.Unlock()

	sort.Strings(targetSwarms)
	// For local senders only, allow direct delivery to an active local swarm ID not yet registered in this room.
	// Inbound remote Comlink messages stay strictly scoped to rooms matching ev.RepoFingerprint.
	if isLocalSender && to != "all" && !strings.HasPrefix(to, "conv:") && len(targetSwarms) == 0 && to != ev.FromSession {
		if _, dup := seenSwarm[to]; !dup {
			if ls, err := m.getLiveShallow(to); err == nil && ls != nil && ls.active.Load() {
				seenSwarm[to] = struct{}{}
				targetSwarms = append(targetSwarms, to)
			}
		}
	}

	// 1. Local swarms: append attributed external notice & rate-limited wake (unless silent).
	for _, sid := range targetSwarms {
		ls, err := m.getLiveShallow(sid)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		if to == "all" && ls.depth > 0 {
			continue
		}
		var wk *wakeRequest
		ls.mu.Lock()
		if ls.state.Status == SwarmStatusActive {
			targetMemName := normalizeMemberName(ev.ToMember)
			if targetMemName == "" {
				targetMemName = RoleCoordinator
			}
			targetMem := ls.state.Members[targetMemName]
			if targetMem == nil || targetMem.State == MemberStateKilled {
				targetMemName = RoleCoordinator
				targetMem = ls.state.Members[RoleCoordinator]
			}
			hostTag := nonEmpty(ev.FromHost, "local")
			pathNote := ""
			if len(ev.Paths) > 0 {
				pathNote = " [paths: " + strings.Join(ev.Paths, ", ") + "]"
			}
			meta := map[string]string{
				"from_session":      ev.FromSession,
				"from_host":         hostTag,
				"ws_key":            wsKey,
				"intent":            ev.Intent,
				"thread_id":         ev.ThreadID,
				"ttl_hops":          strconv.Itoa(ev.TTLHops),
				"workspace_bus_seq": strconv.FormatUint(ev.Seq, 10),
			}
			channel := ""
			if ev.Silent {
				meta["silent"] = "true"
				channel = "contracts"
				if ev.Intent == "hazard" || ev.Kind == WorkspaceEventOverlapNotice {
					channel = "hazards"
				}
			}
			entry, _ := ls.appendBoardLocked(BoardEntry{
				Kind:     BoardKindSystem,
				Action:   "workspace_peer_message",
				Author:   "peer:" + ev.FromSession,
				Mentions: []string{targetMemName},
				Channel:  channel,
				Intent:   ev.Intent,
				ThreadID: ev.ThreadID,
				Text:     fmt.Sprintf("[workspace-peer %s (%s) intent=%s]%s %s", ev.FromSession, hostTag, nonEmpty(ev.Intent, "fyi"), pathNote, truncateText(ev.Body, 2000)),
				Meta:     meta,
			})
			_ = ls.flushDirtyLocked()

			// Key wake rate limiting on the authenticated host for remote senders so
			// rotating the untrusted FromSession suffix cannot bypass wake caps.
			wakeSenderKey := ev.FromSession
			if !isLocalSender {
				wakeSenderKey = "host:" + ev.FromHost
			}
			if !ev.Silent && targetMem != nil && targetMem.ConversationID != "" &&
				ls.allowPeerWakeLocked("peer:"+wakeSenderKey, targetMemName, now) {
				actionPrompt := fmt.Sprintf(
					"- External workspace peer %q (%s, intent=%s) sent message #%d%s: %s\n- Reply via `nex_workspace(action=\"message\", to=%q, intent=\"fyi\", text=\"...\")` (never mutate peer files without coordination).",
					ev.FromSession, hostTag, nonEmpty(ev.Intent, "fyi"), ev.Seq, pathNote, truncateText(ev.Body, 240), ev.FromSession,
				)
				wk = &wakeRequest{
					swarmID:      sid,
					memberName:   targetMemName,
					convID:       targetMem.ConversationID,
					modelEnum:    targetMem.ModelEnum,
					seq:          entry.Seq,
					reason:       fmt.Sprintf("workspace peer %s (%s)", ev.FromSession, nonEmpty(ev.Intent, "fyi")),
					actionPrompt: actionPrompt,
					urgentPeer:   ev.Intent == "request_reply" || ev.Intent == "lease_request",
				}
			}
		}
		ls.mu.Unlock()
		if wk != nil && m.waker != nil {
			m.waker.ScheduleEvent(*wk)
		}
		m.scheduleActiveConvsSync()
	}

	// 2. Local solo sessions: passive PreInvocation delivery is already armed by wsMarker.BusSeq;
	//    additionally wake via wakeRouter when !silent && (request_reply | lease_request | explicitWake).
	shouldWakeSolo := !ev.Silent && (ev.Intent == "request_reply" || ev.Intent == "lease_request" || explicitWake)
	if shouldWakeSolo && m.waker != nil && len(targetSolos) > 0 {
		m.mu.RLock()
		capCount := m.peerWakeCap
		window := m.peerWakeWindow
		m.mu.RUnlock()

		for _, solo := range targetSolos {
			if activeconv.IsSyntheticConvID(solo.ConvID) {
				continue
			}
			wakeSenderKey := ev.FromSession
			if !isLocalSender {
				wakeSenderKey = "host:" + ev.FromHost
			}
			m.wsBus.mu.Lock()
			rm := m.wsBus.rooms[solo.WSKey]
			allowed := rm != nil && m.wsBus.allowSoloWakeLocked(rm, wakeSenderKey, solo.ConvID, now, capCount, window)
			m.wsBus.mu.Unlock()
			if !allowed {
				continue
			}
			pathNote := ""
			if len(ev.Paths) > 0 {
				pathNote = " [paths: " + strings.Join(ev.Paths, ", ") + "]"
			}
			actionPrompt := fmt.Sprintf(
				"- Workspace peer %q (%s, intent=%s) sent message #%d%s: %s\n- Reply via `call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"message\",\"to\":%q,\"intent\":\"fyi\",\"text\":\"...\"})`.",
				ev.FromSession, nonEmpty(ev.FromHost, "local"), nonEmpty(ev.Intent, "fyi"), ev.Seq, pathNote, truncateText(ev.Body, 240), ev.FromSession,
			)
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:      "workspace:" + solo.WSKey,
				memberName:   solo.SessionID,
				convID:       solo.ConvID,
				seq:          ev.Seq,
				reason:       fmt.Sprintf("workspace peer %s (%s)", ev.FromSession, nonEmpty(ev.Intent, "fyi")),
				actionPrompt: actionPrompt,
				urgentPeer:   true,
			})
		}
	}
}

func (m *Manager) deliverWorkspaceEventRemote(wsKey string, ev WorkspaceEvent) {
	if m == nil || m.wsBus == nil || m.closing.Load() {
		return
	}
	disp := m.getWorkspaceMeshDispatcher()
	if disp == nil || ev.RepoFingerprint == "" {
		return
	}
	to := strings.TrimSpace(ev.ToSession)
	var peerPrefixes []string
	if strings.HasPrefix(to, "peer:") {
		parts := strings.SplitN(to, ":", 3)
		if len(parts) >= 2 && strings.TrimSpace(parts[1]) != "" {
			peerPrefixes = []string{strings.TrimSpace(parts[1])}
		}
	} else if to == "" || to == "all" {
		now := m.wsBus.now()
		m.wsBus.mu.Lock()
		for _, rs := range m.wsBus.remoteByFP[ev.RepoFingerprint] {
			if rs == nil || (!rs.ExpiresAt.IsZero() && !rs.ExpiresAt.After(now)) {
				continue
			}
			if rs.PeerPrefix != "" && !slices.Contains(peerPrefixes, rs.PeerPrefix) {
				peerPrefixes = append(peerPrefixes, rs.PeerPrefix)
			}
		}
		m.wsBus.mu.Unlock()
		sort.Strings(peerPrefixes)
	}
	if len(peerPrefixes) == 0 {
		return
	}
	evWire := ev
	evWire.WSKey = "" // never send local absolute paths across hosts
	if evWire.OriginMsgID == "" {
		evWire.OriginMsgID = randomWorkspaceID("wmsg")
	}
	for _, pfx := range peerPrefixes {
		targetPfx := pfx
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = disp.SendWorkspaceMessage(ctx, targetPfx, evWire)
		}()
	}
}

// WorkspaceRead reads persisted workspace events with optional filtering.
// Unfiltered reads advance LastReadSeq; filtered reads (Kind/Path/From set) NEVER advance LastReadSeq.
func (m *Manager) WorkspaceRead(req WorkspaceReadRequest) (*WorkspaceReadResult, error) {
	if m == nil || m.wsBus == nil {
		return nil, errors.New("workspace bus unavailable")
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID)
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	kindFilter := strings.ToLower(strings.TrimSpace(req.Kind))
	fromFilter := strings.TrimSpace(req.From)
	pathFilter := ""
	if strings.TrimSpace(req.Path) != "" {
		canon, _, err := SanitizePathPattern(req.Path)
		if err != nil {
			return nil, fmt.Errorf("invalid path filter: %w", err)
		}
		pathFilter = canon
	}
	isFiltered := kindFilter != "" || pathFilter != "" || fromFilter != ""

	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" && strings.TrimSpace(req.CallerConvID) != "" {
		if sid, ok := m.SwarmIDForConversation(req.CallerConvID); ok {
			swarmID = sid
		}
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wsKey)
	if !r.logLoaded {
		m.wsBus.loadRoomLogLocked(r)
	}
	appliedSince := req.SinceSeq
	if req.UnreadOnly && appliedSince == 0 {
		if req.CallerConvID != "" {
			if s := r.solos[req.CallerConvID]; s != nil && s.LastReadSeq > appliedSince {
				appliedSince = s.LastReadSeq
			}
		}
		if swarmID != "" {
			if sc := r.swarmCursors[swarmID]; sc > appliedSince {
				appliedSince = sc
			}
		}
	}

	var out []WorkspaceEvent
	for _, ev := range r.events {
		if ev.Kind == workspaceEventCompactionBoundary {
			continue
		}
		if ev.Seq <= appliedSince {
			continue
		}
		if kindFilter != "" && strings.ToLower(ev.Kind) != kindFilter && strings.ToLower(ev.Intent) != kindFilter {
			continue
		}
		if fromFilter != "" && ev.FromSession != fromFilter && ev.FromLabel != fromFilter {
			continue
		}
		if pathFilter != "" {
			if _, ok := pathsOverlapAny(pathFilter, ev.Paths); !ok {
				continue
			}
		}
		out = append(out, ev)
		if len(out) >= limit {
			break
		}
	}
	nextSince := appliedSince
	if len(out) > 0 {
		nextSince = out[len(out)-1].Seq
	} else if !isFiltered && r.busSeq > nextSince {
		nextSince = r.busSeq
	}
	cursorAdvanced := false
	if !isFiltered && nextSince > 0 {
		if req.CallerConvID != "" {
			if s := r.solos[req.CallerConvID]; s != nil && nextSince > s.LastReadSeq {
				s.LastReadSeq = nextSince
				cursorAdvanced = true
			}
		}
		if swarmID != "" && nextSince > r.swarmCursors[swarmID] {
			r.swarmCursors[swarmID] = nextSince
			cursorAdvanced = true
		}
	}
	headSeq := r.busSeq
	m.wsBus.mu.Unlock()

	return &WorkspaceReadResult{
		WSKey:          wsKey,
		HeadSeq:        headSeq,
		AppliedSince:   appliedSince,
		NextSinceSeq:   nextSince,
		CursorAdvanced: cursorAdvanced,
		Events:         out,
	}, nil
}

func cloneWorkspaceStatusReport(rep *WorkspaceStatusReport) *WorkspaceStatusReport {
	if rep == nil {
		return nil
	}
	cp := *rep
	cp.Swarms = slices.Clone(rep.Swarms)
	for i := range cp.Swarms {
		cp.Swarms[i].Leases = slices.Clone(cp.Swarms[i].Leases)
	}
	cp.Solos = slices.Clone(rep.Solos)
	for i := range cp.Solos {
		if rep.Solos[i].SoftClaims != nil {
			sc := make(map[string]SoftPathClaim, len(rep.Solos[i].SoftClaims))
			for k, v := range rep.Solos[i].SoftClaims {
				sc[k] = v
			}
			cp.Solos[i].SoftClaims = sc
		}
	}
	cp.Remotes = slices.Clone(rep.Remotes)
	for i := range cp.Remotes {
		cp.Remotes[i].WritePaths = slices.Clone(rep.Remotes[i].WritePaths)
		cp.Remotes[i].ReadPaths = slices.Clone(rep.Remotes[i].ReadPaths)
		cp.Remotes[i].SoftPaths = slices.Clone(rep.Remotes[i].SoftPaths)
	}
	cp.Leases = slices.Clone(rep.Leases)
	cp.DirtyFiles = slices.Clone(rep.DirtyFiles)
	for i := range cp.DirtyFiles {
		cp.DirtyFiles[i].Owners = slices.Clone(rep.DirtyFiles[i].Owners)
		if rep.DirtyFiles[i].LastTouchedAt != nil {
			t := *rep.DirtyFiles[i].LastTouchedAt
			cp.DirtyFiles[i].LastTouchedAt = &t
		}
	}
	cp.Notes = slices.Clone(rep.Notes)
	cp.PeerBlackboard = slices.Clone(rep.PeerBlackboard)
	return &cp
}

func cloneWorkspaceStatusReports(list []*WorkspaceStatusReport) []*WorkspaceStatusReport {
	out := make([]*WorkspaceStatusReport, len(list))
	for i, rep := range list {
		out[i] = cloneWorkspaceStatusReport(rep)
	}
	return out
}

func workspaceStatusCacheKey(wsKey string, includeDirty bool) string {
	return wsKey + "|dirty=" + strconv.FormatBool(includeDirty)
}

func (m *Manager) refreshWorkspaceStatusAsync(wsKey string, includeDirty bool, cacheKey string) {
	if m == nil || m.wsBus == nil {
		return
	}
	started := m.wsBus.spawnAsync(func() {
		defer func() {
			m.wsBus.mu.Lock()
			delete(m.wsBus.statusRefreshing, cacheKey)
			m.wsBus.mu.Unlock()
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		startEpoch := m.wsBus.stateEpoch.Load()
		inc := includeDirty
		rep, err := m.computeWorkspaceStatus(bgCtx, WorkspaceStatusRequest{
			WSKey:        wsKey,
			IncludeDirty: &inc,
		})
		if err != nil || rep == nil {
			return
		}
		m.wsBus.mu.Lock()
		if m.wsBus.stateEpoch.Load() == startEpoch {
			if m.wsBus.statusCache == nil {
				m.wsBus.statusCache = make(map[string]workspaceStatusCacheEntry)
			}
			m.wsBus.statusCache[cacheKey] = workspaceStatusCacheEntry{
				report:    cloneWorkspaceStatusReport(rep),
				fetchedAt: m.wsBus.now(),
				epoch:     startEpoch,
			}
		}
		m.wsBus.mu.Unlock()
	})
	if !started {
		m.wsBus.mu.Lock()
		delete(m.wsBus.statusRefreshing, cacheKey)
		m.wsBus.mu.Unlock()
	}
}

// WorkspaceStatus returns the merged live peer view for a workspace, including
// local active swarms (same wsKey + sibling linked worktrees sharing gitCommonDir),
// solo sessions, remote Comlink projections, active path leases, dirty-file owners,
// workspace notes, and sibling swarms' contract/hazard/interface_reservation entries.
// Uses TTL-cached stale-while-revalidate snapshots and async git/disk refreshes to
// avoid synchronous stalls on polling endpoints.
func (m *Manager) WorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	if m == nil || m.wsBus == nil {
		return nil, errors.New("workspace bus unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	wsKey := m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID)
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	includeDirty := true
	if req.IncludeDirty != nil {
		includeDirty = *req.IncludeDirty
	}

	useSnapshotCache := strings.TrimSpace(req.CallerConvID) == ""
	cacheKey := workspaceStatusCacheKey(wsKey, includeDirty)
	if useSnapshotCache {
		now := m.wsBus.now()
		m.wsBus.mu.Lock()
		curEpoch := m.wsBus.stateEpoch.Load()
		if ent, ok := m.wsBus.statusCache[cacheKey]; ok && ent.report != nil && ent.epoch == curEpoch {
			age := now.Sub(ent.fetchedAt)
			if age < workspaceSnapshotCacheTTL {
				cp := cloneWorkspaceStatusReport(ent.report)
				m.wsBus.mu.Unlock()
				return cp, nil
			}
			if age < workspaceSnapshotStaleTTL {
				cp := cloneWorkspaceStatusReport(ent.report)
				shouldRefresh := !m.wsBus.statusRefreshing[cacheKey]
				if shouldRefresh {
					if m.wsBus.statusRefreshing == nil {
						m.wsBus.statusRefreshing = make(map[string]bool)
					}
					m.wsBus.statusRefreshing[cacheKey] = true
				}
				m.wsBus.mu.Unlock()
				if shouldRefresh {
					m.refreshWorkspaceStatusAsync(wsKey, includeDirty, cacheKey)
				}
				return cp, nil
			}
		}
		m.wsBus.mu.Unlock()
	}

	startEpoch := m.wsBus.stateEpoch.Load()
	reqCopy := req
	reqCopy.WSKey = wsKey
	rep, err := m.computeWorkspaceStatus(ctx, reqCopy)
	if err != nil {
		return nil, err
	}
	if useSnapshotCache && rep != nil {
		m.wsBus.mu.Lock()
		if m.wsBus.stateEpoch.Load() == startEpoch {
			if m.wsBus.statusCache == nil {
				m.wsBus.statusCache = make(map[string]workspaceStatusCacheEntry)
			}
			m.wsBus.statusCache[cacheKey] = workspaceStatusCacheEntry{
				report:    cloneWorkspaceStatusReport(rep),
				fetchedAt: m.wsBus.now(),
				epoch:     startEpoch,
			}
		}
		m.wsBus.mu.Unlock()
	}
	return rep, nil
}

func (m *Manager) computeWorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	wsKey := req.WSKey
	if wsKey == "" {
		wsKey = m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID)
	}
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	id := m.wsBus.resolveRepoIdentity(ctx, wsKey, repoIdentityTimeout)
	now := m.wsBus.now()

	var (
		gitCommonDir   string
		repoFP         string
		branch         string
		headSHA        string
		version        uint64
		busSeq         uint64
		updatedAt      time.Time
		solos          []WorkspaceSoloSession
		remotes        []RemoteWorkspaceSession
		recentTouches  []recentPathTouch
		notes          []WorkspaceEvent
		localSwarmIDs  []string
		siblingWSKeys  []string
		callerLastRead uint64
		unreadCount    int
	)

	callerSwarmID := ""
	if strings.TrimSpace(req.CallerConvID) != "" {
		callerSwarmID, _ = m.SwarmIDForConversation(req.CallerConvID)
	}

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wsKey)
	if id.commonDir != "" || id.fingerprint != "" || id.branch != "" {
		m.wsBus.updateRoomRepoIdentityLocked(r, id, now)
	}
	gitCommonDir = r.gitCommonDir
	repoFP = r.repoFingerprint
	branch = r.branch
	headSHA = r.headSHA
	version = r.version
	busSeq = r.busSeq
	updatedAt = r.updatedAt

	if req.CallerConvID != "" {
		if s := r.solos[req.CallerConvID]; s != nil {
			callerLastRead = s.LastReadSeq
		}
	}
	if callerSwarmID != "" && r.swarmCursors[callerSwarmID] > callerLastRead {
		callerLastRead = r.swarmCursors[callerSwarmID]
	}

	for _, ev := range r.events {
		if ev.Kind == workspaceEventCompactionBoundary {
			continue
		}
		if ev.Seq > callerLastRead {
			unreadCount++
		}
		if ev.Kind == WorkspaceEventNote {
			notes = append(notes, ev)
		}
	}
	if len(notes) > 50 {
		notes = notes[len(notes)-50:]
	}

	seenSwarm := make(map[string]struct{})
	for sid := range r.localSwarms {
		seenSwarm[sid] = struct{}{}
		localSwarmIDs = append(localSwarmIDs, sid)
	}
	for _, s := range r.solos {
		if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
			continue
		}
		solos = append(solos, cloneSoloSession(s))
	}
	recentTouches = snapshotRecentTouchesLocked(r, now)
	if gitCommonDir != "" {
		for otherWK := range m.wsBus.byCommonDir[gitCommonDir] {
			if otherWK == wsKey {
				continue
			}
			siblingWSKeys = append(siblingWSKeys, otherWK)
			if otherRoom := m.wsBus.rooms[otherWK]; otherRoom != nil {
				for sid := range otherRoom.localSwarms {
					if _, dup := seenSwarm[sid]; !dup {
						seenSwarm[sid] = struct{}{}
						localSwarmIDs = append(localSwarmIDs, sid)
					}
				}
			}
		}
	}
	if repoFP != "" {
		for _, rs := range m.wsBus.remoteByFP[repoFP] {
			if rs == nil || (!rs.ExpiresAt.IsZero() && !rs.ExpiresAt.After(now)) {
				continue
			}
			remotes = append(remotes, cloneRemoteSession(rs))
		}
	}
	m.wsBus.mu.Unlock()

	sort.Strings(localSwarmIDs)
	sort.Strings(siblingWSKeys)
	sort.Slice(solos, func(i, j int) bool { return solos[i].SessionID < solos[j].SessionID })
	sort.Slice(remotes, func(i, j int) bool { return remotes[i].FullSessionID < remotes[j].FullSessionID })

	allWSKeys := append([]string{wsKey}, siblingWSKeys...)
	leases := m.pathIndex.Snapshot([]string{wsKey})
	allLeases := m.pathIndex.Snapshot(allWSKeys)
	leasesBySwarm := make(map[string][]ActivePathLease)
	for _, l := range allLeases {
		leasesBySwarm[l.SwarmID] = append(leasesBySwarm[l.SwarmID], l)
	}

	// Collect local swarm details + peer blackboard entries lock-by-lock (zero nested locks).
	var swarmPeers []WorkspaceSwarmPeer
	var bbLayers [][]BlackboardEntry
	for _, sid := range localSwarmIDs {
		ls, err := m.getLiveShallow(sid)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.state.Status != SwarmStatusActive {
			ls.mu.RUnlock()
			continue
		}
		rootID := ls.state.SwarmID
		if ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
			rootID = ls.state.Lineage.RootSwarmID
		}
		peerWS := wsKey
		isIsolated := true
		for _, u := range ls.state.WorkspaceURIs {
			nk := activeconv.NormalizeWorkspaceKey(u)
			if nk == wsKey {
				peerWS = nk
				isIsolated = false
				break
			}
			if nk != "" {
				peerWS = nk
			}
		}
		activeTasks := 0
		for _, t := range ls.state.Tasks {
			if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				activeTasks++
			}
		}
		activeMembers := 0
		for _, mem := range ls.state.Members {
			if mem != nil && mem.State != MemberStateKilled {
				activeMembers++
			}
		}
		peer := WorkspaceSwarmPeer{
			SwarmID:          ls.state.SwarmID,
			RootSwarmID:      rootID,
			Title:            ls.state.Title,
			Goal:             truncateText(ls.state.GoalPurpose, 200),
			WSKey:            peerWS,
			IsolatedWorktree: isIsolated,
			ActiveTasks:      activeTasks,
			ActiveMembers:    activeMembers,
			Leases:           leasesBySwarm[ls.state.SwarmID],
		}
		ls.mu.RUnlock()

		if isIsolated && peerWS != "" {
			sibID := m.wsBus.resolveRepoIdentity(ctx, peerWS, 80*time.Millisecond)
			peer.Branch = sibID.branch
		} else {
			peer.Branch = branch
		}
		swarmPeers = append(swarmPeers, peer)

		if bb, bErr := ls.getOrInitBlackboard(); bErr == nil && bb != nil {
			entries := bb.SnapshotForKinds(BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation)
			if len(entries) > 0 {
				bbLayers = append(bbLayers, entries)
			}
		}
	}
	var peerBB []BlackboardEntry
	if len(bbLayers) > 0 {
		peerBB = MergeAncestorEntries(BlackboardQuery{Limit: 100}, bbLayers...)
	}

	includeDirty := true
	if req.IncludeDirty != nil {
		includeDirty = *req.IncludeDirty
	}
	var dirtyFiles []WorkspaceDirtyFile
	var dirtyUnmerged bool
	if includeDirty && wsKey != "" {
		dPaths, hasUnmerged, dErr := m.wsBus.cachedDirtyPaths(ctx, wsKey)
		if dErr == nil {
			dirtyUnmerged = hasUnmerged
			if len(dPaths) > 0 {
				recentTouches = append(recentTouches, m.collectSettledPathTouches(wsKey, now)...)
			}
			for _, dp := range dPaths {
				owners, scope, touchedAt := m.attributePathOwners(wsKey, dp, siblingWSKeys, solos, remotes, recentTouches)
				dirtyFiles = append(dirtyFiles, WorkspaceDirtyFile{
					Path:          dp,
					Owners:        owners,
					Scope:         scope,
					LastTouchedAt: touchedAt,
				})
			}
		}
	}

	return &WorkspaceStatusReport{
		WSKey:           wsKey,
		GitCommonDir:    gitCommonDir,
		RepoFingerprint: repoFP,
		Branch:          branch,
		HeadSHA:         headSHA,
		Version:         version,
		BusSeq:          busSeq,
		UnreadCount:     unreadCount,
		Swarms:          swarmPeers,
		Solos:           solos,
		Remotes:         remotes,
		Leases:          leases,
		DirtyFiles:      dirtyFiles,
		DirtyUnmerged:   dirtyUnmerged,
		Notes:           notes,
		PeerBlackboard:  peerBB,
		UpdatedAt:       updatedAt,
	}, nil
}

func soloOwnerTag(s *WorkspaceSoloSession) string {
	if s == nil {
		return ""
	}
	if s.Label != "" {
		return s.SessionID + " (" + s.Label + ")"
	}
	return s.SessionID
}

func recordRecentTouchLocked(r *workspaceRoom, rawPath, owner string, touchedAt time.Time, exactEdit bool, now time.Time) {
	if r == nil || owner == "" {
		return
	}
	canon, _, err := SanitizePathPattern(rawPath)
	if err != nil || canon == "" {
		return
	}
	if touchedAt.IsZero() {
		touchedAt = now
	}
	if !touchedAt.Add(defaultRecentTouchTTL).After(now) {
		return
	}
	if r.recentTouches == nil {
		r.recentTouches = make(map[string]recentPathTouch)
	}
	if prev, ok := r.recentTouches[canon]; ok {
		if prev.TouchedAt.After(touchedAt) {
			return
		}
		if prev.TouchedAt.Equal(touchedAt) && prev.ExactEdit && !exactEdit {
			return
		}
	} else if len(r.recentTouches) >= maxRecentTouchesPerRoom {
		var oldestKey string
		var oldestTime time.Time
		for k, v := range r.recentTouches {
			if !v.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
				delete(r.recentTouches, k)
				continue
			}
			if oldestKey == "" || v.TouchedAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.TouchedAt
			}
		}
		if len(r.recentTouches) >= maxRecentTouchesPerRoom && oldestKey != "" {
			delete(r.recentTouches, oldestKey)
		}
	}
	r.recentTouches[canon] = recentPathTouch{
		Path:      canon,
		Owner:     owner,
		TouchedAt: touchedAt,
		ExactEdit: exactEdit,
	}
}

func snapshotRecentTouchesLocked(r *workspaceRoom, now time.Time) []recentPathTouch {
	if r == nil || len(r.recentTouches) == 0 {
		return nil
	}
	out := make([]recentPathTouch, 0, len(r.recentTouches))
	for _, rt := range r.recentTouches {
		if rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
			out = append(out, rt)
		}
	}
	return out
}

// collectSettledPathTouches gathers recently updated non-worktree task owned_paths
// across local swarms matching wsKey (active or recently terminal within defaultRecentTouchTTL)
// lock-by-lock without holding Manager.mu, liveSwarm.mu, or wb.mu simultaneously.
func (m *Manager) collectSettledPathTouches(wsKey string, now time.Time) []recentPathTouch {
	if m == nil || wsKey == "" {
		return nil
	}
	cutoff := now.Add(-defaultRecentTouchTTL)
	m.mu.RLock()
	candidates := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil {
			candidates = append(candidates, ls)
		}
	}
	m.mu.RUnlock()

	var out []recentPathTouch
	for _, ls := range candidates {
		ls.mu.RLock()
		st := ls.state
		if st == nil || (!st.UpdatedAt.IsZero() && !st.UpdatedAt.After(cutoff)) {
			ls.mu.RUnlock()
			continue
		}
		matchesWS := false
		for _, u := range st.WorkspaceURIs {
			if activeconv.NormalizeWorkspaceKey(u) == wsKey {
				matchesWS = true
				break
			}
		}
		if !matchesWS {
			ls.mu.RUnlock()
			continue
		}
		for _, t := range st.Tasks {
			if t == nil || t.ReadOnly || len(t.OwnedPaths) == 0 {
				continue
			}
			switch t.Status {
			case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate:
				continue
			}
			if t.Assignee != "" {
				if mem := st.Members[t.Assignee]; mem != nil && mem.WorkspaceMode == WorkspaceWorktree {
					continue
				}
			}
			ts := t.UpdatedAt
			if ts.IsZero() {
				ts = st.UpdatedAt
			}
			if !ts.After(cutoff) {
				continue
			}
			owner := st.SwarmID
			if t.Assignee != "" {
				owner = st.SwarmID + "/@" + t.Assignee
			}
			for _, raw := range t.OwnedPaths {
				canon, _, err := SanitizePathPattern(raw)
				if err != nil || canon == "" {
					continue
				}
				out = append(out, recentPathTouch{
					Path:      canon,
					Owner:     owner,
					TouchedAt: ts,
					ExactEdit: false,
				})
			}
		}
		ls.mu.RUnlock()
	}
	return out
}

func matchRecentTouches(canon string, touches []recentPathTouch, now time.Time) ([]string, *time.Time) {
	var (
		bestOwners []string
		bestTime   time.Time
		bestExact  bool
	)
	for _, rt := range touches {
		if rt.Owner == "" || !rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
			continue
		}
		if !canonicalPathsOverlap(canon, rt.Path) {
			continue
		}
		if len(bestOwners) == 0 || rt.TouchedAt.After(bestTime) || (rt.TouchedAt.Equal(bestTime) && rt.ExactEdit && !bestExact) {
			bestOwners = []string{rt.Owner}
			bestTime = rt.TouchedAt
			bestExact = rt.ExactEdit
			continue
		}
		if rt.TouchedAt.Equal(bestTime) && rt.ExactEdit == bestExact && !slices.Contains(bestOwners, rt.Owner) {
			bestOwners = append(bestOwners, rt.Owner)
		}
	}
	if len(bestOwners) == 0 {
		return nil, nil
	}
	sort.Strings(bestOwners)
	tCopy := bestTime
	return bestOwners, &tCopy
}

func (m *Manager) attributePathOwners(wsKey, relPath string, siblingWSKeys []string, solos []WorkspaceSoloSession, remotes []RemoteWorkspaceSession, recentTouches []recentPathTouch) ([]string, string, *time.Time) {
	var owners []string
	scope := ""
	addOwner := func(o, s string) {
		if o != "" && !slices.Contains(owners, o) {
			owners = append(owners, o)
		}
		if scope == "" {
			scope = s
		}
	}

	canon, _, err := SanitizePathPattern(relPath)
	if err != nil {
		return []string{"unattributed"}, "unattributed", nil
	}
	for _, l := range m.pathIndex.MatchPath(wsKey, canon) {
		tag := l.SwarmID
		if l.Assignee != "" {
			tag = l.SwarmID + "/@" + l.Assignee
		}
		addOwner(tag, "local_hard")
	}
	now := m.wsBus.now()
	for _, s := range solos {
		for p, claim := range s.SoftClaims {
			if !claim.ExpiresAt.IsZero() && !claim.ExpiresAt.After(now) {
				continue
			}
			if canonicalPathsOverlap(canon, p) {
				addOwner(soloOwnerTag(&s), "local_soft")
				break
			}
		}
	}
	for _, sibWK := range siblingWSKeys {
		for _, l := range m.pathIndex.MatchPath(sibWK, canon) {
			tag := l.SwarmID + " (worktree)"
			addOwner(tag, "isolated_worktree")
		}
	}
	for _, rs := range remotes {
		if _, ok := pathsOverlapAny(canon, rs.WritePaths); ok {
			addOwner(rs.FullSessionID, "remote_host")
			continue
		}
		if _, ok := pathsOverlapAny(canon, rs.SoftPaths); ok {
			addOwner(rs.FullSessionID, "remote_host")
		}
	}
	if len(owners) == 0 {
		if lastOwners, touchedAt := matchRecentTouches(canon, recentTouches, now); len(lastOwners) > 0 {
			return lastOwners, "last_touched", touchedAt
		}
		return []string{"unattributed"}, "unattributed", nil
	}
	return owners, scope, nil
}

func (m *Manager) computeActiveWorkspaces(ctx context.Context, bypassStatusCache bool) []*WorkspaceStatusReport {
	now := m.wsBus.now()
	var keys []string
	m.wsBus.mu.Lock()
	for wk, r := range m.wsBus.rooms {
		if r == nil {
			continue
		}
		if len(r.localSwarms) > 0 || m.wsBus.countActiveSolosLocked(r, now) > 0 || m.wsBus.countActiveRemotesForFPLocked(r.repoFingerprint, now) > 0 {
			keys = append(keys, wk)
		}
	}
	m.wsBus.mu.Unlock()
	sort.Strings(keys)
	if len(keys) == 0 {
		return []*WorkspaceStatusReport{}
	}
	fetchOne := func(key string) (*WorkspaceStatusReport, error) {
		if bypassStatusCache {
			return m.computeWorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: key})
		}
		return m.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: key})
	}
	if len(keys) == 1 {
		rep, err := fetchOne(keys[0])
		if err != nil || rep == nil {
			return []*WorkspaceStatusReport{}
		}
		return []*WorkspaceStatusReport{rep}
	}

	results := make([]*WorkspaceStatusReport, len(keys))
	workers := listWorkspacesWorkers
	if len(keys) < workers {
		workers = len(keys)
	}
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for i, wk := range keys {
		wg.Add(1)
		go func(idx int, key string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if rep, err := fetchOne(key); err == nil && rep != nil {
				results[idx] = rep
			}
		}(i, wk)
	}
	wg.Wait()

	out := make([]*WorkspaceStatusReport, 0, len(keys))
	for _, rep := range results {
		if rep != nil {
			out = append(out, rep)
		}
	}
	return out
}

func (m *Manager) refreshListActiveWorkspacesAsync() {
	if m == nil || m.wsBus == nil {
		return
	}
	started := m.wsBus.spawnAsync(func() {
		defer m.wsBus.listRefreshing.Store(false)
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		startEpoch := m.wsBus.stateEpoch.Load()
		out := m.computeActiveWorkspaces(bgCtx, true)
		m.wsBus.mu.Lock()
		if m.wsBus.stateEpoch.Load() == startEpoch {
			m.wsBus.listCache = workspaceListCacheEntry{
				reports:   cloneWorkspaceStatusReports(out),
				fetchedAt: m.wsBus.now(),
				epoch:     startEpoch,
				hasValue:  true,
			}
		}
		m.wsBus.mu.Unlock()
	})
	if !started {
		m.wsBus.listRefreshing.Store(false)
	}
}

// ListActiveWorkspaces returns status summaries for every currently active workspace room
// using TTL-cached stale-while-revalidate async snapshots so polling GET /api/workspaces
// never stalls on synchronous git/disk calls.
func (m *Manager) ListActiveWorkspaces(ctx context.Context) ([]*WorkspaceStatusReport, error) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now := m.wsBus.now()
	m.wsBus.mu.Lock()
	curEpoch := m.wsBus.stateEpoch.Load()
	if m.wsBus.listCache.hasValue && m.wsBus.listCache.epoch == curEpoch {
		age := now.Sub(m.wsBus.listCache.fetchedAt)
		if age < workspaceSnapshotCacheTTL {
			out := cloneWorkspaceStatusReports(m.wsBus.listCache.reports)
			m.wsBus.mu.Unlock()
			return out, nil
		}
		if age < workspaceSnapshotStaleTTL {
			out := cloneWorkspaceStatusReports(m.wsBus.listCache.reports)
			shouldRefresh := m.wsBus.listRefreshing.CompareAndSwap(false, true)
			m.wsBus.mu.Unlock()
			if shouldRefresh {
				m.refreshListActiveWorkspacesAsync()
			}
			return out, nil
		}
	}
	m.wsBus.mu.Unlock()

	startEpoch := m.wsBus.stateEpoch.Load()
	out := m.computeActiveWorkspaces(ctx, false)
	m.wsBus.mu.Lock()
	if m.wsBus.stateEpoch.Load() == startEpoch {
		m.wsBus.listCache = workspaceListCacheEntry{
			reports:   cloneWorkspaceStatusReports(out),
			fetchedAt: m.wsBus.now(),
			epoch:     startEpoch,
			hasValue:  true,
		}
	}
	m.wsBus.mu.Unlock()
	return out, nil
}

// --- PostToolUse Advisory Edit Tracking ---

func matchLongestWorkspaceKey(editedPath string, wsPaths []string) (wsKey, relPath string) {
	canonEdit := activeconv.NormalizeWorkspaceKey(editedPath)
	if canonEdit == "" || !strings.HasPrefix(canonEdit, "/") {
		return "", ""
	}
	var bestWS string
	for _, rawWS := range wsPaths {
		wk := activeconv.NormalizeWorkspaceKey(rawWS)
		if wk == "" {
			continue
		}
		if wk == "/" || canonEdit == wk || strings.HasPrefix(canonEdit, wk+"/") {
			if len(wk) > len(bestWS) {
				bestWS = wk
			}
		}
	}
	if bestWS == "" {
		return "", ""
	}
	rel := strings.TrimPrefix(canonEdit, bestWS)
	rel = strings.TrimPrefix(rel, "/")
	if rel == "" {
		rel = "."
	}
	return bestWS, rel
}

// RecordFileEdit records a completed file edit (from PostToolUse) and returns an
// advisory-only FileEditAdvisory when the edit overlaps a peer's hard lease, soft
// claim, sibling isolated worktree, or remote Comlink peer claim (never blocking edits).
func (m *Manager) RecordFileEdit(req FileEditHookRequest) (*FileEditAdvisory, error) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	convID := strings.TrimSpace(req.ConversationID)
	if activeconv.IsSyntheticConvID(convID) || strings.TrimSpace(req.EditedPath) == "" {
		return nil, nil
	}
	wsKey, rawRel := matchLongestWorkspaceKey(req.EditedPath, req.WorkspacePaths)
	if wsKey == "" {
		return nil, nil
	}
	relPath, _, err := SanitizePathPattern(rawRel)
	if err != nil || relPath == "" {
		return nil, nil
	}
	rootConvID := strings.TrimSpace(req.RootConversationID)
	now := m.wsBus.now()

	// Fast cached repo identity lookup (40ms cap on cold miss).
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, hookRepoIdentityTimeout)

	// Inspect caller's active swarm memberships (lock-by-lock, never holding wb.mu).
	mems := m.MembershipsForConversation(convID)
	callerSwarmIDs := make(map[string]string) // swarmID -> memberName
	callerActiveTasks := make(map[leaseKey]struct{})
	callerAncestorTasks := make(map[leaseKey]struct{})
	var callerOwnedPaths []string
	callerHasActiveInheritTask := false
	callerIsWorktree := false
	primarySwarmID := ""
	primaryMemberName := ""

	for _, cm := range mems {
		ls, lErr := m.getLiveShallow(cm.SwarmID)
		if lErr != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.state.Status != SwarmStatusActive {
			ls.mu.RUnlock()
			continue
		}
		mem := ls.state.Members[cm.MemberName]
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.RUnlock()
			continue
		}
		matchesWS := false
		for _, u := range ls.state.WorkspaceURIs {
			if activeconv.NormalizeWorkspaceKey(u) == wsKey {
				matchesWS = true
				break
			}
		}
		if mem.Worktree != nil && activeconv.NormalizeWorkspaceKey(mem.Worktree.Path) == wsKey {
			matchesWS = true
			callerIsWorktree = true
		}
		if !matchesWS {
			ls.mu.RUnlock()
			continue
		}
		callerSwarmIDs[cm.SwarmID] = cm.MemberName
		if primarySwarmID == "" {
			primarySwarmID = cm.SwarmID
			primaryMemberName = cm.MemberName
		}
		if ls.state.Lineage != nil {
			for _, anc := range ls.state.Lineage.AncestorTasks {
				callerAncestorTasks[leaseKey{SwarmID: anc.SwarmID, TaskName: anc.TaskName}] = struct{}{}
			}
			if ls.state.Lineage.ParentSwarmID != "" && ls.state.Lineage.ParentTaskName != "" {
				callerAncestorTasks[leaseKey{SwarmID: ls.state.Lineage.ParentSwarmID, TaskName: ls.state.Lineage.ParentTaskName}] = struct{}{}
			}
		}
		for _, t := range ls.state.Tasks {
			if t == nil || t.Assignee != cm.MemberName {
				continue
			}
			if t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed {
				callerActiveTasks[leaseKey{SwarmID: cm.SwarmID, TaskName: t.Name}] = struct{}{}
				if t.Status == TaskStatusActive && mem.WorkspaceMode != WorkspaceWorktree && len(t.OwnedPaths) > 0 {
					callerHasActiveInheritTask = true
					callerOwnedPaths = append(callerOwnedPaths, t.OwnedPaths...)
				}
			}
		}
		ls.mu.RUnlock()
	}

	isEnrolled := len(callerSwarmIDs) > 0
	outsideOwned := false
	if isEnrolled && callerHasActiveInheritTask && !pathCoveredByEnvelope(relPath, callerOwnedPaths) {
		outsideOwned = true
	}

	// Upsert soft claim for solo sessions OR out-of-lease/worktree enrolled worker touches.
	callerKey := convID
	callerSessionID := "conv:" + shortStr(convID, 8)
	callerDisplay := callerSessionID
	broadcastSessionID := ""
	var siblingWSKeys []string
	var localSolos []WorkspaceSoloSession
	var siblingSolos []WorkspaceSoloSession
	var remotes []RemoteWorkspaceSession
	var roomBranch string

	m.wsBus.mu.Lock()
	r := m.wsBus.ensureRoomLocked(wsKey)
	if id.commonDir != "" || id.fingerprint != "" || id.branch != "" {
		m.wsBus.updateRoomRepoIdentityLocked(r, id, now)
	}
	roomBranch = r.branch

	if !isEnrolled || outsideOwned || callerIsWorktree {
		s := r.solos[convID]
		if s == nil {
			s = &WorkspaceSoloSession{
				SessionID:  m.wsBus.allocateSoloSessionIDLocked(r, convID),
				ConvID:     convID,
				WSKey:      wsKey,
				SoftClaims: make(map[string]SoftPathClaim),
			}
			r.solos[convID] = s
		}
		if rootConvID != "" {
			s.RootConvID = rootConvID
		}
		if (outsideOwned || callerIsWorktree) && primarySwarmID != "" {
			s.Label = primarySwarmID + "/" + primaryMemberName
		}
		if r.branch != "" {
			s.Branch = r.branch
		}
		s.LastActiveAt = now
		if s.ExpiresAt.Before(now.Add(defaultSoloSessionTTL)) {
			s.ExpiresAt = now.Add(defaultSoloSessionTTL)
		}
		if s.SoftClaims == nil {
			s.SoftClaims = make(map[string]SoftPathClaim)
		}
		s.SoftClaims[relPath] = SoftPathClaim{
			Path:      relPath,
			Source:    "post_tool_use",
			UpdatedAt: now,
			ExpiresAt: now.Add(defaultSoloSessionTTL),
		}
		r.version++
		r.updatedAt = now
		m.wsBus.syncRoomMarkerLocked(r, now)
		broadcastSessionID = s.SessionID
		callerSessionID = s.SessionID
		callerDisplay = s.SessionID
		if s.Label != "" {
			callerDisplay = s.Label
		}
		recordRecentTouchLocked(r, relPath, soloOwnerTag(s), now, true, now)
	} else {
		callerKey = primarySwarmID + "/" + primaryMemberName
		callerSessionID = primarySwarmID
		callerDisplay = primarySwarmID + "/@" + primaryMemberName
		recordRecentTouchLocked(r, relPath, callerDisplay, now, true, now)
	}

	for _, s := range r.solos {
		if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
			continue
		}
		localSolos = append(localSolos, cloneSoloSession(s))
	}
	if r.gitCommonDir != "" {
		for otherWK := range m.wsBus.byCommonDir[r.gitCommonDir] {
			if otherWK == wsKey {
				continue
			}
			siblingWSKeys = append(siblingWSKeys, otherWK)
			if otherRoom := m.wsBus.rooms[otherWK]; otherRoom != nil {
				for _, s := range otherRoom.solos {
					if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
						continue
					}
					siblingSolos = append(siblingSolos, cloneSoloSession(s))
				}
			}
		}
	}
	if r.repoFingerprint != "" {
		for _, rs := range m.wsBus.remoteByFP[r.repoFingerprint] {
			if rs == nil || (!rs.ExpiresAt.IsZero() && !rs.ExpiresAt.After(now)) {
				continue
			}
			remotes = append(remotes, cloneRemoteSession(rs))
		}
	}
	m.wsBus.mu.Unlock()

	if broadcastSessionID != "" {
		m.scheduleWorkspaceLeaseBroadcast(wsKey, broadcastSessionID)
	}

	// Evaluate overlaps (holding NO locks except leaf locks on pathIndex/wb individually).
	var overlaps []FileEditOverlap
	seenOverlap := make(map[string]struct{})
	addOverlap := func(ov FileEditOverlap) {
		k := ov.Scope + "|" + ov.SessionID + "|" + ov.TaskName + "|" + ov.Path
		if _, dup := seenOverlap[k]; dup {
			return
		}
		seenOverlap[k] = struct{}{}
		overlaps = append(overlaps, ov)
	}

	isLeaseSelfExempt := func(l ActivePathLease) bool {
		lk := leaseKey{SwarmID: l.SwarmID, TaskName: l.TaskName}
		if _, own := callerActiveTasks[lk]; own {
			return true
		}
		if _, anc := callerAncestorTasks[lk]; anc {
			return true
		}
		if memName, inSwarm := callerSwarmIDs[l.SwarmID]; inSwarm && l.Assignee == memName {
			return true
		}
		return false
	}

	isSoloSelfExempt := func(s WorkspaceSoloSession) bool {
		if s.ConvID == convID {
			return true
		}
		if rootConvID != "" && (s.RootConvID == rootConvID || s.ConvID == rootConvID) {
			return true
		}
		if s.RootConvID != "" && s.RootConvID == convID {
			return true
		}
		// Exempt soft touch recorded by the same swarm on the same active task.
		for sid, memName := range callerSwarmIDs {
			if s.Label == sid+"/"+memName {
				return true
			}
		}
		return false
	}

	// 1. Same-workspace hard leases.
	for _, l := range m.pathIndex.MatchPath(wsKey, relPath) {
		if isLeaseSelfExempt(l) {
			continue
		}
		addOverlap(FileEditOverlap{
			Scope:      "local_hard",
			SessionID:  l.SwarmID,
			SwarmID:    l.SwarmID,
			SwarmTitle: m.wsBus.SwarmTitle(l.SwarmID),
			TaskName:   l.TaskName,
			Assignee:   l.Assignee,
			Branch:     roomBranch,
			Path:       l.Path,
			Mode:       l.Mode,
			ReviewPin:  l.ReviewPin,
		})
	}

	// 2. Same-workspace soft claims.
	for _, s := range localSolos {
		if isSoloSelfExempt(s) {
			continue
		}
		for p, claim := range s.SoftClaims {
			if !claim.ExpiresAt.IsZero() && !claim.ExpiresAt.After(now) {
				continue
			}
			if canonicalPathsOverlap(relPath, p) {
				addOverlap(FileEditOverlap{
					Scope:     "local_soft",
					SessionID: s.SessionID,
					Label:     s.Label,
					Branch:    s.Branch,
					Path:      p,
				})
				break
			}
		}
	}

	// 3. Same-host isolated linked worktrees sharing gitCommonDir.
	sort.Strings(siblingWSKeys)
	for _, sibWK := range siblingWSKeys {
		sibBranch := ""
		m.wsBus.mu.Lock()
		if sr := m.wsBus.rooms[sibWK]; sr != nil {
			sibBranch = sr.branch
		}
		m.wsBus.mu.Unlock()
		for _, l := range m.pathIndex.MatchPath(sibWK, relPath) {
			if isLeaseSelfExempt(l) {
				continue
			}
			addOverlap(FileEditOverlap{
				Scope:      "isolated_worktree",
				SessionID:  l.SwarmID,
				SwarmID:    l.SwarmID,
				SwarmTitle: m.wsBus.SwarmTitle(l.SwarmID),
				TaskName:   l.TaskName,
				Assignee:   l.Assignee,
				Branch:     sibBranch,
				Path:       l.Path,
				Mode:       l.Mode,
				ReviewPin:  l.ReviewPin,
			})
		}
	}
	for _, s := range siblingSolos {
		if isSoloSelfExempt(s) {
			continue
		}
		for p, claim := range s.SoftClaims {
			if !claim.ExpiresAt.IsZero() && !claim.ExpiresAt.After(now) {
				continue
			}
			if canonicalPathsOverlap(relPath, p) {
				addOverlap(FileEditOverlap{
					Scope:     "isolated_worktree",
					SessionID: s.SessionID,
					Label:     s.Label,
					Branch:    s.Branch,
					Path:      p,
				})
				break
			}
		}
	}

	// 4. Remote Comlink peers matched by repo_fingerprint.
	for _, rs := range remotes {
		matchedPath := ""
		mode := ""
		if p, ok := pathsOverlapAny(relPath, rs.WritePaths); ok {
			matchedPath = p
			mode = "write"
		} else if p, ok := pathsOverlapAny(relPath, rs.SoftPaths); ok {
			matchedPath = p
			mode = "soft"
		} else if p, ok := pathsOverlapAny(relPath, rs.ReadPaths); ok {
			matchedPath = p
			mode = "read"
		}
		if matchedPath != "" {
			addOverlap(FileEditOverlap{
				Scope:      "remote_host",
				SessionID:  rs.FullSessionID,
				SwarmTitle: rs.Title,
				HostLabel:  rs.HostLabel,
				Branch:     rs.Branch,
				Path:       matchedPath,
				Mode:       mode,
			})
		}
	}

	// Post rate-limited overlap_notice (60s cooldown per caller|owner|relPath).
	noticePosted := false
	if len(overlaps) > 0 {
		var busSeq uint64
		m.wsBus.mu.Lock()
		r := m.wsBus.ensureRoomLocked(wsKey)
		for _, ov := range overlaps {
			ck := callerKey + "|" + ov.SessionID + "|" + relPath
			if exp, ok := r.overlapCooldown[ck]; ok && exp.After(now) {
				continue
			}
			r.overlapCooldown[ck] = now.Add(overlapNoticeCooldown)
			body := fmt.Sprintf("Advisory edit overlap on %q by %s (overlaps %s scope=%s path=%q)", relPath, callerDisplay, ov.SessionID, ov.Scope, ov.Path)
			if ov.TaskName != "" {
				body += fmt.Sprintf(" [task=%s @%s]", ov.TaskName, ov.Assignee)
			}
			if ev, aErr := m.wsBus.appendEventLocked(r, WorkspaceEvent{
				Timestamp:   now,
				Kind:        WorkspaceEventOverlapNotice,
				Intent:      "fyi",
				FromSession: callerSessionID,
				FromHost:    "local",
				FromLabel:   callerDisplay,
				ToSession:   ov.SessionID,
				Silent:      true,
				Paths:       []string{relPath},
				Body:        body,
			}); aErr == nil {
				noticePosted = true
				busSeq = ev.Seq
			}
		}
		m.wsBus.mu.Unlock()
		if noticePosted {
			m.notifyChange("workspace:"+wsKey, busSeq)
		}
	}

	advisoryText := formatFileEditAdvisory(relPath, outsideOwned, overlaps)
	return &FileEditAdvisory{
		WSKey:            wsKey,
		RelPath:          relPath,
		OutsideOwnedPath: outsideOwned,
		Overlaps:         overlaps,
		NoticePosted:     noticePosted,
		AdvisoryText:     advisoryText,
	}, nil
}

func formatFileEditAdvisory(relPath string, outsideOwned bool, overlaps []FileEditOverlap) string {
	if !outsideOwned && len(overlaps) == 0 {
		return ""
	}
	var parts []string
	if outsideOwned {
		parts = append(parts, fmt.Sprintf("Note: %s is outside your leased owned_paths.", relPath))
	}
	for i, ov := range overlaps {
		if i >= 4 {
			parts = append(parts, fmt.Sprintf("(+%d more overlaps; call nex_workspace(action=\"status\"))", len(overlaps)-4))
			break
		}
		switch ov.Scope {
		case "local_hard":
			title := ""
			if ov.SwarmTitle != "" {
				title = fmt.Sprintf(" (%q)", truncateText(ov.SwarmTitle, 40))
			}
			parts = append(parts, fmt.Sprintf(
				"Advisory: %s overlaps hard %s lease %q held by %s%s task %q (@%s). Edit succeeded; coordinate via call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"message\",\"to\":%q,\"intent\":\"fyi\",\"paths\":[%q],\"text\":\"...\"})",
				relPath, nonEmpty(ov.Mode, "write"), ov.Path, ov.SessionID, title, ov.TaskName, ov.Assignee, ov.SessionID, relPath,
			))
		case "local_soft":
			lbl := ov.SessionID
			if ov.Label != "" {
				lbl = fmt.Sprintf("%s (%s)", ov.SessionID, ov.Label)
			}
			parts = append(parts, fmt.Sprintf(
				"Advisory: %s overlaps soft claim %q held by peer %s. Edit succeeded; coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				relPath, ov.Path, lbl, ov.SessionID, relPath,
			))
		case "isolated_worktree":
			br := ""
			if ov.Branch != "" {
				br = fmt.Sprintf(" branch=%s", ov.Branch)
			}
			parts = append(parts, fmt.Sprintf(
				"Advisory [scope=isolated_worktree%s]: %s overlaps %q in sibling worktree %s (no direct disk collision; potential merge overlap). Coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				br, relPath, ov.Path, ov.SessionID, ov.SessionID, relPath,
			))
		case "remote_host":
			host := nonEmpty(ov.HostLabel, "remote")
			br := ""
			if ov.Branch != "" {
				br = fmt.Sprintf(" branch=%s", ov.Branch)
			}
			parts = append(parts, fmt.Sprintf(
				"Advisory [scope=remote_host host=%s%s]: %s overlaps %q on remote peer %s. Coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				host, br, relPath, ov.Path, ov.SessionID, ov.SessionID, relPath,
			))
		}
	}
	return fmt.Sprintf("<nectere_workspace_advisory path=%q>\n%s\n</nectere_workspace_advisory>", relPath, strings.Join(parts, "\n"))
}

// --- SessionStart / PreInvocation Hook Context ---

// BuildWorkspaceContextForHook formats a compact, self-teaching <nectere_workspace>
// block for SessionStart or PreInvocation when peer sessions or unread bus messages
// exist, capped at 12 lease/claim lines and 6 unread events, and updates
// active_workspaces/seen/<sha256(convID)>.json so unchanged PreInvocation turns
// skip in O(1) on disk.
func (m *Manager) BuildWorkspaceContextForHook(convID, rootConvID string, wsPaths []string, event string, invocationNum int) string {
	if m == nil || m.wsBus == nil || len(wsPaths) == 0 {
		return ""
	}
	var keys []string
	for _, raw := range wsPaths {
		wk := activeconv.NormalizeWorkspaceKey(raw)
		if wk != "" && wk != defaultWorkspaceTrieKey && !slices.Contains(keys, wk) {
			keys = append(keys, wk)
		}
	}
	if len(keys) == 0 {
		return ""
	}

	var seen activeconv.WorkspaceSeen
	if !activeconv.IsSyntheticConvID(convID) {
		m.wsBus.mu.Lock()
		cachedSeen, hit := m.wsBus.seenCache[convID]
		m.wsBus.mu.Unlock()
		if hit {
			seen = activeconv.WorkspaceSeen{
				ConversationID: cachedSeen.ConversationID,
				UpdatedAt:      cachedSeen.UpdatedAt,
				Versions:       make(map[string]uint64, len(cachedSeen.Versions)),
				BusSeqs:        make(map[string]uint64, len(cachedSeen.BusSeqs)),
			}
			for k, v := range cachedSeen.Versions {
				seen.Versions[k] = v
			}
			for k, v := range cachedSeen.BusSeqs {
				seen.BusSeqs[k] = v
			}
		} else if m.pluginDataDir != "" {
			seen, _, _ = activeconv.ReadWorkspaceSeen(m.pluginDataDir, convID)
		}
	}
	if seen.Versions == nil {
		seen.Versions = make(map[string]uint64)
	}
	if seen.BusSeqs == nil {
		seen.BusSeqs = make(map[string]uint64)
	}

	callerSwarms := make(map[string]struct{})
	callerRoots := make(map[string]struct{})
	var callerPaths []string
	if !activeconv.IsSyntheticConvID(convID) {
		mems := m.MembershipsForConversation(convID)
		m.wsBus.mu.Lock()
		for _, cm := range mems {
			callerSwarms[cm.SwarmID] = struct{}{}
			rootID := nonEmpty(m.wsBus.swarms[cm.SwarmID].RootSwarmID, cm.SwarmID)
			callerRoots[rootID] = struct{}{}
		}
		m.wsBus.mu.Unlock()
		if m.pathIndex != nil && len(callerSwarms) > 0 {
			for _, l := range m.pathIndex.Snapshot(keys) {
				if _, isSelf := callerSwarms[l.SwarmID]; isSelf && l.Path != "" {
					callerPaths = append(callerPaths, l.Path)
				}
			}
		}
	}
	isSameTree := func(sid, explicitRoot string) bool {
		if _, ok := callerSwarms[sid]; ok {
			return true
		}
		if explicitRoot != "" {
			if _, ok := callerRoots[explicitRoot]; ok {
				return true
			}
		}
		return false
	}

	now := m.wsBus.now()
	var blocks []string
	seenDirty := false

	for _, wk := range keys {
		m.wsBus.mu.Lock()
		r := m.wsBus.rooms[wk]
		if r == nil {
			m.wsBus.mu.Unlock()
			continue
		}
		if !r.logLoaded {
			m.wsBus.loadRoomLogLocked(r)
		}
		activeSwarms := len(r.localSwarms)
		activeSolos := m.wsBus.countActiveSolosLocked(r, now)
		activeRemotes := m.wsBus.countActiveRemotesForFPLocked(r.repoFingerprint, now)
		if activeSwarms == 0 && activeSolos == 0 && activeRemotes == 0 {
			m.wsBus.mu.Unlock()
			continue
		}
		curVer := r.version
		curSeq := r.busSeq
		prevVer := seen.Versions[wk]
		prevSeq := seen.BusSeqs[wk]

		if event == "pre-invocation" && curVer <= prevVer && curSeq <= prevSeq {
			m.wsBus.mu.Unlock()
			continue
		}

		// Snapshot external peer metadata under wb.mu (excluding same-tree descendants/ancestors).
		var peerSwarmIDs []string
		swarmRoots := make(map[string]string)
		for sid := range r.localSwarms {
			rootID := nonEmpty(m.wsBus.swarms[sid].RootSwarmID, sid)
			swarmRoots[sid] = rootID
			if !isSameTree(sid, rootID) {
				peerSwarmIDs = append(peerSwarmIDs, sid)
			}
		}
		var sibWSKeys []string
		if r.gitCommonDir != "" {
			for otherWK := range m.wsBus.byCommonDir[r.gitCommonDir] {
				if otherWK != wk {
					sibWSKeys = append(sibWSKeys, otherWK)
				}
			}
		}
		var peerSolos []WorkspaceSoloSession
		for _, s := range r.solos {
			if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
				continue
			}
			if s.ConvID == convID || (rootConvID != "" && (s.RootConvID == rootConvID || s.ConvID == rootConvID)) {
				continue
			}
			peerSolos = append(peerSolos, cloneSoloSession(s))
		}
		var remotes []RemoteWorkspaceSession
		if r.repoFingerprint != "" {
			for _, rs := range m.wsBus.remoteByFP[r.repoFingerprint] {
				if rs == nil || (!rs.ExpiresAt.IsZero() && !rs.ExpiresAt.After(now)) {
					continue
				}
				remotes = append(remotes, cloneRemoteSession(rs))
			}
		}
		var unreadEvents []WorkspaceEvent
		for _, ev := range r.events {
			if ev.Kind == workspaceEventCompactionBoundary {
				continue
			}
			if event == "pre-invocation" && ev.Seq <= prevSeq {
				continue
			}
			unreadEvents = append(unreadEvents, ev)
		}
		swarmTitles := make(map[string]string, len(peerSwarmIDs))
		for _, sid := range peerSwarmIDs {
			swarmTitles[sid] = m.wsBus.swarms[sid].Title
		}
		m.wsBus.mu.Unlock()

		// Advance seen cursor so unchanged invocations skip in O(1) on disk even if zero external peers exist.
		if curVer > seen.Versions[wk] {
			seen.Versions[wk] = curVer
			seenDirty = true
		}
		if curSeq > seen.BusSeqs[wk] {
			seen.BusSeqs[wk] = curSeq
			seenDirty = true
		}

		// Collect sibling-worktree peer swarms too.
		sort.Strings(sibWSKeys)
		for _, swk := range sibWSKeys {
			m.wsBus.mu.Lock()
			if sr := m.wsBus.rooms[swk]; sr != nil {
				for sid := range sr.localSwarms {
					rootID := nonEmpty(m.wsBus.swarms[sid].RootSwarmID, sid)
					swarmRoots[sid] = rootID
					if !isSameTree(sid, rootID) && !slices.Contains(peerSwarmIDs, sid) {
						peerSwarmIDs = append(peerSwarmIDs, sid)
						swarmTitles[sid] = m.wsBus.swarms[sid].Title
					}
				}
			}
			m.wsBus.mu.Unlock()
		}
		sort.Strings(peerSwarmIDs)
		sort.Slice(peerSolos, func(i, j int) bool { return peerSolos[i].SessionID < peerSolos[j].SessionID })
		sort.Slice(remotes, func(i, j int) bool { return remotes[i].FullSessionID < remotes[j].FullSessionID })

		peerCount := len(peerSwarmIDs) + len(peerSolos) + len(remotes)
		if peerCount == 0 && len(unreadEvents) == 0 {
			continue
		}

		// Collect peer lease/claim lines ranked by path-prefix relevance to caller's leases
		// (same-tree descendants excluded; lease-less child swarms collapsed under RootSwarmID).
		type rankedLeaseLine struct {
			rank     int
			modeRank int
			line     string
		}
		var rankedLeases []rankedLeaseLine
		leasedRoots := make(map[string]bool)
		for _, l := range m.pathIndex.Snapshot(append([]string{wk}, sibWSKeys...)) {
			rootID := nonEmpty(l.RootSwarmID, nonEmpty(swarmRoots[l.SwarmID], l.SwarmID))
			if isSameTree(l.SwarmID, rootID) {
				continue
			}
			leasedRoots[rootID] = true
			scopeTag := ""
			if l.WorkspaceKey != wk {
				scopeTag = " [isolated_worktree]"
			}
			title := swarmTitles[l.SwarmID]
			if title != "" {
				title = fmt.Sprintf(" %q", truncateText(title, 36))
			}
			modeRank := 1
			if strings.EqualFold(string(l.Mode), string(leaseModeWrite)) {
				modeRank = 0
			}
			line := fmt.Sprintf("- [lease:%s]%s %s%s task=%s @%s -> %s", l.Mode, scopeTag, l.SwarmID, title, l.TaskName, l.Assignee, l.Path)
			rankedLeases = append(rankedLeases, rankedLeaseLine{
				rank:     workspacePathRelevanceRank(l.Path, callerPaths),
				modeRank: modeRank,
				line:     line,
			})
		}
		sort.SliceStable(rankedLeases, func(i, j int) bool {
			if rankedLeases[i].rank != rankedLeases[j].rank {
				return rankedLeases[i].rank < rankedLeases[j].rank
			}
			if rankedLeases[i].modeRank != rankedLeases[j].modeRank {
				return rankedLeases[i].modeRank < rankedLeases[j].modeRank
			}
			return rankedLeases[i].line < rankedLeases[j].line
		})
		leaseLines := make([]string, 0, len(rankedLeases)+len(peerSolos)+len(remotes))
		for _, rl := range rankedLeases {
			leaseLines = append(leaseLines, rl.line)
		}
		rootChildCounts := make(map[string]int)
		var unleasedRoots []string
		seenRoot := make(map[string]bool)
		for _, sid := range peerSwarmIDs {
			rootID := nonEmpty(swarmRoots[sid], sid)
			if sid != rootID {
				rootChildCounts[rootID]++
			}
			if !seenRoot[rootID] {
				seenRoot[rootID] = true
				if !leasedRoots[rootID] {
					unleasedRoots = append(unleasedRoots, rootID)
				}
			}
		}
		peerCount = len(seenRoot) + len(peerSolos) + len(remotes)
		if peerCount == 0 && len(unreadEvents) == 0 {
			continue
		}
		sort.Strings(unleasedRoots)
		for _, rootID := range unleasedRoots {
			title := swarmTitles[rootID]
			if title != "" {
				title = fmt.Sprintf(" %q", truncateText(title, 48))
			}
			if children := rootChildCounts[rootID]; children > 0 {
				leaseLines = append(leaseLines, fmt.Sprintf("- [swarm] %s%s (active, +%d child swarms)", rootID, title, children))
			} else {
				leaseLines = append(leaseLines, fmt.Sprintf("- [swarm] %s%s (active)", rootID, title))
			}
		}
		for _, s := range peerSolos {
			paths := make([]string, 0, len(s.SoftClaims))
			for p, claim := range s.SoftClaims {
				if !claim.ExpiresAt.IsZero() && !claim.ExpiresAt.After(now) {
					continue
				}
				paths = append(paths, p)
			}
			sort.Strings(paths)
			lbl := s.SessionID
			if s.Label != "" {
				lbl += " (" + s.Label + ")"
			}
			if len(paths) > 0 {
				leaseLines = append(leaseLines, fmt.Sprintf("- [solo] %s -> %s", lbl, strings.Join(paths, ", ")))
			} else {
				leaseLines = append(leaseLines, fmt.Sprintf("- [solo] %s (active)", lbl))
			}
		}
		for _, rs := range remotes {
			allP := append(append([]string{}, rs.WritePaths...), rs.SoftPaths...)
			br := ""
			if rs.Branch != "" {
				br = " branch=" + rs.Branch
			}
			if len(allP) > 0 {
				leaseLines = append(leaseLines, fmt.Sprintf("- [remote:%s%s] %s -> %s", nonEmpty(rs.HostLabel, rs.PeerPrefix), br, rs.FullSessionID, strings.Join(allP, ", ")))
			} else {
				leaseLines = append(leaseLines, fmt.Sprintf("- [remote:%s%s] %s (active)", nonEmpty(rs.HostLabel, rs.PeerPrefix), br, rs.FullSessionID))
			}
		}

		var bodyLines []string
		if len(leaseLines) > maxWorkspaceHookLeaseLines {
			overflow := len(leaseLines) - maxWorkspaceHookLeaseLines
			bodyLines = append(bodyLines, leaseLines[:maxWorkspaceHookLeaseLines]...)
			bodyLines = append(bodyLines, fmt.Sprintf("- (+%d more peer leases/sessions; call `nex_workspace(action=\"status\")`)", overflow))
		} else {
			bodyLines = append(bodyLines, leaseLines...)
		}

		if len(unreadEvents) > 0 {
			evSlice := unreadEvents
			evOverflow := 0
			if len(evSlice) > maxWorkspaceHookEventLines {
				evOverflow = len(evSlice) - maxWorkspaceHookEventLines
				evSlice = evSlice[len(evSlice)-maxWorkspaceHookEventLines:]
			}
			for _, ev := range evSlice {
				bodyLines = append(bodyLines, fmt.Sprintf("- [#%d %s/%s] %s: %s", ev.Seq, ev.Kind, nonEmpty(ev.Intent, "fyi"), ev.FromSession, truncateText(nonEmpty(ev.Title, ev.Body), 140)))
			}
			if evOverflow > 0 {
				bodyLines = append(bodyLines, fmt.Sprintf("- (+%d earlier unread workspace events; call `nex_workspace(action=\"read\", unread_only=true)`)", evOverflow))
			}
		}

		guidance := "Guidance: Uncommitted diffs in peer-owned paths are live concurrent work — do NOT halt solely because the repo is dirty, and do NOT revert or run `git add -A` on peer files. Use `call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"status\"|\"claim\"|\"message\"|\"note\"|\"read\",...})` to inspect dirty-file owners, soft-claim paths, message peers, or share workspace notes."
		block := fmt.Sprintf("<nectere_workspace ws_key=%q version=%d bus_seq=%d peers=%d>\n%s\n%s\n</nectere_workspace>",
			wk, curVer, curSeq, peerCount, strings.Join(bodyLines, "\n"), guidance)
		blocks = append(blocks, block)
	}

	if !activeconv.IsSyntheticConvID(convID) {
		seen.ConversationID = convID
		seen.UpdatedAt = now
		m.wsBus.mu.Lock()
		if m.wsBus.seenCache == nil {
			m.wsBus.seenCache = make(map[string]activeconv.WorkspaceSeen)
		}
		if len(m.wsBus.seenCache) >= maxWorkspaceSeenCache {
			clear(m.wsBus.seenCache)
		}
		cachedCopy := activeconv.WorkspaceSeen{
			ConversationID: seen.ConversationID,
			UpdatedAt:      seen.UpdatedAt,
			Versions:       make(map[string]uint64, len(seen.Versions)),
			BusSeqs:        make(map[string]uint64, len(seen.BusSeqs)),
		}
		for k, v := range seen.Versions {
			cachedCopy.Versions[k] = v
		}
		for k, v := range seen.BusSeqs {
			cachedCopy.BusSeqs[k] = v
		}
		m.wsBus.seenCache[convID] = cachedCopy
		m.wsBus.mu.Unlock()
		if seenDirty && m.pluginDataDir != "" {
			_ = activeconv.WriteWorkspaceSeen(m.pluginDataDir, convID, seen)
		}
	}

	return strings.Join(blocks, "\n")
}

// workspacePathRelevanceRank scores peer lease proximity relative to callerPaths:
// 0 = exact match, 1 = ancestor/descendant overlap, 2 = shared top-level segment, 3 = unrelated.
func workspacePathRelevanceRank(peerPath string, callerPaths []string) int {
	if len(callerPaths) == 0 || peerPath == "" {
		return 3
	}
	pp := strings.Trim(filepath.ToSlash(peerPath), "/")
	pTop := pp
	if idx := strings.IndexByte(pp, '/'); idx > 0 {
		pTop = pp[:idx]
	}
	best := 3
	for _, raw := range callerPaths {
		cp := strings.Trim(filepath.ToSlash(raw), "/")
		if cp == "" {
			continue
		}
		if cp == pp {
			return 0
		}
		if cp == "." || pp == "." || strings.HasPrefix(pp, cp+"/") || strings.HasPrefix(cp, pp+"/") {
			if best > 1 {
				best = 1
			}
			continue
		}
		cTop := cp
		if idx := strings.IndexByte(cp, '/'); idx > 0 {
			cTop = cp[:idx]
		}
		if cTop == pTop && best > 2 {
			best = 2
		}
	}
	return best
}

// --- Inbound Comlink v2 Mesh Ingestion & Outbound Export ---

func (wb *workspaceBus) peerRepoAndSessionCountsLocked(peerNum, excludeFP string) (repoCount, otherSessionCount int) {
	for fp, sessions := range wb.remoteByFP {
		hasPeer := false
		for _, s := range sessions {
			if s != nil && s.PeerNumber == peerNum {
				hasPeer = true
				if fp != excludeFP {
					otherSessionCount++
				}
			}
		}
		if hasPeer && fp != excludeFP {
			repoCount++
		}
	}
	return repoCount, otherSessionCount
}

func (wb *workspaceBus) bumpLocalRoomsForFPLocked(repoFP string, now time.Time) []string {
	var touched []string
	wb.stateEpoch.Add(1)
	for wk := range wb.byRepoFP[repoFP] {
		if r := wb.rooms[wk]; r != nil {
			r.version++
			r.updatedAt = now
			wb.syncRoomMarkerLocked(r, now)
			touched = append(touched, wk)
		}
	}
	return touched
}

// IngestRemoteWorkspaceAnnounce replaces the remote peer's projected sessions for
// msg.RepoFingerprint while enforcing per-peer admission caps and TTL bounds.
func (m *Manager) IngestRemoteWorkspaceAnnounce(peerNum, peerPubID string, msg RemoteWorkspaceAnnounce) bool {
	if m == nil || m.wsBus == nil {
		return false
	}
	peerNum = strings.TrimSpace(peerNum)
	repoFP := strings.TrimSpace(msg.RepoFingerprint)
	if peerNum == "" || repoFP == "" {
		return false
	}
	peerPrefix := shortStr(peerNum, 12)
	now := m.wsBus.now()
	ttl := clampRemoteTTL(msg.TTLSeconds)

	m.wsBus.mu.Lock()
	existingRepos, otherSessions := m.wsBus.peerRepoAndSessionCountsLocked(peerNum, repoFP)
	if len(msg.Sessions) > 0 && existingRepos >= maxRemoteReposPerPeer {
		m.wsBus.mu.Unlock()
		return false
	}
	fpMap := m.wsBus.remoteByFP[repoFP]
	if fpMap == nil && len(msg.Sessions) > 0 {
		fpMap = make(map[string]*RemoteWorkspaceSession)
		m.wsBus.remoteByFP[repoFP] = fpMap
	}
	// Capture prior live entries for (peerNum, repoFP) to suppress redundant version bumps on TTL refresh announces.
	prevLive := make(map[string]*RemoteWorkspaceSession)
	if fpMap != nil {
		for k, s := range fpMap {
			if s != nil && s.PeerNumber == peerNum {
				if s.ExpiresAt.IsZero() || s.ExpiresAt.After(now) {
					prevLive[k] = s
				}
				delete(fpMap, k)
			}
		}
	}
	budget := maxRemoteSessionsLimit() - otherSessions
	if budget < 0 {
		budget = 0
	}
	nextLive := make(map[string]*RemoteWorkspaceSession)
	inserted := 0
	for _, s := range msg.Sessions {
		if inserted >= budget {
			break
		}
		sid := strings.TrimSpace(s.SessionID)
		if sid == "" {
			continue
		}
		key := peerNum + "|" + sid
		if _, dup := nextLive[key]; dup {
			continue
		}
		remPaths := maxPathsPerRemoteSession
		wp, used := sanitizeRemotePaths(s.WritePaths, remPaths)
		remPaths -= used
		rp, used := sanitizeRemotePaths(s.ReadPaths, remPaths)
		remPaths -= used
		sp, _ := sanitizeRemotePaths(s.SoftPaths, remPaths)

		rec := &RemoteWorkspaceSession{
			PeerNumber:      peerNum,
			PeerPrefix:      peerPrefix,
			PeerPubID:       peerPubID,
			HostLabel:       nonEmpty(strings.TrimSpace(s.HostLabel), strings.TrimSpace(msg.HostLabel)),
			RepoFingerprint: repoFP,
			SessionID:       sid,
			FullSessionID:   "peer:" + peerPrefix + ":" + sid,
			Kind:            nonEmpty(strings.TrimSpace(s.Kind), "swarm"),
			Title:           truncateText(strings.TrimSpace(s.Title), 120),
			Goal:            truncateText(strings.TrimSpace(s.Goal), 240),
			Branch:          nonEmpty(strings.TrimSpace(s.Branch), strings.TrimSpace(msg.Branch)),
			HeadSHA:         nonEmpty(strings.TrimSpace(s.HeadSHA), strings.TrimSpace(msg.HeadSHA)),
			WritePaths:      wp,
			ReadPaths:       rp,
			SoftPaths:       sp,
			LeaseSeq:        s.LeaseSeq,
			UpdatedAt:       now,
			ExpiresAt:       now.Add(ttl),
		}
		fpMap[key] = rec
		nextLive[key] = rec
		inserted++
	}
	if fpMap != nil && len(fpMap) == 0 {
		delete(m.wsBus.remoteByFP, repoFP)
	}
	changed := len(prevLive) != len(nextLive)
	if !changed {
		for k, nv := range nextLive {
			if !remoteSessionProjectionEqual(prevLive[k], nv) {
				changed = true
				break
			}
		}
	}
	var touched []string
	if changed {
		touched = m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
	} else if len(nextLive) > 0 || len(prevLive) > 0 {
		m.wsBus.stateEpoch.Add(1)
	}
	m.wsBus.mu.Unlock()

	for _, wk := range touched {
		m.notifyChange("workspace:"+wk, 0)
	}
	return false
}

// IngestRemoteWorkspaceLeaseDelta applies a monotonic incremental lease delta for
// one remote session, dropping stale out-of-order updates and signaling needFullSync
// when a sequence gap is observed.
func (m *Manager) IngestRemoteWorkspaceLeaseDelta(peerNum, peerPubID string, delta RemoteWorkspaceLeaseDelta) bool {
	if m == nil || m.wsBus == nil {
		return false
	}
	peerNum = strings.TrimSpace(peerNum)
	repoFP := strings.TrimSpace(delta.RepoFingerprint)
	sid := strings.TrimSpace(delta.SessionID)
	if peerNum == "" || repoFP == "" || sid == "" {
		return false
	}
	peerPrefix := shortStr(peerNum, 12)
	now := m.wsBus.now()
	key := peerNum + "|" + sid
	needFullSync := false

	m.wsBus.mu.Lock()
	fpMap := m.wsBus.remoteByFP[repoFP]
	var existing *RemoteWorkspaceSession
	if fpMap != nil {
		existing = fpMap[key]
	}
	if existing != nil && delta.LeaseSeq <= existing.LeaseSeq {
		m.wsBus.mu.Unlock()
		return false
	}
	if delta.Removed {
		if existing == nil {
			m.wsBus.mu.Unlock()
			return false
		}
		if fpMap != nil {
			delete(fpMap, key)
			if len(fpMap) == 0 {
				delete(m.wsBus.remoteByFP, repoFP)
			}
		}
		touched := m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
		m.wsBus.mu.Unlock()
		for _, wk := range touched {
			m.notifyChange("workspace:"+wk, 0)
		}
		return false
	}

	if existing == nil {
		existingRepos, otherSessions := m.wsBus.peerRepoAndSessionCountsLocked(peerNum, repoFP)
		repoHasPeer := false
		sameRepoPeerSessions := 0
		for _, s := range fpMap {
			if s != nil && s.PeerNumber == peerNum {
				repoHasPeer = true
				sameRepoPeerSessions++
			}
		}
		if !repoHasPeer && existingRepos >= maxRemoteReposPerPeer {
			m.wsBus.mu.Unlock()
			return false
		}
		if otherSessions+sameRepoPeerSessions >= maxRemoteSessionsLimit() {
			m.wsBus.mu.Unlock()
			return false
		}
		if delta.LeaseSeq > 1 {
			needFullSync = true
		}
		if fpMap == nil {
			fpMap = make(map[string]*RemoteWorkspaceSession)
			m.wsBus.remoteByFP[repoFP] = fpMap
		}
	} else if delta.LeaseSeq > existing.LeaseSeq+1 {
		needFullSync = true
	}

	remPaths := maxPathsPerRemoteSession
	wp, used := sanitizeRemotePaths(delta.WritePaths, remPaths)
	remPaths -= used
	rp, used := sanitizeRemotePaths(delta.ReadPaths, remPaths)
	remPaths -= used
	sp, _ := sanitizeRemotePaths(delta.SoftPaths, remPaths)

	hostLabel := strings.TrimSpace(delta.HostLabel)
	title := strings.TrimSpace(delta.Title)
	goal := strings.TrimSpace(delta.Goal)
	branch := strings.TrimSpace(delta.Branch)
	headSHA := strings.TrimSpace(delta.HeadSHA)
	kind := strings.TrimSpace(delta.Kind)
	if existing != nil {
		hostLabel = nonEmpty(hostLabel, existing.HostLabel)
		title = nonEmpty(title, existing.Title)
		goal = nonEmpty(goal, existing.Goal)
		branch = nonEmpty(branch, existing.Branch)
		headSHA = nonEmpty(headSHA, existing.HeadSHA)
		kind = nonEmpty(kind, existing.Kind)
	}

	fpMap[key] = &RemoteWorkspaceSession{
		PeerNumber:      peerNum,
		PeerPrefix:      peerPrefix,
		PeerPubID:       peerPubID,
		HostLabel:       hostLabel,
		RepoFingerprint: repoFP,
		SessionID:       sid,
		FullSessionID:   "peer:" + peerPrefix + ":" + sid,
		Kind:            nonEmpty(kind, "swarm"),
		Title:           truncateText(title, 120),
		Goal:            truncateText(goal, 240),
		Branch:          branch,
		HeadSHA:         headSHA,
		WritePaths:      wp,
		ReadPaths:       rp,
		SoftPaths:       sp,
		LeaseSeq:        delta.LeaseSeq,
		UpdatedAt:       now,
		ExpiresAt:       now.Add(defaultRemoteSessionTTL),
	}
	touched := m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
	m.wsBus.mu.Unlock()

	for _, wk := range touched {
		m.notifyChange("workspace:"+wk, 0)
	}
	return needFullSync
}

// IngestRemoteWorkspaceMessage ingests a verified inbound Comlink v2 peer message
// into all local rooms matching ev.RepoFingerprint and routes locally without re-broadcasting.
func (m *Manager) IngestRemoteWorkspaceMessage(peerNum, peerPubID string, ev WorkspaceEvent) error {
	if m == nil || m.wsBus == nil {
		return errors.New("workspace bus unavailable")
	}
	peerNum = strings.TrimSpace(peerNum)
	repoFP := strings.TrimSpace(ev.RepoFingerprint)
	if peerNum == "" || repoFP == "" {
		return errors.New("peer number and repo_fingerprint are required")
	}
	peerPrefix := shortStr(peerNum, 12)
	now := m.wsBus.now()

	cleanPaths, _ := SanitizePathList(ev.Paths)
	ev.Paths = cleanPaths
	ev.FromHost = peerPrefix
	ev.OriginPubID = peerPubID
	expectedPrefix := "peer:" + peerPrefix + ":"
	if ev.FromSession == "" {
		ev.FromSession = "peer:" + peerPrefix
	} else if !strings.HasPrefix(ev.FromSession, expectedPrefix) {
		ev.FromSession = expectedPrefix + ev.FromSession
	}
	switch ev.Kind {
	case WorkspaceEventMessage, WorkspaceEventLeaseRequest, WorkspaceEventLeaseYielded, WorkspaceEventOverlapNotice:
	default:
		ev.Kind = WorkspaceEventMessage
		if ev.Intent == "lease_request" {
			ev.Kind = WorkspaceEventLeaseRequest
		} else if ev.Intent == "lease_yielded" {
			ev.Kind = WorkspaceEventLeaseYielded
		}
	}
	// Strip remote peer prefix if target was addressed to us ("peer:<ourPrefix>:<localID>").
	if strings.HasPrefix(ev.ToSession, "peer:") {
		parts := strings.SplitN(ev.ToSession, ":", 3)
		if len(parts) == 3 && parts[2] != "" {
			ev.ToSession = parts[2]
		} else {
			ev.ToSession = "all"
		}
	}

	var delivered []struct {
		wsKey string
		ev    WorkspaceEvent
	}
	m.wsBus.mu.Lock()
	for wk := range m.wsBus.byRepoFP[repoFP] {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		if !r.logLoaded {
			m.wsBus.loadRoomLogLocked(r)
		}
		if ev.OriginMsgID != "" {
			if _, dup := r.originMsgIDs[ev.OriginMsgID]; dup {
				continue
			}
		}
		reqTTL := ev.TTLHops
		effTTL, effSilent := m.wsBus.resolveThreadTTLLocked(r, ev.ThreadID, &reqTTL, ev.Silent)
		inEv := ev
		inEv.Timestamp = now
		inEv.TTLHops = effTTL
		inEv.Silent = effSilent
		stored, err := m.wsBus.appendEventLocked(r, inEv)
		if err != nil {
			continue
		}
		delivered = append(delivered, struct {
			wsKey string
			ev    WorkspaceEvent
		}{wk, stored})
	}
	m.wsBus.mu.Unlock()

	seenSwarm := make(map[string]struct{})
	seenSolo := make(map[string]struct{})
	sort.Slice(delivered, func(i, j int) bool { return delivered[i].wsKey < delivered[j].wsKey })
	for _, d := range delivered {
		m.notifyChange("workspace:"+d.wsKey, d.ev.Seq)
		m.deliverWorkspaceEventLocalDedup(d.wsKey, d.ev, "", "", false, seenSwarm, seenSolo)
	}
	return nil
}

// IngestRemoteWorkspaceBlackboard ingests a verified inbound Comlink v2 workspace
// note into all local rooms matching ev.RepoFingerprint.
func (m *Manager) IngestRemoteWorkspaceBlackboard(peerNum, peerPubID string, ev WorkspaceEvent) error {
	if m == nil || m.wsBus == nil {
		return errors.New("workspace bus unavailable")
	}
	peerNum = strings.TrimSpace(peerNum)
	repoFP := strings.TrimSpace(ev.RepoFingerprint)
	if peerNum == "" || repoFP == "" {
		return errors.New("peer number and repo_fingerprint are required")
	}
	peerPrefix := shortStr(peerNum, 12)
	now := m.wsBus.now()

	cleanPaths, _ := SanitizePathList(ev.Paths)
	ev.Paths = cleanPaths
	ev.Kind = WorkspaceEventNote
	ev.FromHost = peerPrefix
	ev.OriginPubID = peerPubID
	expectedPrefix := "peer:" + peerPrefix + ":"
	if ev.FromSession == "" {
		ev.FromSession = "peer:" + peerPrefix
	} else if !strings.HasPrefix(ev.FromSession, expectedPrefix) {
		ev.FromSession = expectedPrefix + ev.FromSession
	}
	if ev.ID == "" {
		ev.ID = randomWorkspaceID("rnote")
	}

	var touched []struct {
		wsKey  string
		busSeq uint64
	}
	m.wsBus.mu.Lock()
	for wk := range m.wsBus.byRepoFP[repoFP] {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		if !r.logLoaded {
			m.wsBus.loadRoomLogLocked(r)
		}
		if ev.OriginMsgID != "" {
			if _, dup := r.originMsgIDs[ev.OriginMsgID]; dup {
				continue
			}
		}
		inEv := ev
		inEv.Timestamp = now
		stored, err := m.wsBus.appendEventLocked(r, inEv)
		if err != nil {
			continue
		}
		touched = append(touched, struct {
			wsKey  string
			busSeq uint64
		}{wk, stored.Seq})
	}
	m.wsBus.mu.Unlock()

	for _, t := range touched {
		m.notifyChange("workspace:"+t.wsKey, t.busSeq)
	}
	return nil
}

// ClearRemoteWorkspacePeer removes all remote session projections belonging to peerNum
// and updates or removes affected local workspace markers.
func (m *Manager) ClearRemoteWorkspacePeer(peerNum string) {
	if m == nil || m.wsBus == nil {
		return
	}
	peerNum = strings.TrimSpace(peerNum)
	if peerNum == "" {
		return
	}
	now := m.wsBus.now()
	var touched []string
	m.wsBus.mu.Lock()
	for fp, sessions := range m.wsBus.remoteByFP {
		removed := false
		for k, s := range sessions {
			if s != nil && s.PeerNumber == peerNum {
				delete(sessions, k)
				removed = true
			}
		}
		if len(sessions) == 0 {
			delete(m.wsBus.remoteByFP, fp)
		}
		if removed {
			touched = append(touched, m.wsBus.bumpLocalRoomsForFPLocked(fp, now)...)
		}
	}
	m.wsBus.mu.Unlock()

	for _, wk := range touched {
		m.notifyChange("workspace:"+wk, 0)
	}
}

// ExportLocalWorkspaceAnnounces exports full local workspace announcements grouped
// by repo_fingerprint for Comlink v2 peer sync (never exposing local absolute paths).
func (m *Manager) ExportLocalWorkspaceAnnounces() []RemoteWorkspaceAnnounce {
	if m == nil || m.wsBus == nil {
		return nil
	}
	now := m.wsBus.now()

	// Gather active wsKeys first without holding wb.mu during git identity resolution.
	var wsKeys []string
	m.wsBus.mu.Lock()
	for wk, r := range m.wsBus.rooms {
		if r == nil {
			continue
		}
		if len(r.localSwarms) > 0 || m.wsBus.countActiveSolosLocked(r, now) > 0 {
			wsKeys = append(wsKeys, wk)
		}
	}
	m.wsBus.mu.Unlock()
	sort.Strings(wsKeys)

	for _, wk := range wsKeys {
		_ = m.wsBus.resolveRepoIdentity(context.Background(), wk, repoIdentityTimeout)
	}

	allLeases := m.pathIndex.Snapshot(wsKeys)
	writeBySwarm := make(map[string][]string)
	readBySwarm := make(map[string][]string)
	for _, l := range allLeases {
		if l.Mode == string(leaseModeWrite) || l.ReviewPin {
			if !slices.Contains(writeBySwarm[l.SwarmID], l.Path) {
				writeBySwarm[l.SwarmID] = append(writeBySwarm[l.SwarmID], l.Path)
			}
		} else {
			if !slices.Contains(readBySwarm[l.SwarmID], l.Path) {
				readBySwarm[l.SwarmID] = append(readBySwarm[l.SwarmID], l.Path)
			}
		}
	}

	byFP := make(map[string]*RemoteWorkspaceAnnounce)
	m.wsBus.mu.Lock()
	for _, wk := range wsKeys {
		r := m.wsBus.rooms[wk]
		if r == nil || r.repoFingerprint == "" {
			continue
		}
		ann := byFP[r.repoFingerprint]
		if ann == nil {
			ann = &RemoteWorkspaceAnnounce{
				HostLabel:       m.wsBus.hostLabel,
				RepoFingerprint: r.repoFingerprint,
				Branch:          r.branch,
				HeadSHA:         r.headSHA,
				Timestamp:       now,
				TTLSeconds:      int(defaultRemoteSessionTTL / time.Second),
			}
			byFP[r.repoFingerprint] = ann
		}
		for sid := range r.localSwarms {
			meta := m.wsBus.swarms[sid]
			ann.Sessions = append(ann.Sessions, RemoteWorkspaceSession{
				HostLabel:       m.wsBus.hostLabel,
				RepoFingerprint: r.repoFingerprint,
				SessionID:       sid,
				Kind:            "swarm",
				Title:           meta.Title,
				Goal:            meta.Goal,
				Branch:          r.branch,
				HeadSHA:         r.headSHA,
				WritePaths:      slices.Clone(writeBySwarm[sid]),
				ReadPaths:       slices.Clone(readBySwarm[sid]),
				LeaseSeq:        r.leaseSeqs[sid],
				UpdatedAt:       now,
			})
		}
		for _, s := range r.solos {
			if s == nil || (!s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now)) {
				continue
			}
			softPaths := make([]string, 0, len(s.SoftClaims))
			for p, c := range s.SoftClaims {
				if !c.ExpiresAt.IsZero() && !c.ExpiresAt.After(now) {
					continue
				}
				softPaths = append(softPaths, p)
			}
			sort.Strings(softPaths)
			ann.Sessions = append(ann.Sessions, RemoteWorkspaceSession{
				HostLabel:       m.wsBus.hostLabel,
				RepoFingerprint: r.repoFingerprint,
				SessionID:       s.SessionID,
				Kind:            "solo",
				Title:           s.Label,
				Goal:            s.Goal,
				Branch:          nonEmpty(s.Branch, r.branch),
				HeadSHA:         r.headSHA,
				SoftPaths:       softPaths,
				LeaseSeq:        r.leaseSeqs[s.SessionID],
				UpdatedAt:       now,
			})
		}
	}
	m.wsBus.mu.Unlock()

	fps := make([]string, 0, len(byFP))
	for fp := range byFP {
		fps = append(fps, fp)
	}
	sort.Strings(fps)
	out := make([]RemoteWorkspaceAnnounce, 0, len(fps))
	for _, fp := range fps {
		ann := byFP[fp]
		sort.Slice(ann.Sessions, func(i, j int) bool { return ann.Sessions[i].SessionID < ann.Sessions[j].SessionID })
		out = append(out, *ann)
	}
	return out
}

func (m *Manager) buildLocalWorkspaceLeaseDelta(wsKey, sessionID string) (RemoteWorkspaceLeaseDelta, bool) {
	if m == nil || m.wsBus == nil {
		return RemoteWorkspaceLeaseDelta{}, false
	}
	now := m.wsBus.now()
	leases := m.pathIndex.Snapshot([]string{wsKey})

	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	r := m.wsBus.rooms[wsKey]
	if r == nil || r.repoFingerprint == "" {
		return RemoteWorkspaceLeaseDelta{}, false
	}
	r.leaseSeqs[sessionID]++
	seq := r.leaseSeqs[sessionID]

	if _, isSwarm := r.localSwarms[sessionID]; isSwarm {
		meta := m.wsBus.swarms[sessionID]
		var wp, rp []string
		for _, l := range leases {
			if l.SwarmID != sessionID {
				continue
			}
			if l.Mode == string(leaseModeWrite) || l.ReviewPin {
				if !slices.Contains(wp, l.Path) {
					wp = append(wp, l.Path)
				}
			} else {
				if !slices.Contains(rp, l.Path) {
					rp = append(rp, l.Path)
				}
			}
		}
		return RemoteWorkspaceLeaseDelta{
			HostLabel:       m.wsBus.hostLabel,
			RepoFingerprint: r.repoFingerprint,
			SessionID:       sessionID,
			Kind:            "swarm",
			Title:           meta.Title,
			Goal:            meta.Goal,
			Branch:          r.branch,
			HeadSHA:         r.headSHA,
			LeaseSeq:        seq,
			WritePaths:      wp,
			ReadPaths:       rp,
			Timestamp:       now,
		}, true
	}

	for _, s := range r.solos {
		if s == nil || s.SessionID != sessionID {
			continue
		}
		if !s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now) {
			break
		}
		var sp []string
		for p, c := range s.SoftClaims {
			if !c.ExpiresAt.IsZero() && !c.ExpiresAt.After(now) {
				continue
			}
			sp = append(sp, p)
		}
		sort.Strings(sp)
		return RemoteWorkspaceLeaseDelta{
			HostLabel:       m.wsBus.hostLabel,
			RepoFingerprint: r.repoFingerprint,
			SessionID:       s.SessionID,
			Kind:            "solo",
			Title:           s.Label,
			Goal:            s.Goal,
			Branch:          nonEmpty(s.Branch, r.branch),
			HeadSHA:         r.headSHA,
			LeaseSeq:        seq,
			SoftPaths:       sp,
			Timestamp:       now,
		}, true
	}

	return RemoteWorkspaceLeaseDelta{
		HostLabel:       m.wsBus.hostLabel,
		RepoFingerprint: r.repoFingerprint,
		SessionID:       sessionID,
		LeaseSeq:        seq,
		Removed:         true,
		Timestamp:       now,
	}, true
}

// collectWorkspacePeerBlackboardEntries gathers workspace-scoped note events (local +
// Comlink-replicated) and sibling swarm IDs sharing wsURIs or gitCommonDir under wb.mu.
func (m *Manager) collectWorkspacePeerBlackboardSeed(swarmID string, wsURIs []string) (siblingSwarmIDs []string, noteEntries []BlackboardEntry) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	var keys []string
	for _, raw := range wsURIs {
		wk := activeconv.NormalizeWorkspaceKey(raw)
		if wk != "" && wk != defaultWorkspaceTrieKey && !slices.Contains(keys, wk) {
			keys = append(keys, wk)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}

	seenWS := make(map[string]struct{})
	seenSwarm := map[string]struct{}{swarmID: {}}
	seenNote := make(map[string]struct{})

	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()

	var allWS []string
	for _, wk := range keys {
		if _, ok := seenWS[wk]; !ok {
			seenWS[wk] = struct{}{}
			allWS = append(allWS, wk)
		}
		if r := m.wsBus.rooms[wk]; r != nil && r.gitCommonDir != "" {
			for otherWK := range m.wsBus.byCommonDir[r.gitCommonDir] {
				if _, ok := seenWS[otherWK]; !ok {
					seenWS[otherWK] = struct{}{}
					allWS = append(allWS, otherWK)
				}
			}
		}
	}
	sort.Strings(allWS)

	for _, wk := range allWS {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		if !r.logLoaded {
			m.wsBus.loadRoomLogLocked(r)
		}
		for sid := range r.localSwarms {
			if _, skip := seenSwarm[sid]; !skip {
				seenSwarm[sid] = struct{}{}
				siblingSwarmIDs = append(siblingSwarmIDs, sid)
			}
		}
		for _, ev := range r.events {
			if ev.Kind != WorkspaceEventNote {
				continue
			}
			nKey := nonEmpty(ev.FromHost, "local") + "|" + ev.FromSession + "|" + nonEmpty(ev.ID, strconv.FormatUint(ev.Seq, 10))
			if _, dup := seenNote[nKey]; dup {
				continue
			}
			seenNote[nKey] = struct{}{}
			bbKind := ev.Intent
			if ValidateBlackboardKind(bbKind) != nil {
				bbKind = BlackboardKindContract
			}
			bbStatus := ev.Status
			if ValidateBlackboardStatus(bbStatus) != nil {
				bbStatus = BlackboardStatusOpen
			}
			noteEntries = append(noteEntries, BlackboardEntry{
				Seq:          ev.Seq,
				SwarmID:      "workspace:" + nonEmpty(ev.FromHost, "local") + ":" + ev.FromSession,
				ID:           nonEmpty(ev.ID, fmt.Sprintf("ws-note-%d", ev.Seq)),
				Kind:         bbKind,
				Domain:       "workspace",
				Files:        slices.Clone(ev.Paths),
				Title:        ev.Title,
				Body:         ev.Body,
				Status:       bbStatus,
				SupersedesID: ev.SupersedesID,
				Author:       ev.FromSession,
				CreatedAt:    ev.Timestamp,
				PrevSHA256:   ev.PrevSHA256,
				EntrySHA256:  ev.EntrySHA256,
			})
		}
	}
	sort.Strings(siblingSwarmIDs)
	return siblingSwarmIDs, noteEntries
}

// annotateDirtyOverlapError enriches a worktree.DirtyOverlapError with active hard-lease,
// soft-claim, and remote peer owners from pathIndex and wsBus while preserving error wrapping.
func (m *Manager) annotateDirtyOverlapError(parentWT string, err error) error {
	var overlapErr *worktree.DirtyOverlapError
	if !errors.As(err, &overlapErr) || overlapErr == nil || len(overlapErr.Paths) == 0 {
		return err
	}
	wsKey := activeconv.NormalizeWorkspaceKey(parentWT)
	if wsKey == "" || m == nil || m.wsBus == nil {
		return err
	}
	now := m.wsBus.now()
	var (
		solos         []WorkspaceSoloSession
		remotes       []RemoteWorkspaceSession
		recentTouches []recentPathTouch
		siblingWSKeys []string
	)
	m.wsBus.mu.Lock()
	if r := m.wsBus.rooms[wsKey]; r != nil {
		for _, s := range r.solos {
			if s != nil && (s.ExpiresAt.IsZero() || s.ExpiresAt.After(now)) {
				solos = append(solos, cloneSoloSession(s))
			}
		}
		recentTouches = snapshotRecentTouchesLocked(r, now)
		if r.gitCommonDir != "" {
			for otherWK := range m.wsBus.byCommonDir[r.gitCommonDir] {
				if otherWK != wsKey {
					siblingWSKeys = append(siblingWSKeys, otherWK)
				}
			}
		}
		if r.repoFingerprint != "" {
			for _, rs := range m.wsBus.remoteByFP[r.repoFingerprint] {
				if rs != nil && (rs.ExpiresAt.IsZero() || rs.ExpiresAt.After(now)) {
					remotes = append(remotes, cloneRemoteSession(rs))
				}
			}
		}
	}
	m.wsBus.mu.Unlock()

	recentTouches = append(recentTouches, m.collectSettledPathTouches(wsKey, now)...)
	var hints []string
	var pingTargets []string
	for _, p := range overlapErr.Paths {
		owners, _, _ := m.attributePathOwners(wsKey, p, siblingWSKeys, solos, remotes, recentTouches)
		hints = append(hints, fmt.Sprintf("%s (owner: %s)", p, strings.Join(owners, ", ")))
		for _, o := range owners {
			if o == "unattributed" {
				continue
			}
			target := strings.Split(o, "/")[0]
			target = strings.Split(target, " ")[0]
			if target != "" && !slices.Contains(pingTargets, target) {
				pingTargets = append(pingTargets, target)
			}
		}
	}
	ping := ""
	if len(pingTargets) > 0 {
		ping = fmt.Sprintf("; coordinate via nex_workspace(action=\"message\", to=%q, intent=\"request_reply\", paths=%q, text=\"...\")",
			pingTargets[0], overlapErr.Paths)
	}
	return fmt.Errorf("%w [overlap owners: %s%s]", err, strings.Join(hints, "; "), ping)
}
