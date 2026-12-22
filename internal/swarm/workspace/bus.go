package workspace

import (
	"container/list"
	"context"
	"crypto/rand"
	"encoding/hex"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const (
	WorkspaceEventMessage       = "message"
	WorkspaceEventOverlapNotice = "overlap_notice"
	WorkspaceEventLeaseRequest  = "lease_request"
	WorkspaceEventLeaseYielded  = "lease_yielded"
	WorkspaceEventNote          = "note"

	workspaceEventCompactionBoundary = "compaction_boundary"

	maxCompletedSummariesPerRoom = 16
	completedSummaryRetentionTTL = 4 * time.Hour
	completedSummaryGraceTTL     = 30 * time.Minute
	maxLeaseWatchersPerRoom      = 256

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
	maxRecentTouchesPerRoom = 512

	overlapNoticeCooldown     = 60 * time.Second
	repoIdentityCacheTTL      = 15 * time.Second
	repoIdentityStaleTTL      = 5 * time.Minute
	dirtyPathsCacheTTL        = 1500 * time.Millisecond
	dirtyPathsStaleTTL        = 30 * time.Second
	workspaceSnapshotCacheTTL = 1500 * time.Millisecond
	workspaceSnapshotStaleTTL = 30 * time.Second
	listWorkspacesWorkers     = 8
	maxWorkspaceSeenCache     = 4096
	hookRepoIdentityTimeout   = 80 * time.Millisecond
	repoIdentityTimeout       = 2 * time.Second
	workspaceSeenMaxAge       = 24 * time.Hour

	workspaceLogMaxEvents   = 1000
	workspaceLogCompactKeep = 500
	workspaceLogMaxBytes    = 1 << 20

	maxWorkspaceHookLeaseLines   = 12
	maxWorkspaceHookEventLines   = 6
	maxWorkspaceHookSummaryCache = 512
	seenWriteDebounce            = 250 * time.Millisecond

	workspaceHookGuidance = "Guidance: Uncommitted diffs in peer-owned paths are live concurrent work — do NOT halt solely because the repo is dirty, and do NOT revert or run `git add -A` on peer files. Use `call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"status\"|\"claim\"|\"message\"|\"note\"|\"read\",...})` to inspect dirty-file owners, soft-claim paths, message peers, or share workspace notes."
)

type SoftPathClaim struct {
	Path      string    `json:"path"`
	Source    string    `json:"source,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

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

type RemoteWorkspaceSession struct {
	PeerNumber      string    `json:"peer_number"`
	PeerPrefix      string    `json:"peer_prefix"`
	PeerPubID       string    `json:"peer_pub_id,omitempty"`
	HostLabel       string    `json:"host_label,omitempty"`
	RepoFingerprint string    `json:"repo_fingerprint"`
	RootSwarmID     string    `json:"root_swarm_id,omitempty"`
	SessionID       string    `json:"session_id"`
	FullSessionID   string    `json:"full_session_id"`
	Kind            string    `json:"kind,omitempty"`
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

type WorkspaceArtifactRef struct {
	SwarmID  string `json:"swarm_id"`
	TaskName string `json:"task_name"`
	Slot     string `json:"slot,omitempty"`
	SHA256   string `json:"sha256"`
}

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
	Wake            *bool                 `json:"wake,omitempty"` // nil means the sender did not declare wake intent.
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

type WorkspaceSubRepo struct {
	Name            string `json:"name"`
	WSKey           string `json:"ws_key"`
	CommonDir       string `json:"common_dir,omitempty"`
	RepoFingerprint string `json:"repo_fingerprint,omitempty"`
	Branch          string `json:"branch,omitempty"`
	HeadSHA         string `json:"head_sha,omitempty"`
	DirtyCount      int    `json:"dirty_count,omitempty"`
	HasUnmerged     bool   `json:"has_unmerged,omitempty"`
}

type WorkspaceDirtyFile struct {
	Path          string     `json:"path"`
	Owners        []string   `json:"owners"`
	Scope         string     `json:"scope,omitempty"`
	LastTouchedAt *time.Time `json:"last_touched_at,omitempty"`
}

type WorkspaceStatusRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id,omitempty"`
	RootConvID    string   `json:"root_conv_id,omitempty"`
	IncludeDirty  *bool    `json:"include_dirty,omitempty"`
}

type WorkspaceStatusReport struct {
	WSKey           string                   `json:"ws_key"`
	GitCommonDir    string                   `json:"git_common_dir,omitempty"`
	RepoFingerprint string                   `json:"repo_fingerprint,omitempty"`
	IsMultiRepo     bool                     `json:"is_multi_repo,omitempty"`
	SubRepos        []WorkspaceSubRepo       `json:"sub_repos,omitempty"`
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
	PeerBlackboard  []model.BlackboardEntry  `json:"peer_blackboard,omitempty"`
	UpdatedAt       time.Time                `json:"updated_at"`
}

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

type WorkspaceReleaseRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id"`
	Paths         []string `json:"paths,omitempty"`
}

type WorkspaceNoteRequest struct {
	WSKey         string                `json:"ws_key,omitempty"`
	WorkspaceURIs []string              `json:"workspace_uris,omitempty"`
	CallerConvID  string                `json:"caller_conv_id,omitempty"`
	SwarmID       string                `json:"swarm_id,omitempty"`
	ID            string                `json:"id,omitempty"`
	Kind          string                `json:"kind,omitempty"`
	Title         string                `json:"title"`
	Body          string                `json:"body"`
	Status        string                `json:"status,omitempty"`
	SupersedesID  string                `json:"supersedes_id,omitempty"`
	Paths         []string              `json:"paths,omitempty"`
	Branch        string                `json:"branch,omitempty"`
	CommitSHA     string                `json:"commit_sha,omitempty"`
	ArtifactRef   *WorkspaceArtifactRef `json:"artifact_ref,omitempty"`
	FromLabel     string                `json:"from_label,omitempty"`
}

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

type WorkspaceReadResult struct {
	WSKey          string           `json:"ws_key"`
	HeadSeq        uint64           `json:"head_seq"`
	AppliedSince   uint64           `json:"applied_since"`
	NextSinceSeq   uint64           `json:"next_since_seq"`
	CursorAdvanced bool             `json:"cursor_advanced"`
	Events         []WorkspaceEvent `json:"events"`
}

type WorkspaceLeaveRequest struct {
	WSKey         string   `json:"ws_key,omitempty"`
	WorkspaceURIs []string `json:"workspace_uris,omitempty"`
	CallerConvID  string   `json:"caller_conv_id"`
}

type FileEditHookRequest struct {
	ConversationID     string   `json:"conversation_id"`
	RootConversationID string   `json:"root_conversation_id,omitempty"`
	WorkspacePaths     []string `json:"workspace_paths,omitempty"`
	ToolName           string   `json:"tool_name,omitempty"`
	EditedPath         string   `json:"edited_path"`
	StepIdx            int      `json:"step_idx,omitempty"`
}

type FileEditOverlap struct {
	Scope      string `json:"scope"`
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

type FileEditAdvisory struct {
	WSKey            string            `json:"ws_key"`
	RelPath          string            `json:"rel_path"`
	OutsideOwnedPath bool              `json:"outside_owned_path,omitempty"`
	Overlaps         []FileEditOverlap `json:"overlaps,omitempty"`
	NoticePosted     bool              `json:"notice_posted,omitempty"`
	AdvisoryText     string            `json:"advisory_text,omitempty"`
}

type (
	localSwarmMeta struct {
		SwarmID, RootSwarmID, Title, Goal string
		WSKeys                            []string
	}
	recentPathTouch struct {
		Path, Owner string
		TouchedAt   time.Time
		ExactEdit   bool
	}
	wsBusSeq struct {
		wsKey  string
		busSeq uint64
	}
)

type workspaceRoom struct {
	wsKey, gitCommonDir, repoFingerprint, branch, headSHA, lastHash, lastMarkerKey string
	version, busSeq                                                                uint64
	isMultiRepo, logLoaded, briefLoaded, pendingDiskCompact, pendingMarker         bool
	approxLogBytes                                                                 int64
	updatedAt                                                                      time.Time
	fileMu                                                                         sync.Mutex
	subRepos                                                                       []WorkspaceSubRepo
	subRepoByCommonDir, subRepoByFP, subRepoByWSKey                                map[string]string
	events, pendingDiskEvents                                                      []WorkspaceEvent
	completed                                                                      []CompletedSwarmSummary
	leaseWatchers                                                                  []softLeaseWatcher
	originMsgIDs, localSwarms                                                      map[string]struct{}
	solos                                                                          map[string]*WorkspaceSoloSession
	swarmCursors, leaseSeqs                                                        map[string]uint64
	threadTTL                                                                      map[string]int
	overlapCooldown                                                                map[string]time.Time
	soloWakeLog                                                                    map[string][]time.Time
	recentTouches                                                                  map[string]recentPathTouch
}

// workspaceBus is a Manager-owned, strictly leaf-locked peer workspace coordinator.
// LOCK INVARIANT: Never call aggregate ports, acquire the path index lock, or run external I/O under wb.mu.
type workspaceBus struct {
	pluginDataDir      string
	nowFn              func() time.Time
	hostLabel          string
	mu                 sync.Mutex
	rooms              map[string]*workspaceRoom
	swarms             map[string]localSwarmMeta
	byCommonDir        map[string]map[string]struct{}
	byRepoFP           map[string]map[string]struct{}
	remoteByFP         map[string]map[string]*RemoteWorkspaceSession
	repoCache          swrCache[string, repoIdentityInfo]
	dirtyCache         swrCache[string, dirtyPathsResult]
	statusCache        swrCache[string, *WorkspaceStatusReport]
	listCache          swrCache[string, []*WorkspaceStatusReport]
	seenCache          map[string]*list.Element
	seenLRU            *list.List
	seenDiskWritten    map[string]bool
	seenDiskPending    map[string]activeconv.WorkspaceSeen
	seenTimer          *time.Timer
	hookSummaryCache   map[string]workspaceHookSummaryEntry
	hookLeaseSnapshots map[hookLeaseKey]map[string]hookLeaseEntry
	hookLeaseSeen      map[hookLeaseKey]bool
	hookRoomStates     map[hookLeaseKey]hookRoomState
	memberActivity     sync.Map
	stateEpoch         atomic.Uint64
	bgClosing          bool
	bgWG               sync.WaitGroup
	repoFlight         flightGroup[repoIdentityInfo]
	dirtyFlight        flightGroup[dirtyPathsResult]
	logFlight          flightGroup[*workspaceRoom]
	dirtyPathsFn       func(context.Context, string) ([]string, bool, error)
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
		pluginDataDir: pluginDataDir, nowFn: nowFn, hostLabel: host,
		rooms: make(map[string]*workspaceRoom), swarms: make(map[string]localSwarmMeta),
		byCommonDir: make(map[string]map[string]struct{}), byRepoFP: make(map[string]map[string]struct{}),
		remoteByFP:         make(map[string]map[string]*RemoteWorkspaceSession),
		repoCache:          newSWRCache[string, repoIdentityInfo](repoIdentityCacheTTL, repoIdentityStaleTTL, false, cloneRepoIdentityInfo),
		dirtyCache:         newSWRCache[string, dirtyPathsResult](dirtyPathsCacheTTL, dirtyPathsStaleTTL, false, cloneDirtyPathsResult),
		statusCache:        newSWRCache[string, *WorkspaceStatusReport](workspaceSnapshotCacheTTL, workspaceSnapshotStaleTTL, true, cloneWorkspaceStatusReport),
		listCache:          newSWRCache[string, []*WorkspaceStatusReport](workspaceSnapshotCacheTTL, workspaceSnapshotStaleTTL, true, cloneWorkspaceStatusReports),
		seenCache:          make(map[string]*list.Element),
		seenLRU:            list.New(),
		seenDiskWritten:    make(map[string]bool),
		seenDiskPending:    make(map[string]activeconv.WorkspaceSeen),
		hookSummaryCache:   make(map[string]workspaceHookSummaryEntry),
		hookLeaseSnapshots: make(map[hookLeaseKey]map[string]hookLeaseEntry),
		hookLeaseSeen:      make(map[hookLeaseKey]bool),
		hookRoomStates:     make(map[hookLeaseKey]hookRoomState),
	}
}

func maxRemoteSessionsLimit() int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(envMaxRemoteSessions))); err == nil && n >= 16 && n <= 65536 {
		return n
	}
	return maxRemoteSessionsPerPeer
}

func isExpiredAt(exp, now time.Time) bool { return !exp.IsZero() && !exp.After(now) }

func (wb *workspaceBus) now() time.Time {
	if wb != nil && wb.nowFn != nil {
		return wb.nowFn().UTC()
	}
	return time.Now().UTC()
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

func (wb *workspaceBus) waitAsyncForTests() {
	if wb != nil {
		wb.bgWG.Wait()
	}
}

func (wb *workspaceBus) close() {
	if wb == nil {
		return
	}
	wb.mu.Lock()
	wb.bgClosing = true
	if wb.seenTimer != nil {
		wb.seenTimer.Stop()
		wb.seenTimer = nil
	}
	wb.mu.Unlock()
	wb.flushPendingSeenWrites()
	wb.bgWG.Wait()
}

func (wb *workspaceBus) SwarmTitle(swarmID string) string {
	if wb == nil || swarmID == "" {
		return ""
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return wb.swarms[swarmID].Title
}

func (wb *workspaceBus) relatedRoomKeysLocked(r *workspaceRoom, wsKey string) []string {
	keys := []string{wsKey}
	seen := map[string]struct{}{wsKey: {}}
	addKey := func(key string) {
		if _, dup := seen[key]; !dup {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	addCommonDir := func(cd string) {
		if cd == "" {
			return
		}
		for otherWK := range wb.byCommonDir[cd] {
			addKey(otherWK)
		}
	}
	if r != nil {
		addCommonDir(r.gitCommonDir)
		for _, sr := range r.subRepos {
			addCommonDir(sr.CommonDir)
		}
		// A registered child can have leases before its asynchronous Git
		// lookup finishes. Use the parent's known mount only during that gap.
		for key := range r.subRepoByWSKey {
			if child := wb.rooms[key]; child != nil && child.gitCommonDir == "" && !child.isMultiRepo {
				addKey(key)
			}
		}
	}
	return keys
}

func clampTTLSec(secs int, def, lo, hi time.Duration) time.Duration {
	if secs <= 0 {
		return def
	}
	return min(max(time.Duration(secs)*time.Second, lo), hi)
}

func cloneSoloSession(s *WorkspaceSoloSession) WorkspaceSoloSession {
	if s == nil {
		return WorkspaceSoloSession{}
	}
	cp := *s
	cp.SoftClaims = maps.Clone(s.SoftClaims)
	return cp
}

func cloneRemoteSession(s *RemoteWorkspaceSession) RemoteWorkspaceSession {
	if s == nil {
		return RemoteWorkspaceSession{}
	}
	cp := *s
	cp.WritePaths, cp.ReadPaths, cp.SoftPaths = slices.Clone(s.WritePaths), slices.Clone(s.ReadPaths), slices.Clone(s.SoftPaths)
	return cp
}

func canonicalPathsOverlap(a, b string) bool {
	return a != "" && b != "" && (a == "." || b == "." || a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/"))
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
	var out []string
	for _, raw := range in {
		if len(out) >= remaining {
			break
		}
		if canon, _, err := SanitizePathPattern(raw); err == nil && !slices.Contains(out, canon) {
			out = append(out, canon)
		}
	}
	slices.Sort(out)
	return out, len(out)
}

func remoteSessionProjectionEqual(a, b *RemoteWorkspaceSession) bool {
	return a != nil && b != nil && a.PeerPubID == b.PeerPubID && a.HostLabel == b.HostLabel && a.SessionID == b.SessionID &&
		a.Kind == b.Kind && a.Title == b.Title && a.Goal == b.Goal && a.Branch == b.Branch && a.HeadSHA == b.HeadSHA &&
		slices.Equal(a.WritePaths, b.WritePaths) && slices.Equal(a.ReadPaths, b.ReadPaths) && slices.Equal(a.SoftPaths, b.SoftPaths)
}

func randomWorkspaceID(prefix string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}

func NormalizeBusWSKeys(wsURIs []string) []string {
	var keys []string
	for _, raw := range wsURIs {
		if wk := activeconv.NormalizeWorkspaceKey(raw); wk != "" && wk != defaultWorkspaceTrieKey && !slices.Contains(keys, wk) {
			keys = append(keys, wk)
		}
	}
	return keys
}

func (m *Coordinator) notifyWorkspaceChanges(wsKeys []string, seqs []uint64, sessionID string, resolveRepo bool) {
	for i, wk := range wsKeys {
		if resolveRepo {
			_ = m.wsBus.resolveRepoIdentityNonBlocking(wk)
		}
		var seq uint64
		if i < len(seqs) {
			seq = seqs[i]
		}
		m.notifyChange("workspace:"+wk, seq)
		if sessionID != "" {
			m.scheduleWorkspaceLeaseBroadcast(wk, sessionID)
		}
	}
}

func (m *Coordinator) visitActiveMemberSwarms(convID string, fn func(cm model.ConvMembership, ls *SwarmView) bool) {
	for _, cm := range m.MembershipsForConversation(convID) {
		v, err := m.readSwarm(cm.SwarmID)
		if err != nil || v == nil || !v.Active {
			continue
		}
		if !fn(cm, v) {
			return
		}
	}
}

func (m *Coordinator) dispatchWorkspaceAsync(fn func(context.Context, MeshPublisher)) {
	if m == nil || m.mesh == nil {
		return
	}
	publisher := m.mesh.Publisher()
	if publisher == nil {
		return
	}
	m.wsBus.spawnAsync(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		fn(ctx, publisher)
	})
}

const WorkspaceEventCompactionBoundary = workspaceEventCompactionBoundary

const MaxPathsPerRemoteSession = maxPathsPerRemoteSession

const DefaultRecentTouchTTL = defaultRecentTouchTTL

const RepoIdentityTimeout = repoIdentityTimeout

const WorkspaceHookGuidance = workspaceHookGuidance
