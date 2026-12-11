package swarm

import (
	"bufio"
	"cmp"
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
	hookRepoIdentityTimeout   = 80 * time.Millisecond
	repoIdentityTimeout       = 2 * time.Second
	workspaceSeenMaxAge       = 24 * time.Hour

	workspaceLogMaxEvents   = 4000
	workspaceLogCompactKeep = 2000
	workspaceLogMaxBytes    = 4 << 20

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
	repoIdentityInfo struct {
		topLevel, commonDir, branch, headSHA, fingerprint string
		fetchedAt                                         time.Time
	}
	localSwarmMeta struct {
		SwarmID, RootSwarmID, Title, Goal string
		WSKeys                            []string
	}
	dirtyPathsResult struct {
		paths       []string
		hasUnmerged bool
		fetchedAt   time.Time
	}
	recentPathTouch struct {
		Path, Owner string
		TouchedAt   time.Time
		ExactEdit   bool
	}
	seenCacheLRUEntry struct {
		convID string
		seen   activeconv.WorkspaceSeen
	}
	wsBusSeq struct {
		wsKey  string
		busSeq uint64
	}
	workspaceHookSummaryEntry struct {
		leaseBodyLines      []string
		peerCount           int
		busEpoch, trieEpoch uint64
		minExpiryNano       int64
	}
	hookLeaseKey struct {
		convID, wsKey string
	}
	hookLeaseEntry struct {
		sig, line string
	}
	hookRoomState struct {
		trieEpoch uint64
		sibVerSum uint64
	}
	swrEntry[V any] struct {
		val       V
		fetchedAt time.Time
		epoch     uint64
	}
)

type swrCache[K comparable, V any] struct {
	entries    map[K]swrEntry[V]
	refreshing map[K]bool
	freshTTL   time.Duration
	staleTTL   time.Duration
	epochGated bool
	clone      func(V) V
}

func newSWRCache[K comparable, V any](freshTTL, staleTTL time.Duration, epochGated bool, clone func(V) V) swrCache[K, V] {
	return swrCache[K, V]{
		entries: make(map[K]swrEntry[V]), refreshing: make(map[K]bool),
		freshTTL: freshTTL, staleTTL: staleTTL, epochGated: epochGated, clone: clone,
	}
}

func (c *swrCache[K, V]) cloneVal(v V) V {
	if c.clone != nil {
		return c.clone(v)
	}
	return v
}

func (c *swrCache[K, V]) putLocked(key K, val V, now time.Time, epoch uint64) {
	c.entries[key] = swrEntry[V]{val: c.cloneVal(val), fetchedAt: now, epoch: epoch}
}

func (c *swrCache[K, V]) resolve(wb *workspaceBus, key K, bgTimeout time.Duration, compute func(ctx context.Context, bg bool) (V, uint64, bool, error)) (V, error) {
	now, curEpoch := wb.now(), uint64(0)
	if c.epochGated {
		curEpoch = wb.stateEpoch.Load()
	}
	wb.mu.Lock()
	ent, ok := c.entries[key]
	hit, needRefresh := false, false
	if ok && !ent.fetchedAt.IsZero() && (!c.epochGated || ent.epoch == curEpoch) {
		age := now.Sub(ent.fetchedAt)
		if age < c.freshTTL {
			hit = true
		} else if age < c.staleTTL {
			hit = true
			if !c.refreshing[key] {
				c.refreshing[key], needRefresh = true, true
			}
		}
	}
	wb.mu.Unlock()
	if hit {
		if needRefresh {
			runBG := func() {
				defer func() {
					wb.mu.Lock()
					delete(c.refreshing, key)
					wb.mu.Unlock()
				}()
				bgCtx, cancel := context.WithTimeout(context.Background(), bgTimeout)
				defer cancel()
				if fresh, startEpoch, store, err := compute(bgCtx, true); err == nil && store {
					wb.mu.Lock()
					if !c.epochGated || wb.stateEpoch.Load() == startEpoch {
						c.putLocked(key, fresh, wb.now(), startEpoch)
					}
					wb.mu.Unlock()
				}
			}
			if !wb.spawnAsync(runBG) {
				wb.mu.Lock()
				delete(c.refreshing, key)
				wb.mu.Unlock()
			}
		}
		return c.cloneVal(ent.val), nil
	}
	fresh, startEpoch, store, err := compute(context.Background(), false)
	if err == nil && store {
		wb.mu.Lock()
		if !c.epochGated || wb.stateEpoch.Load() == startEpoch {
			c.putLocked(key, fresh, wb.now(), startEpoch)
		}
		wb.mu.Unlock()
	}
	return fresh, err
}

type workspaceRoom struct {
	wsKey, gitCommonDir, repoFingerprint, branch, headSHA, lastHash, lastMarkerKey string
	version, busSeq                                                                uint64
	logLoaded, pendingDiskCompact, pendingMarker                                   bool
	approxLogBytes                                                                 int64
	updatedAt                                                                      time.Time
	fileMu                                                                         sync.Mutex
	events, pendingDiskEvents                                                      []WorkspaceEvent
	originMsgIDs, localSwarms                                                      map[string]struct{}
	solos                                                                          map[string]*WorkspaceSoloSession
	swarmCursors, leaseSeqs                                                        map[string]uint64
	threadTTL                                                                      map[string]int
	overlapCooldown                                                                map[string]time.Time
	soloWakeLog                                                                    map[string][]time.Time
	recentTouches                                                                  map[string]recentPathTouch
}

var workspaceLogTmpSeq atomic.Uint64

// workspaceBus is a Manager-owned, strictly leaf-locked peer workspace coordinator.
// LOCK INVARIANT: NEVER acquire Manager.mu, liveSwarm.mu, pathLeaseIndex.mu, or run external I/O under wb.mu.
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
	repoFlight         usageFlightGroup[repoIdentityInfo]
	dirtyFlight        usageFlightGroup[dirtyPathsResult]
	logFlight          usageFlightGroup[*workspaceRoom]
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
		repoCache:          newSWRCache[string, repoIdentityInfo](repoIdentityCacheTTL, repoIdentityStaleTTL, false, nil),
		dirtyCache:         newSWRCache[string, dirtyPathsResult](dirtyPathsCacheTTL, dirtyPathsStaleTTL, false, func(d dirtyPathsResult) dirtyPathsResult { d.paths = slices.Clone(d.paths); return d }),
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

// --- LRU WorkspaceSeen Cache & Debounced Persistence ---

func cloneWorkspaceSeenCopy(s activeconv.WorkspaceSeen) activeconv.WorkspaceSeen {
	return activeconv.WorkspaceSeen{ConversationID: s.ConversationID, UpdatedAt: s.UpdatedAt, Versions: maps.Clone(s.Versions), BusSeqs: maps.Clone(s.BusSeqs)}
}

func (wb *workspaceBus) flushPendingSeenWrites() {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	wb.mu.Lock()
	pending := wb.seenDiskPending
	if len(pending) > 0 {
		wb.seenDiskPending = make(map[string]activeconv.WorkspaceSeen)
		for convID := range pending {
			wb.seenDiskWritten[convID] = true
		}
	}
	wb.mu.Unlock()
	for convID, s := range pending {
		_ = activeconv.WriteWorkspaceSeen(wb.pluginDataDir, convID, s)
	}
}

func (wb *workspaceBus) scheduleSeenWrite(convID string, seen activeconv.WorkspaceSeen, forceSync bool) {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" || convID == "" || activeconv.IsSyntheticConvID(convID) {
		return
	}
	wb.mu.Lock()
	if forceSync || wb.bgClosing {
		if forceSync {
			wb.seenDiskWritten[convID] = true
			delete(wb.seenDiskPending, convID)
		}
		wb.mu.Unlock()
		_ = activeconv.WriteWorkspaceSeen(wb.pluginDataDir, convID, seen)
		return
	}
	wb.seenDiskPending[convID] = seen
	if wb.seenTimer == nil {
		wb.seenTimer = time.AfterFunc(seenWriteDebounce, func() {
			wb.mu.Lock()
			if wb.bgClosing {
				wb.seenTimer = nil
				wb.mu.Unlock()
				return
			}
			wb.seenTimer = nil
			wb.bgWG.Add(1)
			wb.mu.Unlock()
			defer wb.bgWG.Done()
			wb.flushPendingSeenWrites()
		})
	}
	wb.mu.Unlock()
}

func (wb *workspaceBus) putSeenCachedLocked(convID string, seen activeconv.WorkspaceSeen) bool {
	if wb == nil || convID == "" {
		return false
	}
	firstDiskWrite, cp := !wb.seenDiskWritten[convID], cloneWorkspaceSeenCopy(seen)
	if elem := wb.seenCache[convID]; elem != nil {
		elem.Value.(*seenCacheLRUEntry).seen = cp
		wb.seenLRU.MoveToFront(elem)
		return firstDiskWrite
	}
	for wb.seenLRU.Len() >= maxWorkspaceSeenCache {
		if oldest := wb.seenLRU.Back(); oldest != nil {
			wb.seenLRU.Remove(oldest)
			if oldEnt, ok := oldest.Value.(*seenCacheLRUEntry); ok {
				delete(wb.seenCache, oldEnt.convID)
			}
		} else {
			break
		}
	}
	wb.seenCache[convID] = wb.seenLRU.PushFront(&seenCacheLRUEntry{convID: convID, seen: cp})
	return firstDiskWrite
}

// --- SWR Git Dirty Paths & Repo Identity ---

func (wb *workspaceBus) invalidateSnapshotCachesLocked(wsKey string) {
	maps.DeleteFunc(wb.statusCache.entries, func(k string, _ swrEntry[*WorkspaceStatusReport]) bool { return strings.HasPrefix(k, wsKey+"|") })
	clear(wb.listCache.entries)
	wb.stateEpoch.Add(1)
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
		out := dirtyPathsResult{paths: slices.Clone(dPaths), hasUnmerged: hasUnmerged, fetchedAt: wb.now()}
		wb.mu.Lock()
		wb.dirtyCache.putLocked(wsKey, out, out.fetchedAt, 0)
		wb.invalidateSnapshotCachesLocked(wsKey)
		wb.mu.Unlock()
		return out, nil
	})
}

func (wb *workspaceBus) cachedDirtyPaths(ctx context.Context, wsKey string) ([]string, bool, error) {
	if wb == nil || wsKey == "" {
		return nil, false, nil
	}
	wb.mu.Lock()
	fn := wb.dirtyPathsFn
	wb.mu.Unlock()
	res, err := wb.dirtyCache.resolve(wb, wsKey, 2*time.Second, func(rCtx context.Context, bg bool) (dirtyPathsResult, uint64, bool, error) {
		if !bg {
			rCtx = ctx
		}
		out, fErr := wb.fetchAndStoreDirtyPaths(rCtx, wsKey, fn)
		return out, 0, false, fErr
	})
	return res.paths, res.hasUnmerged, err
}

func (wb *workspaceBus) updateRoomRepoIdentityLocked(r *workspaceRoom, id repoIdentityInfo, now time.Time) {
	if r == nil {
		return
	}
	updateIdx := func(idx map[string]map[string]struct{}, field *string, next string) bool {
		if next == "" || next == *field {
			return false
		}
		if *field != "" {
			setMapDelKey(idx, *field, r.wsKey)
		}
		*field = next
		setMapAddKey(idx, next, r.wsKey)
		return true
	}
	updateIdx(wb.byCommonDir, &r.gitCommonDir, id.commonDir)
	if updateIdx(wb.byRepoFP, &r.repoFingerprint, id.fingerprint) && wb.countActiveRemotesForFPLocked(id.fingerprint, now) > 0 {
		r.version++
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
	ctx = cmp.Or(ctx, context.Background())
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
			topLevel: activeconv.NormalizeWorkspaceKey(top), commonDir: activeconv.NormalizeWorkspaceKey(common),
			branch: br, headSHA: head, fingerprint: fp, fetchedAt: wb.now(),
		}, nil
	})
	if err != nil {
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			wb.mu.Lock()
			now := wb.now()
			wb.repoCache.putLocked(norm, repoIdentityInfo{fetchedAt: now}, now, 0)
			wb.mu.Unlock()
		}
		return repoIdentityInfo{}
	}
	wb.mu.Lock()
	wb.repoCache.putLocked(norm, info, info.fetchedAt, 0)
	if r := wb.rooms[norm]; r != nil {
		wb.updateRoomRepoIdentityLocked(r, info, wb.now())
	}
	wb.invalidateSnapshotCachesLocked(norm)
	wb.mu.Unlock()
	return info
}

func (wb *workspaceBus) resolveRepoIdentityNonBlocking(wsKey string) repoIdentityInfo {
	if wb == nil {
		return repoIdentityInfo{}
	}
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" || norm == defaultWorkspaceTrieKey {
		return repoIdentityInfo{}
	}
	now := wb.now()
	wb.mu.Lock()
	if ent, ok := wb.repoCache.entries[norm]; ok && !ent.fetchedAt.IsZero() && now.Sub(ent.fetchedAt) < repoIdentityCacheTTL {
		if r := wb.rooms[norm]; r != nil && (ent.val.commonDir != "" || ent.val.fingerprint != "" || ent.val.branch != "") {
			wb.updateRoomRepoIdentityLocked(r, ent.val, now)
		}
		wb.mu.Unlock()
		return ent.val
	}
	needRefresh := !wb.repoCache.refreshing[norm]
	wb.repoCache.refreshing[norm] = true
	wb.mu.Unlock()
	if needRefresh {
		started := wb.spawnAsync(func() {
			defer func() { wb.mu.Lock(); delete(wb.repoCache.refreshing, norm); wb.mu.Unlock() }()
			bgCtx, cancel := context.WithTimeout(context.Background(), repoIdentityTimeout)
			defer cancel()
			_ = wb.fetchAndStoreRepoIdentity(bgCtx, norm, repoIdentityTimeout)
		})
		if !started {
			wb.mu.Lock()
			delete(wb.repoCache.refreshing, norm)
			wb.mu.Unlock()
		}
	}
	return repoIdentityInfo{}
}

func (wb *workspaceBus) resolveRepoIdentity(ctx context.Context, wsKey string, maxWait time.Duration) repoIdentityInfo {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || norm == "" || norm == defaultWorkspaceTrieKey {
		return repoIdentityInfo{}
	}
	res, _ := wb.repoCache.resolve(wb, norm, repoIdentityTimeout, func(rCtx context.Context, bg bool) (repoIdentityInfo, uint64, bool, error) {
		wait := repoIdentityTimeout
		if !bg {
			rCtx, wait = ctx, maxWait
		}
		return wb.fetchAndStoreRepoIdentity(rCtx, norm, wait), 0, false, nil
	})
	return res
}

// --- Room Hydration & JSONL Disk Persistence ---

func (wb *workspaceBus) roomLogPath(wsKey string) (dir, logPath string) {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" || norm == "" {
		return "", ""
	}
	sum := sha256.Sum256([]byte(norm))
	return filepath.Join(wb.pluginDataDir, "workspaces"), filepath.Join(wb.pluginDataDir, "workspaces", hex.EncodeToString(sum[:])+".jsonl")
}

func (wb *workspaceBus) ensureRoomLocked(wsKey string) *workspaceRoom {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" {
		return nil
	}
	if r := wb.rooms[norm]; r != nil {
		return r
	}
	now, seedVer := wb.now(), uint64(0)
	if um := now.UnixMicro(); um > 0 {
		seedVer = uint64(um)
	}
	r := &workspaceRoom{
		wsKey: norm, version: seedVer, updatedAt: now,
		localSwarms: make(map[string]struct{}), solos: make(map[string]*WorkspaceSoloSession),
		swarmCursors: make(map[string]uint64), threadTTL: make(map[string]int),
		overlapCooldown: make(map[string]time.Time), soloWakeLog: make(map[string][]time.Time),
		leaseSeqs: make(map[string]uint64), recentTouches: make(map[string]recentPathTouch),
		originMsgIDs: make(map[string]struct{}),
	}
	wb.rooms[norm] = r
	wb.stateEpoch.Add(1)
	return r
}

func (wb *workspaceBus) applyRepoAndEnsureRoomLocked(rHydrated *workspaceRoom, wsKey string, id repoIdentityInfo, now time.Time) *workspaceRoom {
	r := rHydrated
	if r == nil {
		r = wb.ensureRoomLocked(wsKey)
	}
	if r != nil && (id.commonDir != "" || id.fingerprint != "" || id.branch != "") {
		wb.updateRoomRepoIdentityLocked(r, id, now)
	}
	return r
}

// hydrateRoom loads a room's marker and JSONL log strictly outside wb.mu.
func (wb *workspaceBus) hydrateRoom(wsKey string) *workspaceRoom {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || norm == "" || norm == defaultWorkspaceTrieKey {
		return nil
	}
	wb.mu.Lock()
	if r := wb.rooms[norm]; r != nil && r.logLoaded {
		wb.mu.Unlock()
		return r
	}
	wb.mu.Unlock()

	res, _ := wb.logFlight.do(context.Background(), norm, func(context.Context) (*workspaceRoom, error) {
		var seedVer, busSeq uint64
		var lastHash string
		var approxBytes int64
		var events []WorkspaceEvent
		originIDs, threadTTL := make(map[string]struct{}), make(map[string]int)
		if prev, ok, err := activeconv.ReadWorkspaceMarker(wb.pluginDataDir, norm); err == nil && ok {
			seedVer = prev.Version
		}
		if _, p := wb.roomLogPath(norm); p != "" {
			if info, err := os.Lstat(p); err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
				approxBytes = info.Size()
				if f, err := os.Open(p); err == nil {
					sc := bufio.NewScanner(f)
					sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
					for sc.Scan() {
						var ev WorkspaceEvent
						if line := strings.TrimSpace(sc.Text()); line != "" && json.Unmarshal([]byte(line), &ev) == nil {
							busSeq = max(busSeq, ev.Seq)
							lastHash = cmp.Or(ev.EntrySHA256, lastHash)
							if ev.OriginMsgID != "" {
								originIDs[ev.OriginMsgID] = struct{}{}
							}
							if ev.ThreadID != "" {
								threadTTL[ev.ThreadID] = ev.TTLHops
							}
							if ev.Kind != workspaceEventCompactionBoundary {
								events = append(events, ev)
							}
						}
					}
					_ = f.Close()
				}
			}
		}

		wb.mu.Lock()
		defer wb.mu.Unlock()
		r := wb.ensureRoomLocked(norm)
		r.version = max(r.version, seedVer)
		if !r.logLoaded {
			if len(r.events) == 0 && r.busSeq == 0 {
				r.busSeq, r.lastHash, r.events, r.approxLogBytes = busSeq, lastHash, events, approxBytes
				maps.Copy(r.originMsgIDs, originIDs)
				for tid, ttl := range threadTTL {
					if _, exists := r.threadTTL[tid]; !exists {
						r.threadTTL[tid] = ttl
					}
				}
			} else if len(events) > 0 {
				r.busSeq = max(r.busSeq, busSeq)
				maps.Copy(r.originMsgIDs, originIDs)
				r.events = append(events, r.events...)
			}
			r.logLoaded = true
			wb.stateEpoch.Add(1)
		}
		return r, nil
	})
	return res
}

func (wb *workspaceBus) hydrateRooms(wsKeys []string) {
	for _, wk := range wsKeys {
		_ = wb.hydrateRoom(wk)
	}
}

func (wb *workspaceBus) ensureRoomLogWritable(wsKey string) (dir, logPath string, err error) {
	if dir, logPath = wb.roomLogPath(wsKey); dir == "" || logPath == "" {
		return "", "", nil
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if err = os.MkdirAll(dir, 0o700); err != nil {
			return dir, logPath, err
		}
		_ = os.Chmod(dir, 0o700)
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return dir, logPath, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return dir, logPath, fmt.Errorf("workspaces log dir %q is not a regular directory", dir)
	}
	if fi, err := os.Lstat(logPath); err == nil && (fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular()) {
		return dir, logPath, fmt.Errorf("workspace log %q is not a regular file", logPath)
	}
	return dir, logPath, nil
}

func compactRoomEventsLocked(r *workspaceRoom) []WorkspaceEvent {
	if len(r.events) <= workspaceLogCompactKeep {
		return nil
	}
	kept := slices.Clone(r.events[len(r.events)-workspaceLogCompactKeep:])
	r.events = kept
	var approx int64
	for i := range kept {
		approx += int64(len(kept[i].Body) + len(kept[i].Title) + 256)
	}
	r.approxLogBytes = approx
	return kept
}

func (wb *workspaceBus) appendEventLocked(r *workspaceRoom, ev WorkspaceEvent) (WorkspaceEvent, error) {
	if r == nil {
		return WorkspaceEvent{}, errors.New("workspace room is nil")
	}
	now := wb.now()
	r.busSeq++
	ev.Seq, ev.WSKey = r.busSeq, r.wsKey
	if ev.Timestamp.IsZero() {
		ev.Timestamp = now
	}
	ev.RepoFingerprint = cmp.Or(ev.RepoFingerprint, r.repoFingerprint)
	ev.PrevSHA256 = r.lastHash
	cp := ev
	cp.EntrySHA256 = ""
	ev.EntrySHA256 = sha256JSON(cp)

	r.version++
	r.updatedAt, r.lastHash = now, ev.EntrySHA256
	if ev.OriginMsgID != "" {
		r.originMsgIDs[ev.OriginMsgID] = struct{}{}
	}
	r.events = append(r.events, ev)
	r.approxLogBytes += int64(len(ev.Body) + len(ev.Title) + 256)
	r.pendingDiskEvents = append(r.pendingDiskEvents, ev)
	wb.stateEpoch.Add(1)
	if (len(r.events) > workspaceLogMaxEvents || r.approxLogBytes > workspaceLogMaxBytes) && compactRoomEventsLocked(r) != nil {
		r.pendingDiskCompact, r.pendingDiskEvents = true, nil
	}
	wb.syncRoomMarkerLocked(r, now)
	return ev, nil
}

func (wb *workspaceBus) prepareMarkerLocked(r *workspaceRoom, now time.Time) (remove, changed bool, marker activeconv.WorkspaceMarker) {
	sw, so, rem := len(r.localSwarms), wb.countActiveSolosLocked(r, now), wb.countActiveRemotesForFPLocked(r.repoFingerprint, now)
	if sw == 0 && so == 0 && rem == 0 {
		changed = r.lastMarkerKey != ""
		r.lastMarkerKey = ""
		return true, changed, marker
	}
	key := fmt.Sprintf("%d:%d:%d:%d:%d:%s:%s", r.version, r.busSeq, sw, so, rem, r.gitCommonDir, r.repoFingerprint)
	if key == r.lastMarkerKey {
		return false, false, marker
	}
	r.lastMarkerKey = key
	return false, true, activeconv.WorkspaceMarker{
		WSKey: r.wsKey, GitCommonDir: r.gitCommonDir, RepoFP: r.repoFingerprint,
		Version: r.version, BusSeq: r.busSeq, ActiveSwarms: sw, ActiveSolos: so, ActiveRemotes: rem, UpdatedAt: now,
	}
}

func (wb *workspaceBus) syncRoomMarkerLocked(r *workspaceRoom, now time.Time) {
	if wb == nil || r == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	r.pendingMarker = true
	rm, chg, mk := wb.prepareMarkerLocked(r, now)
	if !chg {
		return
	}
	if rm {
		_ = activeconv.RemoveWorkspaceMarker(wb.pluginDataDir, r.wsKey)
	} else {
		_ = activeconv.WriteWorkspaceMarker(wb.pluginDataDir, r.wsKey, mk)
	}
}

func (wb *workspaceBus) flushRoomDisk(r *workspaceRoom) error {
	if wb == nil || r == nil {
		return nil
	}
	now := wb.now()
	r.fileMu.Lock()
	defer r.fileMu.Unlock()

	var compactNeeded, removeMarker, writeMarkerSet bool
	var keptSnapshot, toAppend []WorkspaceEvent
	var writeMarker activeconv.WorkspaceMarker

	wb.mu.Lock()
	if r.pendingDiskCompact {
		compactNeeded, keptSnapshot = true, slices.Clone(r.events)
		r.pendingDiskCompact, r.pendingDiskEvents = false, nil
	} else if len(r.pendingDiskEvents) > 0 {
		toAppend, r.pendingDiskEvents = r.pendingDiskEvents, nil
	}
	if r.pendingMarker && strings.TrimSpace(wb.pluginDataDir) != "" {
		r.pendingMarker = false
		rm, chg, mk := wb.prepareMarkerLocked(r, now)
		removeMarker, writeMarker, writeMarkerSet = rm && chg, mk, !rm && chg
	}
	wb.mu.Unlock()

	var firstErr error
	if _, p, err := wb.ensureRoomLogWritable(r.wsKey); err != nil {
		firstErr = err
	} else if p != "" && (compactNeeded || len(toAppend) > 0) {
		if compactNeeded && len(keptSnapshot) > 0 {
			firstErr = writeCompactedRoomLog(r.wsKey, p, keptSnapshot, now)
		} else if len(toAppend) > 0 {
			var buf []byte
			for _, ev := range toAppend {
				if line, mErr := json.Marshal(ev); mErr != nil {
					firstErr = cmp.Or(firstErr, mErr)
				} else {
					buf = append(append(buf, line...), '\n')
				}
			}
			if len(buf) > 0 {
				if f, oErr := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); oErr != nil {
					firstErr = oErr
				} else {
					_, wErr := f.Write(buf)
					var fileSize int64
					if st, sErr := f.Stat(); sErr == nil {
						fileSize = st.Size()
					}
					firstErr = cmp.Or(wErr, f.Close())
					_ = os.Chmod(p, 0o600)
					if fileSize > workspaceLogMaxBytes {
						wb.mu.Lock()
						kept := compactRoomEventsLocked(r)
						wb.mu.Unlock()
						if len(kept) > 0 {
							_ = writeCompactedRoomLog(r.wsKey, p, kept, now)
						}
					}
				}
			}
		}
	}
	if removeMarker {
		_ = activeconv.RemoveWorkspaceMarker(wb.pluginDataDir, r.wsKey)
	} else if writeMarkerSet {
		_ = activeconv.WriteWorkspaceMarker(wb.pluginDataDir, r.wsKey, writeMarker)
	}
	return firstErr
}

func writeCompactedRoomLog(wsKey, p string, kept []WorkspaceEvent, now time.Time) error {
	if len(kept) == 0 {
		return nil
	}
	boundary := WorkspaceEvent{
		Seq: max(kept[0].Seq, 1) - 1, Timestamp: now, WSKey: wsKey, Kind: workspaceEventCompactionBoundary,
		FromSession: "system", Body: fmt.Sprintf("compacted earlier workspace events (kept %d)", len(kept)), EntrySHA256: kept[0].PrevSHA256,
	}
	if kept[0].Seq == 0 {
		boundary.Seq = 0
	}
	return atomicWriteStream0600(p, &workspaceLogTmpSeq, func(w io.Writer) error {
		bw := bufio.NewWriterSize(w, 64*1024)
		for _, row := range append([]WorkspaceEvent{boundary}, kept...) {
			b, err := json.Marshal(row)
			if err != nil {
				return err
			}
			if _, err := bw.Write(append(b, '\n')); err != nil {
				return err
			}
		}
		return bw.Flush()
	})
}

// --- Room Activity Counting, Marker Reconciliation & Reaping ---

func (wb *workspaceBus) countActiveSolosLocked(r *workspaceRoom, now time.Time) (n int) {
	for _, s := range r.solos {
		if s != nil && !isExpiredAt(s.ExpiresAt, now) {
			n++
		}
	}
	return n
}

func (wb *workspaceBus) countActiveRemotesForFPLocked(repoFP string, now time.Time) (n int) {
	for _, rs := range wb.remoteByFP[repoFP] {
		if rs != nil && !isExpiredAt(rs.ExpiresAt, now) {
			n++
		}
	}
	return n
}

func (wb *workspaceBus) isRoomActiveLocked(r *workspaceRoom, now time.Time) bool {
	return r != nil && (len(r.localSwarms) > 0 || wb.countActiveSolosLocked(r, now) > 0 || wb.countActiveRemotesForFPLocked(r.repoFingerprint, now) > 0)
}

func (wb *workspaceBus) bumpRoomLocked(r *workspaceRoom, now time.Time, bumpEpoch bool) {
	r.version, r.updatedAt = r.version+1, now
	if bumpEpoch {
		wb.stateEpoch.Add(1)
	}
	wb.syncRoomMarkerLocked(r, now)
}

func (wb *workspaceBus) SwarmTitle(swarmID string) string {
	if wb == nil || swarmID == "" {
		return ""
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return wb.swarms[swarmID].Title
}

func (wb *workspaceBus) ReconcileMarkersOnStartup() {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	now, activeKeys := wb.now(), make(map[string]struct{})
	wb.mu.Lock()
	for wk, r := range wb.rooms {
		if wb.isRoomActiveLocked(r, now) {
			activeKeys[wk] = struct{}{}
			wb.syncRoomMarkerLocked(r, now)
		}
	}
	wb.mu.Unlock()
	_ = activeconv.ReconcileWorkspaceMarkers(wb.pluginDataDir, activeKeys)
	_ = activeconv.PruneWorkspaceSeen(wb.pluginDataDir, workspaceSeenMaxAge)
}

func flushSoftClaimsToTouchesLocked(r *workspaceRoom, s *WorkspaceSoloSession, now time.Time, only []string) {
	if s == nil || len(s.SoftClaims) == 0 {
		return
	}
	ownerTag := soloOwnerTag(s)
	record := func(p string, c SoftPathClaim) {
		recordRecentTouchLocked(r, p, ownerTag, cmp.Or(c.UpdatedAt, now), c.Source == "post_tool_use", now)
	}
	if len(only) == 0 {
		for p, c := range s.SoftClaims {
			record(p, c)
		}
		clear(s.SoftClaims)
		return
	}
	for _, p := range only {
		if c, ok := s.SoftClaims[p]; ok {
			record(p, c)
			delete(s.SoftClaims, p)
		}
	}
}

func pruneWakeTimestampsLocked(hist []time.Time, cutoff time.Time) []time.Time {
	return slices.DeleteFunc(hist, func(ts time.Time) bool { return !ts.After(cutoff) })
}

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

	expiredFPs := make(map[string]struct{})
	for fp, sessions := range wb.remoteByFP {
		maps.DeleteFunc(sessions, func(_ string, s *RemoteWorkspaceSession) bool {
			if s == nil || isExpiredAt(s.ExpiresAt, now) {
				expiredFPs[fp] = struct{}{}
				return true
			}
			return false
		})
		if len(sessions) == 0 {
			delete(wb.remoteByFP, fp)
		}
	}
	if len(expiredFPs) > 0 {
		wb.stateEpoch.Add(1)
	}

	for wk, r := range wb.rooms {
		if r == nil {
			continue
		}
		_, mutated := expiredFPs[r.repoFingerprint]
		for convID, s := range r.solos {
			if s == nil {
				delete(r.solos, convID)
				mutated = true
				continue
			}
			expSess, ownerTag := isExpiredAt(s.ExpiresAt, now), soloOwnerTag(s)
			for p, c := range s.SoftClaims {
				if expSess || isExpiredAt(c.ExpiresAt, now) {
					fb := c.ExpiresAt
					if !isExpiredAt(c.ExpiresAt, now) {
						fb = s.LastActiveAt
					}
					recordRecentTouchLocked(r, p, ownerTag, cmp.Or(c.UpdatedAt, fb), c.Source == "post_tool_use", now)
					delete(s.SoftClaims, p)
					mutated = true
				}
			}
			if expSess {
				delete(r.solos, convID)
				mutated = true
			}
		}
		maps.DeleteFunc(r.recentTouches, func(_ string, rt recentPathTouch) bool { return !rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) })
		maps.DeleteFunc(r.overlapCooldown, func(_ string, exp time.Time) bool { return !exp.After(now) })
		for wkKey, hist := range r.soloWakeLog {
			if kept := pruneWakeTimestampsLocked(hist, wakeCutoff); len(kept) == 0 {
				delete(r.soloWakeLog, wkKey)
			} else {
				r.soloWakeLog[wkKey] = kept
			}
		}
		if mutated {
			wb.bumpRoomLocked(r, now, true)
			changedWS = append(changedWS, wk)
		}
	}
	return changedWS
}

func (wb *workspaceBus) allocateSoloSessionIDLocked(r *workspaceRoom, convID string) string {
	if existing := r.solos[convID]; existing != nil && existing.SessionID != "" {
		return existing.SessionID
	}
	clean := strings.TrimSpace(convID)
	for _, n := range []int{8, 12, 16, len(clean)} {
		cand := "conv:" + clean[:min(n, len(clean))]
		clash := false
		for otherConv, s := range r.solos {
			if otherConv != convID && s != nil && s.SessionID == cand {
				clash = true
				break
			}
		}
		if !clash {
			return cand
		}
	}
	return "conv:" + clean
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

func normalizeBusWSKeys(wsURIs []string) []string {
	var keys []string
	for _, raw := range wsURIs {
		if wk := activeconv.NormalizeWorkspaceKey(raw); wk != "" && wk != defaultWorkspaceTrieKey && !slices.Contains(keys, wk) {
			keys = append(keys, wk)
		}
	}
	return keys
}

func (m *Manager) notifyWorkspaceChanges(wsKeys []string, seqs []uint64, sessionID string, resolveRepo bool) {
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

func (m *Manager) visitActiveMemberSwarms(convID string, fn func(cm ConvMembership, ls *liveSwarm) bool) {
	for _, cm := range m.MembershipsForConversation(convID) {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		cont := fn(cm, ls)
		ls.mu.RUnlock()
		if !cont {
			return
		}
	}
}

func (m *Manager) dispatchWorkspaceAsync(fn func(context.Context, WorkspaceMeshDispatcher)) {
	if m == nil || m.closing.Load() {
		return
	}
	disp := m.getWorkspaceMeshDispatcher()
	if disp == nil {
		return
	}
	m.asyncWG.Add(1)
	go func() {
		defer m.asyncWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		fn(ctx, disp)
	}()
}

// --- Manager Lifecycle Integration & Path Conflict Hints ---

func (m *Manager) registerSwarmWorkspace(swarmID, title, goal string, wsURIs []string) {
	m.registerSwarmWorkspaceWithRoot(swarmID, swarmID, title, goal, wsURIs)
}

func (m *Manager) registerSwarmWorkspaceWithRoot(swarmID, rootSwarmID, title, goal string, wsURIs []string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	rootSwarmID = cmp.Or(strings.TrimSpace(rootSwarmID), swarmID)
	isChild, keys := rootSwarmID != swarmID, normalizeBusWSKeys(wsURIs)
	if len(keys) == 0 {
		return
	}
	m.wsBus.hydrateRooms(keys)
	now := m.wsBus.now()
	var changedWS []string
	var seqs []uint64
	m.wsBus.mu.Lock()
	m.wsBus.swarms[swarmID] = localSwarmMeta{SwarmID: swarmID, RootSwarmID: rootSwarmID, Title: title, Goal: goal, WSKeys: slices.Clone(keys)}
	for _, wk := range keys {
		r := m.wsBus.ensureRoomLocked(wk)
		if r == nil {
			continue
		}
		_, rootPresent := r.localSwarms[rootSwarmID]
		r.localSwarms[swarmID] = struct{}{}
		m.wsBus.stateEpoch.Add(1)
		if !isChild || !rootPresent {
			m.wsBus.bumpRoomLocked(r, now, true)
			changedWS, seqs = append(changedWS, wk), append(seqs, r.busSeq)
		}
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(changedWS, seqs, swarmID, true)
}

func (m *Manager) registerWorktreeWorkspace(swarmID string, wt *worktree.Info) {
	if m == nil || m.wsBus == nil || wt == nil {
		return
	}
	wtKey := activeconv.NormalizeWorkspaceKey(wt.Path)
	if wtKey == "" || wtKey == defaultWorkspaceTrieKey {
		return
	}
	commonDir, repoRootKey, now := activeconv.NormalizeWorkspaceKey(wt.CommonGitDir), activeconv.NormalizeWorkspaceKey(wt.RepoRoot), m.wsBus.now()
	m.wsBus.mu.Lock()
	if r := m.wsBus.ensureRoomLocked(wtKey); r != nil {
		var repoFP string
		if pr := m.wsBus.rooms[repoRootKey]; pr != nil && repoRootKey != "" {
			commonDir, repoFP = cmp.Or(commonDir, pr.gitCommonDir), pr.repoFingerprint
		}
		m.wsBus.updateRoomRepoIdentityLocked(r, repoIdentityInfo{topLevel: wtKey, commonDir: commonDir, branch: wt.Branch, headSHA: wt.BaseCommit, fingerprint: repoFP, fetchedAt: now}, now)
	}
	m.wsBus.mu.Unlock()
}

func (m *Manager) unregisterSwarmWorkspace(swarmID string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	if ls, err := m.getLiveShallow(swarmID); err == nil && ls != nil {
		ls.mu.RLock()
		finalStatus := ""
		if ls.state != nil {
			finalStatus = ls.state.Status
		}
		ls.mu.RUnlock()
		if isTerminalNoteResolveStatus(finalStatus) {
			_ = m.ResolveSwarmWorkspaceNotes(swarmID, finalStatus)
		}
	}
	now := m.wsBus.now()
	var changedWS []string
	var seqs []uint64
	m.wsBus.mu.Lock()
	delete(m.wsBus.swarms, swarmID)
	for wk, r := range m.wsBus.rooms {
		if r != nil {
			if _, had := r.localSwarms[swarmID]; had {
				delete(r.localSwarms, swarmID)
				delete(r.swarmCursors, swarmID)
				m.wsBus.bumpRoomLocked(r, now, true)
				changedWS, seqs = append(changedWS, wk), append(seqs, r.busSeq)
			}
		}
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(changedWS, seqs, swarmID, false)
}

func isTerminalNoteResolveStatus(finalStatus string) bool {
	switch strings.ToLower(strings.TrimSpace(finalStatus)) {
	case SwarmStatusCompleted, SwarmStatusCancelled, "canceled":
		return true
	default:
		return false
	}
}

func isArchivableWorkspaceNoteKind(intent string) bool {
	switch strings.ToLower(strings.TrimSpace(intent)) {
	case "", "contract", "handoff":
		return true
	default:
		return false
	}
}

func workspaceNoteCanonicalID(ev WorkspaceEvent) string {
	if id := strings.TrimSpace(ev.ID); id != "" {
		return id
	}
	if ev.Seq > 0 {
		return fmt.Sprintf("ws-note-%d", ev.Seq)
	}
	return ""
}

// latestEffectiveWorkspaceNotes scans an append-only room event log and returns the
// latest state of each note ID alongside whether it has been resolved or superseded.
func latestEffectiveWorkspaceNotes(events []WorkspaceEvent) ([]WorkspaceEvent, map[string]bool) {
	order := make([]string, 0)
	byID := make(map[string]WorkspaceEvent)
	closedIDs := make(map[string]bool)
	for _, ev := range events {
		if ev.Kind != WorkspaceEventNote {
			continue
		}
		id := workspaceNoteCanonicalID(ev)
		if id == "" {
			continue
		}
		sup := strings.TrimSpace(ev.SupersedesID)
		if sup != "" && sup != id {
			closedIDs[sup] = true
		}
		if _, seen := byID[id]; !seen {
			order = append(order, id)
		}
		byID[id] = ev
		st := strings.ToLower(strings.TrimSpace(ev.Status))
		if st == BlackboardStatusResolved || st == BlackboardStatusSuperseded {
			closedIDs[id] = true
		} else if sup == id {
			delete(closedIDs, id)
		}
	}
	effective := make([]WorkspaceEvent, 0, len(order))
	for _, id := range order {
		ev := byID[id]
		if ev.SupersedesID != "" && ev.SupersedesID != id && closedIDs[id] {
			continue
		}
		effective = append(effective, ev)
	}
	return effective, closedIDs
}

// ResolveSwarmWorkspaceNotes auto-marks a swarm's open contract/handoff workspace notes as
// resolved on completion or cancellation, persisting hash-chained archive events to JSONL.
func (m *Manager) ResolveSwarmWorkspaceNotes(swarmID, finalStatus string) int {
	swarmID = strings.TrimSpace(swarmID)
	statusNorm := strings.ToLower(strings.TrimSpace(finalStatus))
	if m == nil || m.wsBus == nil || swarmID == "" || !isTerminalNoteResolveStatus(statusNorm) {
		return 0
	}

	wsSet := make(map[string]struct{})
	if ls, err := m.getLiveShallow(swarmID); err == nil && ls != nil {
		ls.mu.RLock()
		if ls.state != nil {
			for _, wk := range normalizeBusWSKeys(ls.state.WorkspaceURIs) {
				wsSet[wk] = struct{}{}
			}
			for _, mem := range ls.state.Members {
				if mem != nil && mem.Worktree != nil {
					if wtKey := activeconv.NormalizeWorkspaceKey(mem.Worktree.Path); wtKey != "" && wtKey != defaultWorkspaceTrieKey {
						wsSet[wtKey] = struct{}{}
					}
				}
			}
		}
		ls.mu.RUnlock()
	}

	m.wsBus.mu.Lock()
	for _, wk := range m.wsBus.swarms[swarmID].WSKeys {
		if wk != "" {
			wsSet[wk] = struct{}{}
		}
	}
	for wk, r := range m.wsBus.rooms {
		if r == nil {
			continue
		}
		if _, has := r.localSwarms[swarmID]; has || slices.ContainsFunc(r.events, func(ev WorkspaceEvent) bool {
			return ev.Kind == WorkspaceEventNote && ev.FromSession == swarmID
		}) {
			wsSet[wk] = struct{}{}
		}
	}
	m.wsBus.mu.Unlock()

	wsKeys := slices.Sorted(maps.Keys(wsSet))
	if len(wsKeys) == 0 {
		return 0
	}
	m.wsBus.hydrateRooms(wsKeys)

	now := m.wsBus.now()
	var resolvedCount int
	var flushed []*workspaceRoom
	var notifies []wsBusSeq

	m.wsBus.mu.Lock()
	for _, wk := range wsKeys {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		effective, closedIDs := latestEffectiveWorkspaceNotes(r.events)
		var lastSeq uint64
		for _, ev := range effective {
			noteID := workspaceNoteCanonicalID(ev)
			if noteID == "" || closedIDs[noteID] || ev.FromSession != swarmID || !isArchivableWorkspaceNoteKind(ev.Intent) {
				continue
			}
			evSt := strings.ToLower(strings.TrimSpace(ev.Status))
			if evSt != "" && evSt != BlackboardStatusOpen {
				continue
			}
			stored, aErr := m.wsBus.appendEventLocked(r, WorkspaceEvent{
				Timestamp:       now,
				RepoFingerprint: r.repoFingerprint,
				Kind:            WorkspaceEventNote,
				Intent:          cmp.Or(strings.ToLower(strings.TrimSpace(ev.Intent)), "contract"),
				Title:           ev.Title,
				Status:          BlackboardStatusResolved,
				SupersedesID:    noteID,
				ID:              noteID,
				FromSession:     swarmID,
				FromHost:        "local",
				FromLabel:       cmp.Or(ev.FromLabel, m.wsBus.swarms[swarmID].Title, swarmID),
				Paths:           slices.Clone(ev.Paths),
				Body:            fmt.Sprintf("auto-resolved on swarm %s (%s)", statusNorm, noteID),
				Branch:          r.branch,
				CommitSHA:       r.headSHA,
			})
			if aErr == nil {
				resolvedCount++
				lastSeq = stored.Seq
			}
		}
		if lastSeq > 0 {
			flushed = append(flushed, r)
			notifies = append(notifies, wsBusSeq{wk, lastSeq})
		}
	}
	m.wsBus.mu.Unlock()

	for _, r := range flushed {
		_ = m.wsBus.flushRoomDisk(r)
	}
	for _, n := range notifies {
		m.notifyChange("workspace:"+n.wsKey, n.busSeq)
	}
	return resolvedCount
}

func (m *Manager) notifyWorkspaceLeaseChanged(swarmID string, wsURIs []string) {
	if m == nil || m.wsBus == nil || swarmID == "" {
		return
	}
	keys, now := normalizeBusWSKeys(wsURIs), m.wsBus.now()
	if len(keys) == 0 {
		m.wsBus.mu.Lock()
		keys = slices.Clone(m.wsBus.swarms[swarmID].WSKeys)
		m.wsBus.mu.Unlock()
	}
	var leases []ActivePathLease
	if m.pathIndex != nil && len(keys) > 0 {
		leases = m.pathIndex.Snapshot(keys)
	}
	seqs := make([]uint64, len(keys))
	m.wsBus.mu.Lock()
	for i, wk := range keys {
		m.wsBus.invalidateSnapshotCachesLocked(wk)
		delete(m.wsBus.dirtyCache.entries, wk)
		if r := m.wsBus.ensureRoomLocked(wk); r != nil {
			for _, l := range leases {
				if l.WorkspaceKey == wk && l.Mode == "write" && !l.Pending {
					owner := l.SwarmID
					if l.Assignee != "" {
						owner = l.SwarmID + "/@" + l.Assignee
					}
					recordRecentTouchLocked(r, l.Path, owner, now, false, now)
				}
			}
			m.wsBus.bumpRoomLocked(r, now, false)
			seqs[i] = r.busSeq
		}
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(keys, seqs, swarmID, false)
}

func (m *Manager) reapWorkspaceBus(now time.Time) {
	if m == nil || m.wsBus == nil {
		return
	}
	m.mu.RLock()
	wakeWindow := m.peerWakeWindow
	m.mu.RUnlock()
	m.notifyWorkspaceChanges(m.wsBus.reapExpiredWithWindow(now, wakeWindow), nil, "", false)
	_ = activeconv.PruneWorkspaceSeen(m.pluginDataDir, workspaceSeenMaxAge)
}

func (m *Manager) resolveWSKey(wsKey string, wsURIs []string, callerConvID string) string {
	if k := activeconv.NormalizeWorkspaceKey(wsKey); k != "" && k != defaultWorkspaceTrieKey {
		return k
	}
	if keys := normalizeBusWSKeys(wsURIs); len(keys) > 0 {
		return keys[0]
	}
	if strings.TrimSpace(callerConvID) == "" {
		return ""
	}
	var found string
	m.visitActiveMemberSwarms(callerConvID, func(_ ConvMembership, ls *liveSwarm) bool {
		if keys := normalizeBusWSKeys(ls.state.WorkspaceURIs); len(keys) > 0 {
			found = keys[0]
			return false
		}
		return true
	})
	if found != "" {
		return found
	}
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	for wk, r := range m.wsBus.rooms {
		if r != nil && r.solos[callerConvID] != nil {
			return wk
		}
	}
	return ""
}

func (m *Manager) formatPathConflictErrorLocked(ls *liveSwarm, conflict *pathConflict) error {
	if conflict == nil {
		return nil
	}
	if conflict.SwarmID != "" && ls != nil && ls.state != nil && conflict.SwarmID != ls.state.SwarmID {
		titlePart := ""
		if ls.mgr != nil && ls.mgr.wsBus != nil {
			if t := ls.mgr.wsBus.SwarmTitle(conflict.SwarmID); t != "" {
				titlePart = fmt.Sprintf(" %q", t)
			}
		}
		return fmt.Errorf(
			"owned_paths lease conflict on %q: held by sibling swarm %s%s (task %q, @%s); wait until %q settles, use workspace=worktree, or coordinate via nex_workspace(action=\"message\", to=%q, intent=\"lease_request\", paths=[%q], text=\"...\")",
			conflict.Path, conflict.SwarmID, titlePart, conflict.TaskName, conflict.Assignee, conflict.TaskName, conflict.SwarmID, conflict.Path)
	}
	return fmt.Errorf("owned_paths lease conflict on %q: overlaps in-flight task %q (owned by @%s); wait until %q settles or use workspace=worktree",
		conflict.Path, conflict.TaskName, conflict.Assignee, conflict.TaskName)
}

// --- Solo Session Join/Claim/Release/Leave & Message/Note/Read ---

func (m *Manager) requireBusAndWSKey(rawWSKey string, wsURIs []string, callerConvID, requireConvAction string) (convID, wsKey string, err error) {
	if m == nil || m.wsBus == nil {
		return "", "", errors.New("workspace bus unavailable")
	}
	convID = strings.TrimSpace(callerConvID)
	if requireConvAction != "" && activeconv.IsSyntheticConvID(convID) {
		return "", "", fmt.Errorf("caller_conv_id is required to %s workspace", requireConvAction)
	}
	if wsKey = m.resolveWSKey(rawWSKey, wsURIs, convID); wsKey == "" {
		return "", "", errors.New("ws_key or workspace_uris is required")
	}
	return convID, wsKey, nil
}

func (wb *workspaceBus) upsertSoloSessionLocked(r *workspaceRoom, wsKey, convID, rootConvID, label, goal, singlePath string, multiPaths []string, source string, now time.Time, ttl time.Duration, explicitJoin, bumpEpoch bool) *WorkspaceSoloSession {
	s := r.solos[convID]
	if s == nil {
		s = &WorkspaceSoloSession{SessionID: wb.allocateSoloSessionIDLocked(r, convID), ConvID: convID, WSKey: wsKey, SoftClaims: make(map[string]SoftPathClaim)}
		r.solos[convID] = s
	}
	s.RootConvID, s.Label, s.Branch = cmp.Or(strings.TrimSpace(rootConvID), s.RootConvID), cmp.Or(label, s.Label), cmp.Or(r.branch, s.Branch)
	if g := strings.TrimSpace(goal); g != "" {
		s.Goal = truncateText(g, 240)
	}
	if explicitJoin {
		s.JoinedExplicit, s.ExpiresAt = true, now.Add(ttl)
	} else if s.ExpiresAt.Before(now.Add(ttl)) {
		s.ExpiresAt = now.Add(ttl)
	}
	s.LastActiveAt = now
	if s.SoftClaims == nil {
		s.SoftClaims = make(map[string]SoftPathClaim)
	}
	for _, p := range multiPaths {
		s.SoftClaims[p] = SoftPathClaim{Path: p, Source: source, UpdatedAt: now, ExpiresAt: now.Add(ttl)}
	}
	if singlePath != "" {
		s.SoftClaims[singlePath] = SoftPathClaim{Path: singlePath, Source: source, UpdatedAt: now, ExpiresAt: now.Add(ttl)}
	}
	wb.bumpRoomLocked(r, now, bumpEpoch)
	return s
}

func (m *Manager) WorkspaceJoin(req WorkspaceJoinRequest) (*WorkspaceSoloSession, error) {
	convID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "join")
	if err != nil {
		return nil, err
	}
	cleanPaths, err := SanitizePathList(req.Paths)
	if err != nil {
		return nil, fmt.Errorf("invalid paths: %w", err)
	}
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	now, ttl := m.wsBus.now(), clampTTLSec(req.TTLSeconds, defaultSoloSessionTTL, minSoloSessionTTL, maxSoloSessionTTL)
	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(nil, wsKey, id, now)
	s := m.wsBus.upsertSoloSessionLocked(r, wsKey, convID, req.RootConvID, truncateText(strings.TrimSpace(req.Label), 80), req.Goal, "", cleanPaths, "claim", now, ttl, true, true)
	out, busSeq := cloneSoloSession(s), r.busSeq
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges([]string{wsKey}, []uint64{busSeq}, out.SessionID, false)
	return &out, nil
}

func (m *Manager) WorkspaceClaim(req WorkspaceClaimRequest) (*WorkspaceSoloSession, error) {
	if len(req.Paths) == 0 {
		return nil, errors.New("paths is required for workspace claim")
	}
	return m.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey: req.WSKey, WorkspaceURIs: req.WorkspaceURIs, CallerConvID: req.CallerConvID,
		RootConvID: req.RootConvID, Label: req.Label, Goal: req.Goal, Paths: req.Paths, TTLSeconds: req.TTLSeconds,
	})
}

func (m *Manager) updateSoloRoom(rawWSKey string, wsURIs []string, callerConvID, errAction string, paths []string, dropAll bool) (*WorkspaceSoloSession, string, error) {
	convID, wsKey, err := m.requireBusAndWSKey(rawWSKey, wsURIs, callerConvID, errAction)
	if err != nil {
		return nil, "", err
	}
	var cleanPaths []string
	if !dropAll {
		if cleanPaths, err = SanitizePathList(paths); err != nil {
			return nil, "", fmt.Errorf("invalid paths: %w", err)
		}
	}
	now := m.wsBus.now()
	var out *WorkspaceSoloSession
	var sid string
	var busSeq uint64
	m.wsBus.mu.Lock()
	if r := m.wsBus.rooms[wsKey]; r != nil && r.solos[convID] != nil {
		s := r.solos[convID]
		sid = s.SessionID
		flushSoftClaimsToTouchesLocked(r, s, now, cleanPaths)
		if dropAll {
			delete(r.solos, convID)
		} else {
			s.LastActiveAt = now
			cp := cloneSoloSession(s)
			out = &cp
		}
		m.wsBus.bumpRoomLocked(r, now, true)
		busSeq = r.busSeq
	}
	m.wsBus.mu.Unlock()
	if sid != "" {
		m.notifyWorkspaceChanges([]string{wsKey}, []uint64{busSeq}, sid, false)
	}
	return out, convID + "|" + wsKey, nil
}

func (m *Manager) WorkspaceRelease(req WorkspaceReleaseRequest) (*WorkspaceSoloSession, error) {
	out, convWS, err := m.updateSoloRoom(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "release claims from", req.Paths, false)
	if err != nil {
		return nil, err
	}
	if out == nil {
		c, w, _ := strings.Cut(convWS, "|")
		return &WorkspaceSoloSession{ConvID: c, WSKey: w}, nil
	}
	return out, nil
}

func (m *Manager) WorkspaceLeave(req WorkspaceLeaveRequest) error {
	_, _, err := m.updateSoloRoom(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "leave", nil, true)
	return err
}

func validateWorkspaceChoice(raw, fallback, kind string, allowed ...string) (string, error) {
	v := cmp.Or(strings.ToLower(strings.TrimSpace(raw)), fallback)
	if slices.Contains(allowed, v) {
		return v, nil
	}
	return "", fmt.Errorf("invalid workspace %s %q", kind, raw)
}

func (m *Manager) resolveCallerSessionIdentity(wsKey, swarmIDHint, callerConvID, fromLabel string) (string, string) {
	trimLbl := strings.TrimSpace(fromLabel)
	if sid := strings.TrimSpace(swarmIDHint); sid != "" {
		return sid, cmp.Or(trimLbl, cmp.Or(m.wsBus.SwarmTitle(sid), sid))
	}
	if strings.TrimSpace(callerConvID) == "" {
		lbl := cmp.Or(trimLbl, "operator")
		return lbl, lbl
	}
	var fromSession, label, firstSwarm string
	m.visitActiveMemberSwarms(callerConvID, func(cm ConvMembership, ls *liveSwarm) bool {
		firstSwarm = cmp.Or(firstSwarm, cm.SwarmID)
		if wsKey != "" && !slices.Contains(normalizeBusWSKeys(ls.state.WorkspaceURIs), wsKey) {
			return true
		}
		lbl := trimLbl
		if lbl == "" {
			lbl = cmp.Or(ls.state.Title, cm.SwarmID)
			if cm.MemberName != "" && cm.MemberName != RoleCoordinator {
				lbl = "@" + cm.MemberName + "@" + lbl
			}
		}
		fromSession, label = cm.SwarmID, lbl
		return false
	})
	if fromSession != "" {
		return fromSession, label
	}
	if firstSwarm != "" {
		return firstSwarm, cmp.Or(trimLbl, firstSwarm)
	}
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	if r := m.wsBus.ensureRoomLocked(wsKey); r != nil {
		if s := r.solos[callerConvID]; s != nil {
			return s.SessionID, cmp.Or(trimLbl, s.Label)
		}
		return m.wsBus.allocateSoloSessionIDLocked(r, callerConvID), trimLbl
	}
	return "conv:" + shortStr(callerConvID, 8), trimLbl
}

func (m *Manager) prepareAndAppendWorkspaceEvent(rawWSKey string, wsURIs []string, callerConvID, swarmID, fromLabel string, paths []string, build func(r *workspaceRoom, fromSession, fromLabel string, cleanPaths []string, now time.Time) WorkspaceEvent) (*workspaceRoom, string, WorkspaceEvent, error) {
	convID, wsKey, err := m.requireBusAndWSKey(rawWSKey, wsURIs, callerConvID, "")
	if err != nil {
		return nil, "", WorkspaceEvent{}, err
	}
	cleanPaths, err := SanitizePathList(paths)
	if err != nil {
		return nil, "", WorkspaceEvent{}, fmt.Errorf("invalid paths: %w", err)
	}
	if _, _, err := m.wsBus.ensureRoomLogWritable(wsKey); err != nil {
		return nil, "", WorkspaceEvent{}, err
	}
	rHydrated, id := m.wsBus.hydrateRoom(wsKey), m.wsBus.resolveRepoIdentity(context.Background(), wsKey, repoIdentityTimeout)
	fromSession, resolvedLabel := m.resolveCallerSessionIdentity(wsKey, swarmID, convID, fromLabel)
	now := m.wsBus.now()

	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, id, now)
	stored, aErr := m.wsBus.appendEventLocked(r, build(r, fromSession, resolvedLabel, cleanPaths, now))
	m.wsBus.mu.Unlock()
	if aErr != nil {
		return nil, "", WorkspaceEvent{}, aErr
	}
	if fErr := m.wsBus.flushRoomDisk(r); fErr != nil {
		return nil, "", WorkspaceEvent{}, fErr
	}
	m.notifyChange("workspace:"+wsKey, stored.Seq)
	return r, wsKey, stored, nil
}

func (m *Manager) WorkspaceNote(req WorkspaceNoteRequest) (*WorkspaceEvent, error) {
	if strings.TrimSpace(req.Title) == "" && strings.TrimSpace(req.Body) == "" {
		return nil, errors.New("title or body is required for workspace note")
	}
	noteKind, err := validateWorkspaceChoice(req.Kind, "contract", "note kind", "contract", "hazard", "interface_reservation", "handoff")
	if err != nil {
		return nil, err
	}
	status := cmp.Or(strings.ToLower(strings.TrimSpace(req.Status)), BlackboardStatusOpen)
	if err := ValidateBlackboardStatus(status); err != nil {
		return nil, err
	}
	noteID := cmp.Or(strings.TrimSpace(req.ID), randomWorkspaceID("note"))
	_, _, stored, err := m.prepareAndAppendWorkspaceEvent(req.WSKey, req.WorkspaceURIs, req.CallerConvID, req.SwarmID, req.FromLabel, req.Paths, func(r *workspaceRoom, fromSession, fromLabel string, cleanPaths []string, now time.Time) WorkspaceEvent {
		return WorkspaceEvent{
			Timestamp: now, RepoFingerprint: r.repoFingerprint, Kind: WorkspaceEventNote, Intent: noteKind,
			Title: strings.TrimSpace(req.Title), Status: status, SupersedesID: strings.TrimSpace(req.SupersedesID), ID: noteID,
			FromSession: fromSession, FromHost: "local", FromLabel: fromLabel, Paths: cleanPaths, Body: req.Body,
			Branch: cmp.Or(strings.TrimSpace(req.Branch), r.branch), CommitSHA: cmp.Or(strings.TrimSpace(req.CommitSHA), r.headSHA),
			ArtifactRef: req.ArtifactRef,
		}
	})
	if err != nil {
		return nil, err
	}
	if stored.RepoFingerprint != "" {
		evCopy := stored
		evCopy.WSKey = ""
		m.dispatchWorkspaceAsync(func(ctx context.Context, disp WorkspaceMeshDispatcher) {
			_ = disp.BroadcastWorkspaceBlackboard(ctx, evCopy)
		})
	}
	return &stored, nil
}

func (wb *workspaceBus) resolveThreadTTLLocked(r *workspaceRoom, threadID string, reqTTL *int, explicitSilent bool) (int, bool) {
	if explicitSilent {
		if threadID != "" {
			r.threadTTL[threadID] = 0
		}
		return 0, true
	}
	eff := defaultThreadRootTTLHops
	if threadID != "" {
		if prev, exists := r.threadTTL[threadID]; exists {
			eff = max(prev-1, 0)
		}
		if reqTTL != nil {
			eff = min(eff, clampTTLHops(*reqTTL))
		}
		r.threadTTL[threadID] = eff
		return eff, eff == 0
	}
	if reqTTL != nil {
		eff = clampTTLHops(*reqTTL)
	}
	return eff, eff == 0
}

func (wb *workspaceBus) allowSoloWakeLocked(r *workspaceRoom, sender, recipientConv string, now time.Time, maxCap int, window time.Duration) bool {
	if maxCap <= 0 {
		maxCap = defaultPeerWakeCap
	}
	if window <= 0 {
		window = defaultPeerWakeWindow
	}
	key := sender + "->" + recipientConv
	kept := pruneWakeTimestampsLocked(r.soloWakeLog[key], now.Add(-window))
	r.soloWakeLog[key] = kept
	if len(kept) >= maxCap {
		return false
	}
	r.soloWakeLog[key] = append(kept, now)
	return true
}

func (m *Manager) WorkspaceMessage(req WorkspaceMessageRequest) (*WorkspaceEvent, error) {
	text := strings.TrimSpace(req.Text)
	if text == "" {
		return nil, errors.New("message text is required")
	}
	to := cmp.Or(strings.TrimSpace(req.To), "all")
	intent, err := validateWorkspaceChoice(req.Intent, "fyi", "message intent",
		"fyi", "request_reply", "lease_request", "lease_yielded", "handoff", "contract", "hazard", "interface_reservation")
	if err != nil {
		return nil, err
	}
	evKind := WorkspaceEventMessage
	if intent == "lease_request" {
		evKind = WorkspaceEventLeaseRequest
	} else if intent == "lease_yielded" {
		evKind = WorkspaceEventLeaseYielded
	}
	threadID := strings.TrimSpace(req.ThreadID)
	_, wsKey, stored, err := m.prepareAndAppendWorkspaceEvent(req.WSKey, req.WorkspaceURIs, req.CallerConvID, req.SwarmID, req.FromLabel, req.Paths, func(r *workspaceRoom, fromSession, fromLabel string, cleanPaths []string, now time.Time) WorkspaceEvent {
		effTTL, effSilent := m.wsBus.resolveThreadTTLLocked(r, threadID, req.TTLHops, req.Silent)
		return WorkspaceEvent{
			Timestamp: now, RepoFingerprint: r.repoFingerprint, Kind: evKind, Intent: intent,
			FromSession: fromSession, FromHost: "local", FromLabel: fromLabel, ToSession: to, ToMember: normalizeMemberName(req.ToMember),
			ThreadID: threadID, TTLHops: effTTL, Silent: effSilent, Paths: cleanPaths, Body: text,
			Branch: cmp.Or(strings.TrimSpace(req.Branch), r.branch), CommitSHA: cmp.Or(strings.TrimSpace(req.CommitSHA), r.headSHA),
			ArtifactRef: req.ArtifactRef,
		}
	})
	if err != nil {
		return nil, err
	}
	m.deliverWorkspaceEventLocalDedup(wsKey, stored, req.CallerConvID, req.RootConvID, req.Wake, make(map[string]struct{}), make(map[string]struct{}))
	m.deliverWorkspaceEventRemote(stored)
	return &stored, nil
}

func (wb *workspaceBus) relatedRoomKeysLocked(r *workspaceRoom, wsKey string) []string {
	keys := []string{wsKey}
	if r != nil && r.gitCommonDir != "" {
		for otherWK := range wb.byCommonDir[r.gitCommonDir] {
			if otherWK != wsKey {
				keys = append(keys, otherWK)
			}
		}
	}
	return keys
}

func (m *Manager) deliverWorkspaceEventLocalDedup(wsKey string, ev WorkspaceEvent, senderConvID, senderRootConvID string, explicitWake bool, seenSwarm, seenSolo map[string]struct{}) {
	to := cmp.Or(strings.TrimSpace(ev.ToSession), "all")
	if m == nil || m.wsBus == nil || strings.HasPrefix(to, "peer:") {
		return
	}
	now, isLocalSender := m.wsBus.now(), ev.FromHost == "" || ev.FromHost == "local"
	var targetSwarms []string
	var targetSolos []WorkspaceSoloSession

	m.wsBus.mu.Lock()
	var fromRoot string
	if isLocalSender {
		fromRoot = cmp.Or(m.wsBus.swarms[ev.FromSession].RootSwarmID, ev.FromSession)
		if _, ok := m.wsBus.swarms[ev.FromSession]; !ok {
			fromRoot = ""
		}
	}
	if r := m.wsBus.rooms[wsKey]; r != nil {
		for _, wk := range m.wsBus.relatedRoomKeysLocked(r, wsKey) {
			rm := m.wsBus.rooms[wk]
			if rm == nil {
				continue
			}
			for sid := range rm.localSwarms {
				if sid == ev.FromSession || (to != "all" && to != sid) {
					continue
				}
				if to == "all" {
					targetRoot := cmp.Or(m.wsBus.swarms[sid].RootSwarmID, sid)
					if targetRoot != sid || (fromRoot != "" && targetRoot == fromRoot) {
						continue
					}
				}
				if _, dup := seenSwarm[sid]; !dup {
					seenSwarm[sid] = struct{}{}
					targetSwarms = append(targetSwarms, sid)
				}
			}
			for _, s := range rm.solos {
				if s == nil || isExpiredAt(s.ExpiresAt, now) || s.SessionID == ev.FromSession || s.ConvID == senderConvID ||
					(senderRootConvID != "" && (s.RootConvID == senderRootConvID || s.ConvID == senderRootConvID)) || (to != "all" && to != s.SessionID && to != s.ConvID) {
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

	slices.Sort(targetSwarms)
	if isLocalSender && to != "all" && !strings.HasPrefix(to, "conv:") && len(targetSwarms) == 0 && to != ev.FromSession {
		if _, dup := seenSwarm[to]; !dup {
			if ls, err := m.getLiveShallow(to); err == nil && ls != nil && ls.active.Load() {
				seenSwarm[to] = struct{}{}
				targetSwarms = append(targetSwarms, to)
			}
		}
	}

	hostTag, intentLabel, pathNote := cmp.Or(ev.FromHost, "local"), cmp.Or(ev.Intent, "fyi"), ""
	if len(ev.Paths) > 0 {
		pathNote = " [paths: " + strings.Join(ev.Paths, ", ") + "]"
	}
	wakeSenderKey := cmp.Or(func() string {
		if !isLocalSender {
			return "host:" + ev.FromHost
		}
		return ""
	}(), ev.FromSession)
	wakeReason, promptBody := fmt.Sprintf("workspace peer %s (%s)", ev.FromSession, intentLabel), truncateText(ev.Body, 240)

	for _, sid := range targetSwarms {
		ls, err := m.getLiveShallow(sid)
		if err != nil || ls == nil || !ls.active.Load() || (to == "all" && ls.depth > 0) {
			continue
		}
		var wk *wakeRequest
		ls.mu.Lock()
		if ls.state.Status == SwarmStatusActive {
			targetMemName := cmp.Or(normalizeMemberName(ev.ToMember), RoleCoordinator)
			targetMem := ls.state.Members[targetMemName]
			if targetMem == nil || targetMem.State == MemberStateKilled {
				targetMemName, targetMem = RoleCoordinator, ls.state.Members[RoleCoordinator]
			}
			meta := map[string]string{
				"from_session": ev.FromSession, "from_host": hostTag, "ws_key": wsKey, "intent": ev.Intent,
				"thread_id": ev.ThreadID, "ttl_hops": strconv.Itoa(ev.TTLHops), "workspace_bus_seq": strconv.FormatUint(ev.Seq, 10),
			}
			channel := ""
			if ev.Silent {
				meta["silent"], channel = "true", "contracts"
				if ev.Intent == "hazard" || ev.Kind == WorkspaceEventOverlapNotice {
					channel = "hazards"
				}
			}
			entry, _ := ls.appendBoardLocked(BoardEntry{
				Kind: BoardKindSystem, Action: "workspace_peer_message", Author: "peer:" + ev.FromSession,
				Mentions: []string{targetMemName}, Channel: channel, Intent: ev.Intent, ThreadID: ev.ThreadID,
				Text: fmt.Sprintf("[workspace-peer %s (%s) intent=%s]%s %s", ev.FromSession, hostTag, intentLabel, pathNote, truncateText(ev.Body, 2000)),
				Meta: meta,
			})
			_ = ls.flushDirtyLocked()
			if !ev.Silent && targetMem != nil && targetMem.ConversationID != "" && ls.allowPeerWakeLocked("peer:"+wakeSenderKey, targetMemName, now) {
				wk = &wakeRequest{
					swarmID: sid, memberName: targetMemName, convID: targetMem.ConversationID, modelEnum: targetMem.ModelEnum, seq: entry.Seq,
					reason: wakeReason, urgentPeer: ev.Intent == "request_reply" || ev.Intent == "lease_request",
					actionPrompt: fmt.Sprintf("- External workspace peer %q (%s, intent=%s) sent message #%d%s: %s\n- Reply via `nex_workspace(action=\"message\", to=%q, intent=\"fyi\", text=\"...\")` (never mutate peer files without coordination).",
						ev.FromSession, hostTag, intentLabel, ev.Seq, pathNote, promptBody, ev.FromSession),
				}
			}
		}
		ls.mu.Unlock()
		if wk != nil && m.waker != nil {
			m.waker.ScheduleEvent(*wk)
		}
		m.scheduleActiveConvsSync()
	}

	if !ev.Silent && (ev.Intent == "request_reply" || ev.Intent == "lease_request" || explicitWake) && m.waker != nil && len(targetSolos) > 0 {
		m.mu.RLock()
		capCount, window := m.peerWakeCap, m.peerWakeWindow
		m.mu.RUnlock()
		for _, solo := range targetSolos {
			if activeconv.IsSyntheticConvID(solo.ConvID) {
				continue
			}
			m.wsBus.mu.Lock()
			rm := m.wsBus.rooms[solo.WSKey]
			allowed := rm != nil && m.wsBus.allowSoloWakeLocked(rm, wakeSenderKey, solo.ConvID, now, capCount, window)
			m.wsBus.mu.Unlock()
			if allowed {
				m.waker.ScheduleEvent(wakeRequest{
					swarmID: "workspace:" + solo.WSKey, memberName: solo.SessionID, convID: solo.ConvID, seq: ev.Seq, reason: wakeReason, urgentPeer: true,
					actionPrompt: fmt.Sprintf("- Workspace peer %q (%s, intent=%s) sent message #%d%s: %s\n- Reply via `call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"message\",\"to\":%q,\"intent\":\"fyi\",\"text\":\"...\"})`.",
						ev.FromSession, hostTag, intentLabel, ev.Seq, pathNote, promptBody, ev.FromSession),
				})
			}
		}
	}
}

func (m *Manager) deliverWorkspaceEventRemote(ev WorkspaceEvent) {
	if m == nil || m.wsBus == nil || ev.RepoFingerprint == "" {
		return
	}
	to := strings.TrimSpace(ev.ToSession)
	var peerPrefixes []string
	if strings.HasPrefix(to, "peer:") {
		if parts := strings.SplitN(to, ":", 3); len(parts) >= 2 && strings.TrimSpace(parts[1]) != "" {
			peerPrefixes = []string{strings.TrimSpace(parts[1])}
		}
	} else if to == "" || to == "all" {
		now := m.wsBus.now()
		m.wsBus.mu.Lock()
		for _, rs := range m.wsBus.remoteByFP[ev.RepoFingerprint] {
			if rs != nil && !isExpiredAt(rs.ExpiresAt, now) && rs.PeerPrefix != "" && !slices.Contains(peerPrefixes, rs.PeerPrefix) {
				peerPrefixes = append(peerPrefixes, rs.PeerPrefix)
			}
		}
		m.wsBus.mu.Unlock()
		slices.Sort(peerPrefixes)
	}
	if len(peerPrefixes) == 0 {
		return
	}
	evWire := ev
	evWire.WSKey, evWire.OriginMsgID = "", cmp.Or(evWire.OriginMsgID, randomWorkspaceID("wmsg"))
	for _, pfx := range peerPrefixes {
		target := pfx
		m.dispatchWorkspaceAsync(func(ctx context.Context, disp WorkspaceMeshDispatcher) {
			_ = disp.SendWorkspaceMessage(ctx, target, evWire)
		})
	}
}

func callerLastReadLocked(r *workspaceRoom, callerConvID, swarmID string) (lastRead uint64) {
	if callerConvID != "" && r.solos[callerConvID] != nil {
		lastRead = r.solos[callerConvID].LastReadSeq
	}
	if swarmID != "" {
		lastRead = max(lastRead, r.swarmCursors[swarmID])
	}
	return lastRead
}

func unreadEventsStart(events []WorkspaceEvent, seq uint64) int {
	if seq == 0 || len(events) == 0 {
		return 0
	}
	return sort.Search(len(events), func(i int) bool { return events[i].Seq > seq })
}

func (m *Manager) WorkspaceRead(req WorkspaceReadRequest) (*WorkspaceReadResult, error) {
	convID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "")
	if err != nil {
		return nil, err
	}
	kindFilter, fromFilter, pathFilter := strings.ToLower(strings.TrimSpace(req.Kind)), strings.TrimSpace(req.From), ""
	if strings.TrimSpace(req.Path) != "" {
		if pathFilter, _, err = SanitizePathPattern(req.Path); err != nil {
			return nil, fmt.Errorf("invalid path filter: %w", err)
		}
	}
	isFiltered, swarmID := kindFilter != "" || pathFilter != "" || fromFilter != "", strings.TrimSpace(req.SwarmID)
	if swarmID == "" && convID != "" {
		swarmID, _ = m.SwarmIDForConversation(convID)
	}
	limit := min(max(req.Limit, 1), 500)
	if req.Limit <= 0 {
		limit = 50
	}

	rHydrated := m.wsBus.hydrateRoom(wsKey)
	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, repoIdentityInfo{}, m.wsBus.now())
	appliedSince := req.SinceSeq
	if req.UnreadOnly && appliedSince == 0 {
		appliedSince = callerLastReadLocked(r, convID, swarmID)
	}
	var out []WorkspaceEvent
	for i := unreadEventsStart(r.events, appliedSince); i < len(r.events); i++ {
		ev := r.events[i]
		if ev.Kind == workspaceEventCompactionBoundary || ev.Seq <= appliedSince ||
			(kindFilter != "" && strings.ToLower(ev.Kind) != kindFilter && strings.ToLower(ev.Intent) != kindFilter) ||
			(fromFilter != "" && ev.FromSession != fromFilter && ev.FromLabel != fromFilter) {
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
	} else if !isFiltered {
		nextSince = max(nextSince, r.busSeq)
	}
	cursorAdvanced := false
	if !isFiltered && nextSince > 0 {
		if convID != "" && r.solos[convID] != nil && nextSince > r.solos[convID].LastReadSeq {
			r.solos[convID].LastReadSeq, cursorAdvanced = nextSince, true
		}
		if swarmID != "" && nextSince > r.swarmCursors[swarmID] {
			r.swarmCursors[swarmID], cursorAdvanced = nextSince, true
		}
	}
	headSeq := r.busSeq
	m.wsBus.mu.Unlock()
	return &WorkspaceReadResult{WSKey: wsKey, HeadSeq: headSeq, AppliedSince: appliedSince, NextSinceSeq: nextSince, CursorAdvanced: cursorAdvanced, Events: out}, nil
}

// --- Workspace Status, Attribution & Active Listing (SWR Cached) ---

func cloneWorkspaceStatusReport(rep *WorkspaceStatusReport) *WorkspaceStatusReport {
	if rep == nil {
		return nil
	}
	cp := *rep
	cp.Swarms = slices.Clone(rep.Swarms)
	for i := range cp.Swarms {
		cp.Swarms[i].Leases = slices.Clone(cp.Swarms[i].Leases)
	}
	cp.Solos = make([]WorkspaceSoloSession, len(rep.Solos))
	for i := range rep.Solos {
		cp.Solos[i] = cloneSoloSession(&rep.Solos[i])
	}
	cp.Remotes = make([]RemoteWorkspaceSession, len(rep.Remotes))
	for i := range rep.Remotes {
		cp.Remotes[i] = cloneRemoteSession(&rep.Remotes[i])
	}
	cp.Leases, cp.Notes, cp.PeerBlackboard = slices.Clone(rep.Leases), slices.Clone(rep.Notes), slices.Clone(rep.PeerBlackboard)
	cp.DirtyFiles = slices.Clone(rep.DirtyFiles)
	for i := range cp.DirtyFiles {
		cp.DirtyFiles[i].Owners = slices.Clone(rep.DirtyFiles[i].Owners)
		if rep.DirtyFiles[i].LastTouchedAt != nil {
			t := *rep.DirtyFiles[i].LastTouchedAt
			cp.DirtyFiles[i].LastTouchedAt = &t
		}
	}
	return &cp
}

func cloneWorkspaceStatusReports(list []*WorkspaceStatusReport) []*WorkspaceStatusReport {
	out := make([]*WorkspaceStatusReport, len(list))
	for i, rep := range list {
		out[i] = cloneWorkspaceStatusReport(rep)
	}
	return out
}

func (m *Manager) computeCallerUnreadCount(wsKey, callerConvID string) (unread int) {
	if callerConvID = strings.TrimSpace(callerConvID); m == nil || m.wsBus == nil || wsKey == "" || callerConvID == "" {
		return 0
	}
	callerSwarmID, _ := m.SwarmIDForConversation(callerConvID)
	rHydrated := m.wsBus.hydrateRoom(wsKey)
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	r := cmp.Or(rHydrated, m.wsBus.rooms[wsKey])
	if r == nil {
		return 0
	}
	lastRead := callerLastReadLocked(r, callerConvID, callerSwarmID)
	if lastRead >= r.busSeq {
		return 0
	}
	for i := unreadEventsStart(r.events, lastRead); i < len(r.events); i++ {
		if r.events[i].Kind != workspaceEventCompactionBoundary && r.events[i].Seq > lastRead {
			unread++
		}
	}
	return unread
}

func (m *Manager) WorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	callerConvID, wsKey, err := m.requireBusAndWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID, "")
	if err != nil {
		return nil, err
	}
	ctx = cmp.Or(ctx, context.Background())
	includeDirty := req.IncludeDirty == nil || *req.IncludeDirty
	cacheKey := wsKey + "|dirty=" + strconv.FormatBool(includeDirty)
	rep, err := m.wsBus.statusCache.resolve(m.wsBus, cacheKey, 5*time.Second, func(rCtx context.Context, bg bool) (*WorkspaceStatusReport, uint64, bool, error) {
		startEpoch := m.wsBus.stateEpoch.Load()
		if !bg {
			rCtx = ctx
		}
		fresh, cErr := m.computeWorkspaceStatus(rCtx, WorkspaceStatusRequest{WSKey: wsKey, IncludeDirty: &includeDirty})
		return fresh, startEpoch, cErr == nil && fresh != nil, cErr
	})
	if err == nil && rep != nil && callerConvID != "" {
		rep.UnreadCount = m.computeCallerUnreadCount(wsKey, callerConvID)
	}
	return rep, err
}

type roomPeersSnapshot struct {
	gitCommonDir, repoFP, branch, headSHA string
	version, busSeq                       uint64
	minExpiryNano                         int64
	updatedAt                             time.Time
	localSwarmIDs, siblingWSKeys          []string
	swarmRoots, swarmTitles, branchBySib  map[string]string
	solos, siblingSolos                   []WorkspaceSoloSession
	remotes                               []RemoteWorkspaceSession
	recentTouches                         []recentPathTouch
}

func (wb *workspaceBus) snapshotRoomPeersLocked(r *workspaceRoom, wsKey string, now time.Time, includeSiblingSolos bool) roomPeersSnapshot {
	snap := roomPeersSnapshot{
		gitCommonDir: r.gitCommonDir, repoFP: r.repoFingerprint, branch: r.branch, headSHA: r.headSHA,
		version: r.version, busSeq: r.busSeq, updatedAt: r.updatedAt, recentTouches: snapshotRecentTouchesLocked(r, now),
		swarmRoots: make(map[string]string), swarmTitles: make(map[string]string), branchBySib: make(map[string]string),
	}
	trackExp := func(exp time.Time) {
		if !exp.IsZero() && (snap.minExpiryNano == 0 || exp.UnixNano() < snap.minExpiryNano) {
			snap.minExpiryNano = exp.UnixNano()
		}
	}
	seenSwarm := make(map[string]struct{})
	addSwarms := func(rm *workspaceRoom) {
		for sid := range rm.localSwarms {
			snap.swarmRoots[sid], snap.swarmTitles[sid] = cmp.Or(wb.swarms[sid].RootSwarmID, sid), wb.swarms[sid].Title
			if _, dup := seenSwarm[sid]; !dup {
				seenSwarm[sid] = struct{}{}
				snap.localSwarmIDs = append(snap.localSwarmIDs, sid)
			}
		}
	}
	addSwarms(r)
	for _, s := range r.solos {
		if s != nil && !isExpiredAt(s.ExpiresAt, now) {
			trackExp(s.ExpiresAt)
			for _, cl := range s.SoftClaims {
				if cl.ExpiresAt.After(now) {
					trackExp(cl.ExpiresAt)
				}
			}
			snap.solos = append(snap.solos, cloneSoloSession(s))
		}
	}
	for _, otherWK := range wb.relatedRoomKeysLocked(r, wsKey)[1:] {
		snap.siblingWSKeys = append(snap.siblingWSKeys, otherWK)
		if sr := wb.rooms[otherWK]; sr != nil {
			snap.branchBySib[otherWK] = sr.branch
			addSwarms(sr)
			if includeSiblingSolos {
				for _, s := range sr.solos {
					if s != nil && !isExpiredAt(s.ExpiresAt, now) {
						snap.siblingSolos = append(snap.siblingSolos, cloneSoloSession(s))
					}
				}
			}
		}
	}
	for _, rs := range wb.remoteByFP[r.repoFingerprint] {
		if rs != nil && !isExpiredAt(rs.ExpiresAt, now) {
			trackExp(rs.ExpiresAt)
			snap.remotes = append(snap.remotes, cloneRemoteSession(rs))
		}
	}
	slices.Sort(snap.localSwarmIDs)
	slices.Sort(snap.siblingWSKeys)
	slices.SortFunc(snap.solos, func(a, b WorkspaceSoloSession) int { return cmp.Compare(a.SessionID, b.SessionID) })
	slices.SortFunc(snap.remotes, func(a, b RemoteWorkspaceSession) int { return cmp.Compare(a.FullSessionID, b.FullSessionID) })
	return snap
}

func (m *Manager) buildSwarmPeerSummary(ctx context.Context, sid, wsKey, defaultBranch string, leases []ActivePathLease) (WorkspaceSwarmPeer, []BlackboardEntry, bool) {
	ls, err := m.getLiveShallow(sid)
	if err != nil || ls == nil || !ls.active.Load() {
		return WorkspaceSwarmPeer{}, nil, false
	}
	ls.mu.RLock()
	if ls.state.Status != SwarmStatusActive {
		ls.mu.RUnlock()
		return WorkspaceSwarmPeer{}, nil, false
	}
	rootID := ls.state.SwarmID
	if ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
		rootID = ls.state.Lineage.RootSwarmID
	}
	peerWS, isIsolated := wsKey, true
	for _, u := range ls.state.WorkspaceURIs {
		if nk := activeconv.NormalizeWorkspaceKey(u); nk == wsKey {
			peerWS, isIsolated = nk, false
			break
		} else if nk != "" {
			peerWS = nk
		}
	}
	activeTasks, activeMembers := 0, 0
	for _, t := range ls.state.Tasks {
		if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
			activeTasks++
		}
	}
	for _, mem := range ls.state.Members {
		if mem != nil && mem.State != MemberStateKilled {
			activeMembers++
		}
	}
	peer := WorkspaceSwarmPeer{
		SwarmID: ls.state.SwarmID, RootSwarmID: rootID, Title: ls.state.Title,
		Goal: truncateText(ls.state.GoalPurpose, 200), WSKey: peerWS, IsolatedWorktree: isIsolated,
		ActiveTasks: activeTasks, ActiveMembers: activeMembers, Leases: leases,
	}
	ls.mu.RUnlock()
	if isIsolated && peerWS != "" {
		peer.Branch = m.wsBus.resolveRepoIdentity(ctx, peerWS, 80*time.Millisecond).branch
	} else {
		peer.Branch = defaultBranch
	}
	var bbEntries []BlackboardEntry
	if bb, bErr := ls.getOrInitBlackboard(); bErr == nil && bb != nil {
		bbEntries = bb.SnapshotForKinds(BlackboardKindContract, BlackboardKindHazard, BlackboardKindInterfaceReservation)
	}
	return peer, bbEntries, true
}

func (m *Manager) computeWorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	wsKey := cmp.Or(req.WSKey, m.resolveWSKey(req.WSKey, req.WorkspaceURIs, req.CallerConvID))
	if wsKey == "" {
		return nil, errors.New("ws_key or workspace_uris is required")
	}
	rHydrated, id, now := m.wsBus.hydrateRoom(wsKey), m.wsBus.resolveRepoIdentity(ctx, wsKey, repoIdentityTimeout), m.wsBus.now()
	var notes []WorkspaceEvent
	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(rHydrated, wsKey, id, now)
	effectiveNotes, closedNoteIDs := latestEffectiveWorkspaceNotes(r.events)
	for _, ev := range effectiveNotes {
		id := workspaceNoteCanonicalID(ev)
		if id != "" && closedNoteIDs[id] {
			continue
		}
		notes = append(notes, ev)
	}
	if len(notes) > 50 {
		notes = notes[len(notes)-50:]
	}
	snap := m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, false)
	m.wsBus.mu.Unlock()

	leases := m.pathIndex.Snapshot([]string{wsKey})
	leasesBySwarm := make(map[string][]ActivePathLease)
	for _, l := range m.pathIndex.Snapshot(append([]string{wsKey}, snap.siblingWSKeys...)) {
		leasesBySwarm[l.SwarmID] = append(leasesBySwarm[l.SwarmID], l)
	}
	var swarmPeers []WorkspaceSwarmPeer
	var bbLayers [][]BlackboardEntry
	for _, sid := range snap.localSwarmIDs {
		if peer, bbEntries, ok := m.buildSwarmPeerSummary(ctx, sid, wsKey, snap.branch, leasesBySwarm[sid]); ok {
			swarmPeers = append(swarmPeers, peer)
			if len(bbEntries) > 0 {
				bbLayers = append(bbLayers, bbEntries)
			}
		}
	}
	var peerBB []BlackboardEntry
	if len(bbLayers) > 0 {
		peerBB = MergeAncestorEntries(BlackboardQuery{Limit: 100}, bbLayers...)
	}
	var dirtyFiles []WorkspaceDirtyFile
	var dirtyUnmerged bool
	if req.IncludeDirty == nil || *req.IncludeDirty {
		if dPaths, hasUnmerged, dErr := m.wsBus.cachedDirtyPaths(ctx, wsKey); dErr == nil {
			dirtyUnmerged = hasUnmerged
			if len(dPaths) > 0 {
				snap.recentTouches = append(snap.recentTouches, m.collectSettledPathTouches(wsKey, now)...)
			}
			for _, dp := range dPaths {
				owners, scope, touchedAt := m.attributePathOwners(wsKey, dp, snap.siblingWSKeys, snap.solos, snap.remotes, snap.recentTouches)
				dirtyFiles = append(dirtyFiles, WorkspaceDirtyFile{Path: dp, Owners: owners, Scope: scope, LastTouchedAt: touchedAt})
			}
		}
	}
	return &WorkspaceStatusReport{
		WSKey: wsKey, GitCommonDir: snap.gitCommonDir, RepoFingerprint: snap.repoFP, Branch: snap.branch, HeadSHA: snap.headSHA,
		Version: snap.version, BusSeq: snap.busSeq, UnreadCount: m.computeCallerUnreadCount(wsKey, req.CallerConvID),
		Swarms: swarmPeers, Solos: snap.solos, Remotes: snap.remotes, Leases: leases,
		DirtyFiles: dirtyFiles, DirtyUnmerged: dirtyUnmerged, Notes: notes, PeerBlackboard: peerBB, UpdatedAt: snap.updatedAt,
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
	touchedAt = cmp.Or(touchedAt, now)
	if !touchedAt.Add(defaultRecentTouchTTL).After(now) {
		return
	}
	if prev, ok := r.recentTouches[canon]; ok {
		if prev.TouchedAt.After(touchedAt) || (prev.TouchedAt.Equal(touchedAt) && prev.ExactEdit && !exactEdit) {
			return
		}
		if prev.TouchedAt.Equal(touchedAt) && prev.ExactEdit == exactEdit && prev.Owner != "" && !strings.Contains(prev.Owner, owner) {
			owner = prev.Owner + ", " + owner
		}
	}
	if len(r.recentTouches) >= maxRecentTouchesPerRoom {
		var oldestPath string
		var oldestTime time.Time
		for k, v := range r.recentTouches {
			if !v.TouchedAt.Add(defaultRecentTouchTTL).After(now) {
				delete(r.recentTouches, k)
			} else if oldestPath == "" || v.TouchedAt.Before(oldestTime) {
				oldestPath, oldestTime = k, v.TouchedAt
			}
		}
		if len(r.recentTouches) >= maxRecentTouchesPerRoom && oldestPath != "" {
			delete(r.recentTouches, oldestPath)
		}
	}
	r.recentTouches[canon] = recentPathTouch{Path: canon, Owner: owner, TouchedAt: touchedAt, ExactEdit: exactEdit}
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

func (m *Manager) collectSettledPathTouches(wsKey string, now time.Time) []recentPathTouch {
	if m == nil || wsKey == "" {
		return nil
	}
	cutoff := now.Add(-defaultRecentTouchTTL)
	m.mu.RLock()
	candidates := slices.Collect(maps.Values(m.swarms))
	m.mu.RUnlock()
	var out []recentPathTouch
	for _, ls := range candidates {
		if ls == nil {
			continue
		}
		ls.mu.RLock()
		if st := ls.state; st != nil && (st.UpdatedAt.IsZero() || st.UpdatedAt.After(cutoff)) && slices.Contains(normalizeBusWSKeys(st.WorkspaceURIs), wsKey) {
			for _, t := range st.Tasks {
				if t == nil || t.ReadOnly || len(t.OwnedPaths) == 0 || t.Status == TaskStatusUnclaimed || t.Status == TaskStatusWaitingDeps || t.Status == TaskStatusWaitingGate {
					continue
				}
				if t.Assignee != "" && st.Members[t.Assignee] != nil && st.Members[t.Assignee].WorkspaceMode == WorkspaceWorktree {
					continue
				}
				if ts := cmp.Or(t.UpdatedAt, st.UpdatedAt); ts.After(cutoff) {
					owner := st.SwarmID
					if t.Assignee != "" {
						owner = st.SwarmID + "/@" + t.Assignee
					}
					for _, raw := range t.OwnedPaths {
						if canon, _, err := SanitizePathPattern(raw); err == nil && canon != "" {
							out = append(out, recentPathTouch{Path: canon, Owner: owner, TouchedAt: ts})
						}
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	return out
}

func matchSoloSoftPath(canon string, s WorkspaceSoloSession, now time.Time) (string, bool) {
	for p, claim := range s.SoftClaims {
		if !isExpiredAt(claim.ExpiresAt, now) && canonicalPathsOverlap(canon, p) {
			return p, true
		}
	}
	return "", false
}

func (m *Manager) attributePathOwners(wsKey, relPath string, siblingWSKeys []string, solos []WorkspaceSoloSession, remotes []RemoteWorkspaceSession, recentTouches []recentPathTouch) ([]string, string, *time.Time) {
	canon, _, err := SanitizePathPattern(relPath)
	if err != nil {
		return []string{"unattributed"}, "unattributed", nil
	}
	var owners []string
	scope := ""
	addOwner := func(o, s string) {
		if o != "" && !slices.Contains(owners, o) {
			owners = append(owners, o)
		}
		scope = cmp.Or(scope, s)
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
		if _, ok := matchSoloSoftPath(canon, s, now); ok {
			addOwner(soloOwnerTag(&s), "local_soft")
		}
	}
	for _, sibWK := range siblingWSKeys {
		for _, l := range m.pathIndex.MatchPath(sibWK, canon) {
			addOwner(l.SwarmID+" (worktree)", "isolated_worktree")
		}
	}
	for _, rs := range remotes {
		if _, ok := pathsOverlapAny(canon, rs.WritePaths); ok {
			addOwner(rs.FullSessionID, "remote_host")
		} else if _, ok := pathsOverlapAny(canon, rs.SoftPaths); ok {
			addOwner(rs.FullSessionID, "remote_host")
		}
	}
	if len(owners) > 0 {
		return owners, scope, nil
	}
	var bestOwners []string
	var bestTime time.Time
	var bestExact bool
	for _, rt := range recentTouches {
		if rt.Owner == "" || !rt.TouchedAt.Add(defaultRecentTouchTTL).After(now) || !canonicalPathsOverlap(canon, rt.Path) {
			continue
		}
		if len(bestOwners) == 0 || rt.TouchedAt.After(bestTime) || (rt.TouchedAt.Equal(bestTime) && rt.ExactEdit && !bestExact) {
			bestOwners, bestTime, bestExact = []string{rt.Owner}, rt.TouchedAt, rt.ExactEdit
		} else if rt.TouchedAt.Equal(bestTime) && rt.ExactEdit == bestExact && !slices.Contains(bestOwners, rt.Owner) {
			bestOwners = append(bestOwners, rt.Owner)
		}
	}
	if len(bestOwners) > 0 {
		slices.Sort(bestOwners)
		return bestOwners, "last_touched", &bestTime
	}
	return []string{"unattributed"}, "unattributed", nil
}

func (m *Manager) computeActiveWorkspaces(ctx context.Context, bypassStatusCache bool) []*WorkspaceStatusReport {
	now := m.wsBus.now()
	var keys []string
	m.wsBus.mu.Lock()
	for wk, r := range m.wsBus.rooms {
		if m.wsBus.isRoomActiveLocked(r, now) {
			keys = append(keys, wk)
		}
	}
	m.wsBus.mu.Unlock()
	slices.Sort(keys)
	if len(keys) == 0 {
		return []*WorkspaceStatusReport{}
	}
	results := make([]*WorkspaceStatusReport, len(keys))
	sem := make(chan struct{}, min(listWorkspacesWorkers, len(keys)))
	var wg sync.WaitGroup
	for i, wk := range keys {
		wg.Add(1)
		go func(idx int, key string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var rep *WorkspaceStatusReport
			var err error
			if bypassStatusCache {
				rep, err = m.computeWorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: key})
			} else {
				rep, err = m.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: key})
			}
			if err == nil && rep != nil {
				results[idx] = rep
			}
		}(i, wk)
	}
	wg.Wait()
	return slices.DeleteFunc(results, func(r *WorkspaceStatusReport) bool { return r == nil })
}

func (m *Manager) ListActiveWorkspaces(ctx context.Context) ([]*WorkspaceStatusReport, error) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	ctx = cmp.Or(ctx, context.Background())
	return m.wsBus.listCache.resolve(m.wsBus, "active", 5*time.Second, func(rCtx context.Context, bg bool) ([]*WorkspaceStatusReport, uint64, bool, error) {
		startEpoch := m.wsBus.stateEpoch.Load()
		if !bg {
			rCtx = ctx
		}
		return m.computeActiveWorkspaces(rCtx, bg), startEpoch, true, nil
	})
}

// --- Solo Self-Exemption & Safe Activity Bump ---

type soloExemptContext struct {
	callerSwarmIDs map[string]bool
	rootSwarmIDs   map[string]bool
	treeSwarmIDs   map[string]bool
	treeConvIDs    map[string]bool
}

func (m *Manager) collectSoloExemptContext(callerConvID, callerRootConvID string, callerSwarmIDs map[string]bool) soloExemptContext {
	ctxInfo := soloExemptContext{
		callerSwarmIDs: make(map[string]bool, len(callerSwarmIDs)+2),
		rootSwarmIDs:   make(map[string]bool, len(callerSwarmIDs)+2),
		treeSwarmIDs:   make(map[string]bool, len(callerSwarmIDs)+4),
		treeConvIDs:    make(map[string]bool, len(callerSwarmIDs)*4+4),
	}
	for sid, ok := range callerSwarmIDs {
		if ok && strings.TrimSpace(sid) != "" {
			ctxInfo.callerSwarmIDs[sid] = true
			ctxInfo.treeSwarmIDs[sid] = true
		}
	}
	if m == nil {
		return ctxInfo
	}
	if conv := strings.TrimSpace(callerConvID); conv != "" {
		for _, cm := range m.MembershipsForConversation(conv) {
			if cm.SwarmID != "" {
				ctxInfo.callerSwarmIDs[cm.SwarmID] = true
				ctxInfo.treeSwarmIDs[cm.SwarmID] = true
			}
		}
	}
	if len(ctxInfo.treeSwarmIDs) == 0 {
		return ctxInfo
	}

	if m.wsBus != nil {
		m.wsBus.mu.Lock()
		for sid := range ctxInfo.treeSwarmIDs {
			root := cmp.Or(m.wsBus.swarms[sid].RootSwarmID, sid)
			if root != "" {
				ctxInfo.rootSwarmIDs[root] = true
				ctxInfo.treeSwarmIDs[root] = true
			}
		}
		for sid, meta := range m.wsBus.swarms {
			root := cmp.Or(meta.RootSwarmID, sid)
			if ctxInfo.treeSwarmIDs[sid] || ctxInfo.rootSwarmIDs[root] {
				ctxInfo.treeSwarmIDs[sid] = true
				if root != "" {
					ctxInfo.rootSwarmIDs[root] = true
				}
			}
		}
		m.wsBus.mu.Unlock()
	}

	m.mu.RLock()
	for sid := range ctxInfo.treeSwarmIDs {
		if ls := m.swarms[sid]; ls != nil {
			if root := sid; ls.depth == 0 {
				ctxInfo.rootSwarmIDs[root] = true
			}
		}
	}
	allLive := slices.Collect(maps.Values(m.swarms))
	m.mu.RUnlock()

	for _, ls := range allLive {
		if ls == nil || !ctxInfo.treeSwarmIDs[ls.swarmID] {
			continue
		}
		ls.mu.RLock()
		if ls.state != nil && ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
			ctxInfo.rootSwarmIDs[ls.state.Lineage.RootSwarmID] = true
			ctxInfo.treeSwarmIDs[ls.state.Lineage.RootSwarmID] = true
		}
		ls.mu.RUnlock()
	}

	for _, ls := range allLive {
		if ls == nil {
			continue
		}
		ls.mu.RLock()
		if ls.state != nil {
			root := ls.state.SwarmID
			if ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
				root = ls.state.Lineage.RootSwarmID
			}
			if ctxInfo.treeSwarmIDs[ls.state.SwarmID] || ctxInfo.rootSwarmIDs[root] {
				ctxInfo.treeSwarmIDs[ls.state.SwarmID] = true
				if root != "" {
					ctxInfo.rootSwarmIDs[root] = true
				}
				if cc := strings.TrimSpace(ls.state.CoordinatorConvID); cc != "" {
					ctxInfo.treeConvIDs[cc] = true
				}
				for _, mem := range ls.state.Members {
					if mem == nil {
						continue
					}
					for _, cid := range []string{mem.ConversationID, mem.ForkSourceConvID, mem.ForkRootConvID} {
						if trimmed := strings.TrimSpace(cid); trimmed != "" {
							ctxInfo.treeConvIDs[trimmed] = true
						}
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	return ctxInfo
}

func isSoloSelfExemptWithContext(s WorkspaceSoloSession, callerConvID, callerRootConvID string, ctxInfo *soloExemptContext) bool {
	if s.ConvID != "" && s.ConvID == callerConvID {
		return true
	}
	if callerRootConvID != "" && (s.RootConvID == callerRootConvID || s.ConvID == callerRootConvID) {
		return true
	}
	if s.RootConvID != "" && callerConvID != "" && s.RootConvID == callerConvID {
		return true
	}
	if ctxInfo == nil {
		return false
	}
	if s.ConvID != "" && ctxInfo.treeConvIDs[s.ConvID] {
		return true
	}
	if s.RootConvID != "" && ctxInfo.treeConvIDs[s.RootConvID] {
		return true
	}
	if s.Label != "" {
		for sid := range ctxInfo.treeSwarmIDs {
			if s.Label == sid || strings.HasPrefix(s.Label, sid+"/") {
				return true
			}
		}
	}
	return false
}

// isSoloSelfExempt returns true if the solo workspace session belongs to the caller
// itself, its root conversation, or any member/coordinator in callerSwarmIDs or the same RootSwarmID.
func (m *Manager) isSoloSelfExempt(s WorkspaceSoloSession, callerConvID, callerRootConvID string, callerSwarmIDs map[string]bool) bool {
	ctxInfo := m.collectSoloExemptContext(callerConvID, callerRootConvID, callerSwarmIDs)
	return isSoloSelfExemptWithContext(s, callerConvID, callerRootConvID, &ctxInfo)
}

func (wb *workspaceBus) touchMemberActivityAtomic(swarmID, memberName, convID string, now time.Time) {
	if wb == nil || now.IsZero() {
		return
	}
	ns := now.UnixNano()
	update := func(key string) {
		if key == "" {
			return
		}
		raw, ok := wb.memberActivity.Load(key)
		if !ok {
			cand := &atomic.Int64{}
			cand.Store(ns)
			actual, loaded := wb.memberActivity.LoadOrStore(key, cand)
			if !loaded {
				return
			}
			raw = actual
		}
		ptr := raw.(*atomic.Int64)
		for {
			cur := ptr.Load()
			if cur >= ns || ptr.CompareAndSwap(cur, ns) {
				return
			}
		}
	}
	if convID != "" {
		update("conv:" + convID)
	}
	if swarmID != "" && memberName != "" {
		update("mem:" + swarmID + "|" + memberName)
	}
}

func (wb *workspaceBus) loadMemberActivityAtomic(key string) time.Time {
	if wb == nil || key == "" {
		return time.Time{}
	}
	if raw, ok := wb.memberActivity.Load(key); ok {
		if ns := raw.(*atomic.Int64).Load(); ns > 0 {
			return time.Unix(0, ns).UTC()
		}
	}
	return time.Time{}
}

// LastFileEditActivity returns the latest atomic RecordFileEdit timestamp observed for convID.
func (m *Manager) LastFileEditActivity(convID string) time.Time {
	if m == nil || m.wsBus == nil || strings.TrimSpace(convID) == "" {
		return time.Time{}
	}
	return m.wsBus.loadMemberActivityAtomic("conv:" + strings.TrimSpace(convID))
}

// MemberLastActivityAt returns the latest atomic file-edit or member activity timestamp for (swarmID, memberName).
func (m *Manager) MemberLastActivityAt(swarmID, memberName string) time.Time {
	if m == nil || m.wsBus == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return time.Time{}
	}
	return m.wsBus.loadMemberActivityAtomic("mem:" + strings.TrimSpace(swarmID) + "|" + normalizeMemberName(memberName))
}

// --- PostToolUse Advisory Edit Tracking ---

func (m *Manager) RecordFileEdit(req FileEditHookRequest) (*FileEditAdvisory, error) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	convID := strings.TrimSpace(req.ConversationID)
	if activeconv.IsSyntheticConvID(convID) || strings.TrimSpace(req.EditedPath) == "" {
		return nil, nil
	}
	canonEdit := activeconv.NormalizeWorkspaceKey(req.EditedPath)
	wsKey := ""
	if canonEdit != "" && strings.HasPrefix(canonEdit, "/") {
		for _, rawWS := range req.WorkspacePaths {
			if wk := activeconv.NormalizeWorkspaceKey(rawWS); wk != "" && (wk == "/" || canonEdit == wk || strings.HasPrefix(canonEdit, wk+"/")) && len(wk) > len(wsKey) {
				wsKey = wk
			}
		}
	}
	if wsKey == "" {
		return nil, nil
	}
	relPath, _, err := SanitizePathPattern(cmp.Or(strings.TrimPrefix(strings.TrimPrefix(canonEdit, wsKey), "/"), "."))
	if err != nil || relPath == "" {
		return nil, nil
	}
	rootConvID, now := strings.TrimSpace(req.RootConversationID), m.wsBus.now()
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, hookRepoIdentityTimeout)

	swarmIDs, callerSwarmBool := make(map[string]string), make(map[string]bool)
	activeTasks, ancTasks := make(map[leaseKey]struct{}), make(map[leaseKey]struct{})
	var ownedPaths []string
	var hasActiveInherit, isWT bool
	var primarySwarm, primaryMe string

	mems := m.MembershipsForConversation(convID)
	for _, cm := range mems {
		ls, lErr := m.getLiveShallow(cm.SwarmID)
		if lErr != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.Lock()
		if ls.state == nil || ls.state.Status != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		mem := ls.state.Members[cm.MemberName]
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}
		// Safe activity bump under ls.mu.Lock() strictly outside wb.mu, plus lock-free atomic hook.
		if now.After(mem.LastActiveAt) {
			mem.LastActiveAt = now
		}
		m.wsBus.touchMemberActivityAtomic(cm.SwarmID, cm.MemberName, convID, now)

		matchesWS := slices.Contains(normalizeBusWSKeys(ls.state.WorkspaceURIs), wsKey)
		if mem.Worktree != nil && activeconv.NormalizeWorkspaceKey(mem.Worktree.Path) == wsKey {
			matchesWS, isWT = true, true
		}
		if !matchesWS {
			ls.mu.Unlock()
			continue
		}
		swarmIDs[cm.SwarmID], callerSwarmBool[cm.SwarmID] = cm.MemberName, true
		primarySwarm, primaryMe = cmp.Or(primarySwarm, cm.SwarmID), cmp.Or(primaryMe, cm.MemberName)
		if ls.state.Lineage != nil {
			for _, anc := range ls.state.Lineage.AncestorTasks {
				ancTasks[leaseKey{anc.SwarmID, anc.TaskName}] = struct{}{}
			}
			if ls.state.Lineage.ParentSwarmID != "" && ls.state.Lineage.ParentTaskName != "" {
				ancTasks[leaseKey{ls.state.Lineage.ParentSwarmID, ls.state.Lineage.ParentTaskName}] = struct{}{}
			}
		}
		for _, t := range ls.state.Tasks {
			if t != nil && t.Assignee == cm.MemberName && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				activeTasks[leaseKey{cm.SwarmID, t.Name}] = struct{}{}
				if t.Status == TaskStatusActive && mem.WorkspaceMode != WorkspaceWorktree && len(t.OwnedPaths) > 0 {
					hasActiveInherit = true
					ownedPaths = append(ownedPaths, t.OwnedPaths...)
				}
			}
		}
		ls.mu.Unlock()
	}
	soloExemptCtx := m.collectSoloExemptContext(convID, rootConvID, callerSwarmBool)

	isEnrolled := len(swarmIDs) > 0
	outsideOwned := isEnrolled && hasActiveInherit && !pathCoveredByEnvelope(relPath, ownedPaths)
	callerKey, callerSessionID, callerDisplay, broadcastSessionID := convID, "conv:"+shortStr(convID, 8), "conv:"+shortStr(convID, 8), ""

	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(nil, wsKey, id, now)
	if !isEnrolled || outsideOwned || isWT {
		lbl := ""
		if (outsideOwned || isWT) && primarySwarm != "" {
			lbl = primarySwarm + "/" + primaryMe
		}
		s := m.wsBus.upsertSoloSessionLocked(r, wsKey, convID, rootConvID, lbl, "", relPath, nil, "post_tool_use", now, defaultSoloSessionTTL, false, false)
		broadcastSessionID, callerSessionID, callerDisplay = s.SessionID, s.SessionID, cmp.Or(s.Label, s.SessionID)
		recordRecentTouchLocked(r, relPath, soloOwnerTag(s), now, true, now)
	} else {
		callerKey, callerSessionID, callerDisplay = primarySwarm+"/"+primaryMe, primarySwarm, primarySwarm+"/@"+primaryMe
		recordRecentTouchLocked(r, relPath, callerDisplay, now, true, now)
	}
	snap := m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, true)
	m.wsBus.mu.Unlock()
	if broadcastSessionID != "" {
		m.scheduleWorkspaceLeaseBroadcast(wsKey, broadcastSessionID)
	}

	var overlaps []FileEditOverlap
	seen := make(map[string]struct{})
	addOv := func(ov FileEditOverlap) {
		k := ov.Scope + "|" + ov.SessionID + "|" + ov.TaskName + "|" + ov.Path
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			overlaps = append(overlaps, ov)
		}
	}
	collectHard := func(scope, wk, br string) {
		for _, l := range m.pathIndex.MatchPath(wk, relPath) {
			lk := leaseKey{l.SwarmID, l.TaskName}
			_, act := activeTasks[lk]
			_, anc := ancTasks[lk]
			if memName, inSwarm := swarmIDs[l.SwarmID]; !act && !anc && !(inSwarm && l.Assignee == memName) {
				addOv(FileEditOverlap{Scope: scope, SessionID: l.SwarmID, SwarmID: l.SwarmID, SwarmTitle: m.wsBus.SwarmTitle(l.SwarmID), TaskName: l.TaskName, Assignee: l.Assignee, Branch: br, Path: l.Path, Mode: l.Mode, ReviewPin: l.ReviewPin})
			}
		}
	}
	collectSoft := func(scope string, solos []WorkspaceSoloSession) {
		for _, s := range solos {
			if isSoloSelfExemptWithContext(s, convID, rootConvID, &soloExemptCtx) {
				continue
			}
			if p, ok := matchSoloSoftPath(relPath, s, now); ok {
				addOv(FileEditOverlap{Scope: scope, SessionID: s.SessionID, Label: s.Label, Branch: s.Branch, Path: p})
			}
		}
	}
	collectHard("local_hard", wsKey, snap.branch)
	collectSoft("local_soft", snap.solos)
	for _, sibWK := range snap.siblingWSKeys {
		collectHard("isolated_worktree", sibWK, snap.branchBySib[sibWK])
	}
	collectSoft("isolated_worktree", snap.siblingSolos)
	for _, rs := range snap.remotes {
		for _, pair := range []struct {
			paths []string
			mode  string
		}{{rs.WritePaths, "write"}, {rs.SoftPaths, "soft"}, {rs.ReadPaths, "read"}} {
			if p, ok := pathsOverlapAny(relPath, pair.paths); ok {
				addOv(FileEditOverlap{Scope: "remote_host", SessionID: rs.FullSessionID, SwarmTitle: rs.Title, HostLabel: rs.HostLabel, Branch: rs.Branch, Path: p, Mode: pair.mode})
				break
			}
		}
	}

	noticePosted := false
	if len(overlaps) > 0 {
		var busSeq uint64
		rHyd := m.wsBus.hydrateRoom(wsKey)
		m.wsBus.mu.Lock()
		rm := m.wsBus.applyRepoAndEnsureRoomLocked(rHyd, wsKey, repoIdentityInfo{}, now)
		for _, ov := range overlaps {
			ck := callerKey + "|" + ov.SessionID + "|" + relPath
			if exp, ok := rm.overlapCooldown[ck]; ok && exp.After(now) {
				continue
			}
			rm.overlapCooldown[ck] = now.Add(overlapNoticeCooldown)
			body := fmt.Sprintf("Advisory edit overlap on %q by %s (overlaps %s scope=%s path=%q)", relPath, callerDisplay, ov.SessionID, ov.Scope, ov.Path)
			if ov.TaskName != "" {
				body += fmt.Sprintf(" [task=%s @%s]", ov.TaskName, ov.Assignee)
			}
			if ev, aErr := m.wsBus.appendEventLocked(rm, WorkspaceEvent{
				Timestamp: now, Kind: WorkspaceEventOverlapNotice, Intent: "fyi",
				FromSession: callerSessionID, FromHost: "local", FromLabel: callerDisplay,
				ToSession: ov.SessionID, Silent: true, Paths: []string{relPath}, Body: body,
			}); aErr == nil {
				noticePosted, busSeq = true, ev.Seq
			}
		}
		m.wsBus.mu.Unlock()
		if noticePosted {
			_ = m.wsBus.flushRoomDisk(rm)
			m.notifyChange("workspace:"+wsKey, busSeq)
		}
	}
	return &FileEditAdvisory{WSKey: wsKey, RelPath: relPath, OutsideOwnedPath: outsideOwned, Overlaps: overlaps, NoticePosted: noticePosted, AdvisoryText: formatFileEditAdvisory(relPath, outsideOwned, overlaps)}, nil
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
		br := ""
		if ov.Branch != "" {
			br = " branch=" + ov.Branch
		}
		switch ov.Scope {
		case "local_hard":
			title := ""
			if ov.SwarmTitle != "" {
				title = fmt.Sprintf(" (%q)", truncateText(ov.SwarmTitle, 40))
			}
			parts = append(parts, fmt.Sprintf("Advisory: %s overlaps hard %s lease %q held by %s%s task %q (@%s). Edit succeeded; coordinate via call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"message\",\"to\":%q,\"intent\":\"fyi\",\"paths\":[%q],\"text\":\"...\"})",
				relPath, cmp.Or(ov.Mode, "write"), ov.Path, ov.SessionID, title, ov.TaskName, ov.Assignee, ov.SessionID, relPath))
		case "local_soft":
			lbl := ov.SessionID
			if ov.Label != "" {
				lbl = fmt.Sprintf("%s (%s)", ov.SessionID, ov.Label)
			}
			parts = append(parts, fmt.Sprintf("Advisory: %s overlaps soft claim %q held by peer %s. Edit succeeded; coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				relPath, ov.Path, lbl, ov.SessionID, relPath))
		case "isolated_worktree":
			parts = append(parts, fmt.Sprintf("Advisory [scope=isolated_worktree%s]: %s overlaps %q in sibling worktree %s (no direct disk collision; potential merge overlap). Coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				br, relPath, ov.Path, ov.SessionID, ov.SessionID, relPath))
		case "remote_host":
			parts = append(parts, fmt.Sprintf("Advisory [scope=remote_host host=%s%s]: %s overlaps %q on remote peer %s. Coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				cmp.Or(ov.HostLabel, "remote"), br, relPath, ov.Path, ov.SessionID, ov.SessionID, relPath))
		}
	}
	return fmt.Sprintf("<nectere_workspace_advisory path=%q>\n%s\n</nectere_workspace_advisory>", relPath, strings.Join(parts, "\n"))
}

// --- Hook Summary & Delta Injection (-99% Bloat: SessionStart-only Full Summary, Delta/Repo/Audience-Filtered PreInvocation) ---

func appendCappedLines(lines []string, limit int, overflowFmt string) []string {
	if len(lines) <= limit {
		return lines
	}
	return append(slices.Clone(lines[:limit]), fmt.Sprintf(overflowFmt, len(lines)-limit))
}

func renderHookWorkspaceBlock(wk string, curVer, curSeq uint64, peerCount int, isSessionStart bool, leaseBodyLines []string, unreadEvents []WorkspaceEvent) string {
	bodyLines := slices.Clone(leaseBodyLines)
	if len(unreadEvents) > 0 {
		start := max(len(unreadEvents)-maxWorkspaceHookEventLines, 0)
		for _, ev := range unreadEvents[start:] {
			bodyLines = append(bodyLines, fmt.Sprintf("- [#%d %s/%s] %s: %s", ev.Seq, ev.Kind, cmp.Or(ev.Intent, "fyi"), ev.FromSession, truncateText(cmp.Or(ev.Title, ev.Body), 140)))
		}
		if start > 0 {
			bodyLines = append(bodyLines, fmt.Sprintf("- (+%d earlier unread workspace events; call `nex_workspace(action=\"read\", unread_only=true)`)", start))
		}
	}
	if len(bodyLines) == 0 {
		return ""
	}
	if !isSessionStart {
		return fmt.Sprintf("<nectere_workspace ws_key=%q version=%d bus_seq=%d peers=%d mode=\"delta\">\n%s\n</nectere_workspace>",
			wk, curVer, curSeq, peerCount, strings.Join(bodyLines, "\n"))
	}
	return fmt.Sprintf("<nectere_workspace ws_key=%q version=%d bus_seq=%d peers=%d>\n%s\n%s\n</nectere_workspace>",
		wk, curVer, curSeq, peerCount, strings.Join(bodyLines, "\n"), workspaceHookGuidance)
}

func isWellKnownDotlessFile(base string) bool {
	switch base {
	case "Makefile", "Dockerfile", "Containerfile", "Jenkinsfile", "Vagrantfile", "Procfile",
		"Gemfile", "Rakefile", "Justfile", "BUILD", "WORKSPACE", "LICENSE", "COPYING",
		"NOTICE", "README", "CHANGELOG", "CONTRIBUTING", "CODEOWNERS", "OWNERS", "AUTHORS":
		return true
	default:
		return false
	}
}

func hookPathDir(raw string) string {
	norm := filepath.ToSlash(strings.TrimSpace(raw))
	for strings.HasPrefix(norm, "./") {
		norm = strings.TrimPrefix(norm, "./")
	}
	explicitDir := norm == "." || norm == ".." || norm == "/" ||
		strings.HasSuffix(norm, "/") || strings.HasSuffix(norm, "/**") || strings.HasSuffix(norm, "/*")
	canon := strings.TrimSuffix(norm, "/**")
	canon = strings.TrimSuffix(canon, "/*")
	canon = strings.Trim(canon, "/")
	for strings.HasPrefix(canon, "./") {
		canon = strings.TrimPrefix(canon, "./")
	}
	if canon == "" || canon == "." || canon == "**" || canon == "*" {
		return "."
	}
	if explicitDir {
		return canon
	}
	idx := strings.LastIndexByte(canon, '/')
	base := canon
	if idx >= 0 {
		base = canon[idx+1:]
	}
	if strings.ContainsAny(base, ".*?[{") || isWellKnownDotlessFile(base) {
		if idx < 0 {
			return "."
		}
		return canon[:idx]
	}
	return canon
}

func pathsOverlapDirPkg(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if canonicalPathsOverlap(a, b) {
		return true
	}
	da, db := hookPathDir(a), hookPathDir(b)
	if da == "" || db == "" {
		return false
	}
	if da == db {
		return true
	}
	return da != "." && db != "." && (strings.HasPrefix(da, db+"/") || strings.HasPrefix(db, da+"/"))
}

func eventPathsOverlapCaller(evPaths, callerPaths []string) bool {
	for _, ep := range evPaths {
		if canon, _, err := SanitizePathPattern(ep); err == nil && canon != "" {
			for _, cp := range callerPaths {
				if pathsOverlapDirPkg(canon, cp) {
					return true
				}
			}
		} else {
			for _, cp := range callerPaths {
				if pathsOverlapDirPkg(ep, cp) {
					return true
				}
			}
		}
	}
	return false
}

func activeSoftClaimPaths(s WorkspaceSoloSession, now time.Time) []string {
	var paths []string
	for p, claim := range s.SoftClaims {
		if !isExpiredAt(claim.ExpiresAt, now) {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	return paths
}

type hookCallerProfile struct {
	callerSwarms       map[string]struct{}
	callerRoots        map[string]struct{}
	callerMemberNames  map[string]bool
	callerMemberLabels map[string]bool
	callerSoloIDs      map[string]bool
	soloExempt         soloExemptContext
	targetRepos        map[string]bool
	hasActiveTask      bool
	isCoordinator      bool
	callerScopePaths   []string
	hasCallerTask      bool
}

func (m *Manager) collectHookCallerProfile(convID, rootConvID string, keys []string, synthetic bool) hookCallerProfile {
	prof := hookCallerProfile{
		callerSwarms:       make(map[string]struct{}),
		callerRoots:        make(map[string]struct{}),
		callerMemberNames:  make(map[string]bool),
		callerMemberLabels: make(map[string]bool),
		callerSoloIDs:      make(map[string]bool),
		targetRepos:        make(map[string]bool),
	}
	if synthetic {
		return prof
	}
	prof.callerSoloIDs[convID] = true
	mems := m.MembershipsForConversation(convID)
	callerSwarmBool := make(map[string]bool, len(mems))
	activeTaskRepos := make(map[string]bool)
	allSwarmRepos := make(map[string]bool)
	scopeSeen := make(map[string]bool)
	addScope := func(paths ...string) {
		for _, p := range paths {
			if canon, _, err := SanitizePathPattern(p); err == nil && canon != "" && !scopeSeen[canon] {
				scopeSeen[canon] = true
				prof.callerScopePaths = append(prof.callerScopePaths, canon)
			}
		}
	}

	m.wsBus.mu.Lock()
	for _, cm := range mems {
		prof.callerSwarms[cm.SwarmID] = struct{}{}
		callerSwarmBool[cm.SwarmID] = true
		root := cmp.Or(m.wsBus.swarms[cm.SwarmID].RootSwarmID, cm.SwarmID)
		prof.callerRoots[root] = struct{}{}
	}
	m.wsBus.mu.Unlock()

	for _, cm := range mems {
		if cm.Role == RoleCoordinator || cm.MemberName == RoleCoordinator {
			prof.isCoordinator = true
		}
		if nm := normalizeMemberName(cm.MemberName); nm != "" {
			prof.callerMemberNames[nm] = true
		}
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.state != nil && ls.state.Status == SwarmStatusActive {
			if ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
				prof.callerRoots[ls.state.Lineage.RootSwarmID] = struct{}{}
			}
			if ls.state.CoordinatorConvID == convID {
				prof.isCoordinator = true
				prof.callerMemberNames[RoleCoordinator] = true
			}
			if ls.state.Title != "" && cm.MemberName != "" {
				prof.callerMemberLabels["@"+cm.MemberName+"@"+ls.state.Title] = true
			}
			swKeys := normalizeBusWSKeys(ls.state.WorkspaceURIs)
			for _, wk := range swKeys {
				allSwarmRepos[wk] = true
			}
			mem := ls.state.Members[cm.MemberName]
			if mem != nil && mem.State != MemberStateKilled {
				if mem.Role == RoleCoordinator {
					prof.isCoordinator = true
				}
				if mem.Worktree != nil {
					if wtk := activeconv.NormalizeWorkspaceKey(mem.Worktree.Path); wtk != "" && wtk != defaultWorkspaceTrieKey {
						swKeys = append(swKeys, wtk)
						allSwarmRepos[wtk] = true
					}
				}
			}
			for _, t := range ls.state.Tasks {
				if t == nil {
					continue
				}
				isMine := t.Assignee == cm.MemberName && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed)
				if t.Status == TaskStatusActive && t.Assignee == cm.MemberName {
					prof.hasActiveTask = true
					for _, wk := range swKeys {
						activeTaskRepos[wk] = true
					}
				}
				if isMine {
					prof.hasCallerTask = true
					addScope(t.OwnedPaths...)
					addScope(t.ReadPaths...)
					for _, dep := range t.PendingDeps {
						if dt := ls.state.Tasks[sanitizeName(dep.TaskName)]; dt != nil {
							addScope(dt.OwnedPaths...)
							addScope(dt.ReadPaths...)
						}
					}
					for _, dep := range t.PinnedDeps {
						if dep.TaskID == "" {
							continue
						}
						if dt := ls.state.Tasks[sanitizeName(dep.TaskID)]; dt != nil {
							addScope(dt.OwnedPaths...)
							addScope(dt.ReadPaths...)
							continue
						}
						for _, cand := range ls.state.Tasks {
							if cand != nil && cand.TaskID == dep.TaskID {
								addScope(cand.OwnedPaths...)
								addScope(cand.ReadPaths...)
							}
						}
					}
					for _, cr := range t.ContextRefs {
						if ct := ls.state.Tasks[sanitizeName(cr.TaskName)]; ct != nil {
							addScope(ct.OwnedPaths...)
							addScope(ct.ReadPaths...)
						}
					}
				}
			}
		}
		ls.mu.RUnlock()
	}

	if len(activeTaskRepos) > 0 {
		prof.targetRepos = activeTaskRepos
	} else {
		prof.targetRepos = allSwarmRepos
	}
	if m.pathIndex != nil && len(prof.callerSwarms) > 0 {
		snapKeys := slices.Clone(keys)
		for wk := range allSwarmRepos {
			if !slices.Contains(snapKeys, wk) {
				snapKeys = append(snapKeys, wk)
			}
		}
		for _, l := range m.pathIndex.Snapshot(snapKeys) {
			if _, isSelf := prof.callerSwarms[l.SwarmID]; isSelf && l.Path != "" {
				addScope(l.Path)
			}
		}
	}
	slices.Sort(prof.callerScopePaths)
	prof.soloExempt = m.collectSoloExemptContext(convID, rootConvID, callerSwarmBool)
	return prof
}

func (wb *workspaceBus) callerTargetsRoomLocked(wk string, r *workspaceRoom, targetRepos map[string]bool) bool {
	if len(targetRepos) == 0 || targetRepos[wk] {
		return true
	}
	for tw := range targetRepos {
		if tr := wb.rooms[tw]; tr != nil {
			if (r != nil && r.gitCommonDir != "" && r.gitCommonDir == tr.gitCommonDir) ||
				(r != nil && r.repoFingerprint != "" && r.repoFingerprint == tr.repoFingerprint) {
				return true
			}
		}
	}
	return false
}

func filterHookEventsForAudience(events []WorkspaceEvent, prevSeq uint64, preInv bool, prof *hookCallerProfile, closedNoteIDs map[string]bool) []WorkspaceEvent {
	var out []WorkspaceEvent
	for _, ev := range events {
		if ev.Kind == workspaceEventCompactionBoundary || (preInv && ev.Seq <= prevSeq) {
			continue
		}
		// Drop self-originated events.
		if ev.FromSession != "" {
			if _, selfSw := prof.callerSwarms[ev.FromSession]; selfSw {
				continue
			}
			if prof.callerSoloIDs[ev.FromSession] {
				continue
			}
		}
		if ev.FromLabel != "" && prof.callerMemberLabels[ev.FromLabel] {
			continue
		}
		// Drop resolved/superseded archive notes from active push.
		if ev.Kind == WorkspaceEventNote {
			evSt := strings.ToLower(strings.TrimSpace(ev.Status))
			if evSt == BlackboardStatusResolved || evSt == BlackboardStatusSuperseded {
				continue
			}
			if noteID := workspaceNoteCanonicalID(ev); noteID != "" && closedNoteIDs[noteID] {
				continue
			}
		}
		// Drop events explicitly addressed to a different swarm/session.
		toSess := strings.TrimSpace(ev.ToSession)
		if toSess != "" && toSess != "all" {
			_, toCallerSw := prof.callerSwarms[toSess]
			if !toCallerSw && !prof.callerSoloIDs[toSess] {
				continue
			}
		}
		if !preInv {
			out = append(out, ev)
			continue
		}
		// Audience filter for non-coordinator workers: suppress irrelevant coordinator/other-member chatter.
		// Solo conversations (not enrolled in any swarm) are top-level sessions and receive workspace broadcasts.
		if !prof.isCoordinator && len(prof.callerSwarms) > 0 {
			toMem := normalizeMemberName(ev.ToMember)
			toMe := toMem != "" && prof.callerMemberNames[toMem]
			overlaps := len(ev.Paths) > 0 && eventPathsOverlapCaller(ev.Paths, prof.callerScopePaths)
			if toMem != "" && !toMe && !overlaps {
				continue
			}
			if ev.Silent && !toMe && !overlaps {
				continue
			}
			intent := strings.ToLower(strings.TrimSpace(ev.Intent))
			if (intent == "" || intent == "fyi" || intent == "handoff") && (ev.Kind == WorkspaceEventMessage || ev.Kind == WorkspaceEventNote) {
				if !toMe && !overlaps {
					continue
				}
			}
			if len(ev.Paths) > 0 && !toMe && !overlaps {
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}

func formatCompactSwarmLeaseLine(wk, rootID, title string, leases []ActivePathLease, callerPaths []string) (line string, minRank, modeRank int) {
	hasWrite, hasIso := false, false
	writeCnt, readCnt, minRank := 0, 0, 3
	type dirStat struct {
		dir       string
		count     int
		hasWrite  bool
		minRank   int
		firstPath string
	}
	byDir := make(map[string]*dirStat)
	seenPath := make(map[string]bool)
	for _, l := range leases {
		isW := strings.EqualFold(string(l.Mode), string(leaseModeWrite)) || l.ReviewPin
		if isW {
			hasWrite = true
		}
		if l.WorkspaceKey != wk {
			hasIso = true
		}
		r := workspacePathRelevanceRank(l.Path, callerPaths)
		if r < minRank {
			minRank = r
		}
		pk := l.Path
		if seenPath[pk] {
			continue
		}
		seenPath[pk] = true
		if isW {
			writeCnt++
		} else {
			readCnt++
		}
		d := hookPathDir(l.Path)
		st := byDir[d]
		if st == nil {
			st = &dirStat{dir: d, minRank: r, firstPath: l.Path}
			byDir[d] = st
		}
		st.count++
		if isW {
			st.hasWrite = true
		}
		if r < st.minRank {
			st.minRank = r
		}
	}
	dirs := make([]*dirStat, 0, len(byDir))
	for _, st := range byDir {
		dirs = append(dirs, st)
	}
	slices.SortFunc(dirs, func(a, b *dirStat) int {
		aw, bw := 1, 1
		if a.hasWrite {
			aw = 0
		}
		if b.hasWrite {
			bw = 0
		}
		return cmp.Or(cmp.Compare(a.minRank, b.minRank), cmp.Compare(aw, bw), cmp.Compare(b.count, a.count), cmp.Compare(a.dir, b.dir))
	})
	totalUnique := writeCnt + readCnt
	parts := make([]string, 0, min(len(dirs), 4)+1)
	for i, d := range dirs {
		if i >= 4 {
			parts = append(parts, fmt.Sprintf("+%d dirs", len(dirs)-4))
			break
		}
		if d.count == 1 && (totalUnique <= 2 || d.minRank <= 1) {
			parts = append(parts, d.firstPath)
		} else {
			parts = append(parts, fmt.Sprintf("%s(%d)", d.dir, d.count))
		}
	}
	modeTag, modeRank := "read", 1
	if hasWrite {
		modeTag, modeRank = "write", 0
	}
	scopeTag := ""
	if hasIso {
		scopeTag = " [isolated_worktree]"
	}
	titleTag := ""
	if title != "" {
		titleTag = fmt.Sprintf(" %q", truncateText(title, 36))
	}
	counts := ""
	switch {
	case writeCnt > 0 && readCnt > 0:
		counts = fmt.Sprintf("%dw/%dr", writeCnt, readCnt)
	case writeCnt > 0:
		counts = fmt.Sprintf("%dw", writeCnt)
	default:
		counts = fmt.Sprintf("%dr", readCnt)
	}
	line = fmt.Sprintf("- [lease:%s]%s %s%s: %s [%s]", modeTag, scopeTag, rootID, titleTag, counts, strings.Join(parts, ", "))
	return line, minRank, modeRank
}

func (m *Manager) buildHookSummaryLines(wk string, snap roomPeersSnapshot, convID, rootConvID string, prof *hookCallerProfile, isSameTree func(sid, root string) bool, now time.Time) ([]string, int) {
	var peerSwarmIDs []string
	for _, sid := range snap.localSwarmIDs {
		if !isSameTree(sid, snap.swarmRoots[sid]) {
			peerSwarmIDs = append(peerSwarmIDs, sid)
		}
	}
	var peerSolos []WorkspaceSoloSession
	for _, s := range snap.solos {
		if !isSoloSelfExemptWithContext(s, convID, rootConvID, &prof.soloExempt) {
			peerSolos = append(peerSolos, s)
		}
	}
	if len(peerSwarmIDs)+len(peerSolos)+len(snap.remotes) == 0 {
		return nil, 0
	}

	leasesByRoot := make(map[string][]ActivePathLease)
	for _, l := range m.pathIndex.Snapshot(append([]string{wk}, snap.siblingWSKeys...)) {
		rootID := cmp.Or(l.RootSwarmID, cmp.Or(snap.swarmRoots[l.SwarmID], l.SwarmID))
		if isSameTree(l.SwarmID, rootID) {
			continue
		}
		leasesByRoot[rootID] = append(leasesByRoot[rootID], l)
	}

	rootChildCounts, seenRoot := make(map[string]int), make(map[string]bool)
	var unleasedRoots []string
	for _, sid := range peerSwarmIDs {
		rootID := cmp.Or(snap.swarmRoots[sid], sid)
		if sid != rootID {
			rootChildCounts[rootID]++
		}
		if !seenRoot[rootID] {
			seenRoot[rootID] = true
			if len(leasesByRoot[rootID]) == 0 {
				unleasedRoots = append(unleasedRoots, rootID)
			}
		}
	}
	for rootID := range leasesByRoot {
		if !seenRoot[rootID] {
			seenRoot[rootID] = true
		}
	}
	peerCount := len(seenRoot) + len(peerSolos) + len(snap.remotes)
	if peerCount == 0 {
		return nil, 0
	}

	type rankedLine struct {
		rank, modeRank int
		line           string
	}
	var ranked []rankedLine
	for _, rootID := range slices.Sorted(maps.Keys(leasesByRoot)) {
		title := cmp.Or(snap.swarmTitles[rootID], snap.swarmTitles[leasesByRoot[rootID][0].SwarmID])
		line, minR, mRank := formatCompactSwarmLeaseLine(wk, rootID, title, leasesByRoot[rootID], prof.callerScopePaths)
		ranked = append(ranked, rankedLine{rank: minR, modeRank: mRank, line: line})
	}
	slices.SortStableFunc(ranked, func(a, b rankedLine) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.modeRank, b.modeRank), cmp.Compare(a.line, b.line))
	})

	lines := make([]string, 0, len(ranked)+len(unleasedRoots)+len(peerSolos)+len(snap.remotes))
	for _, rl := range ranked {
		lines = append(lines, rl.line)
	}
	slices.Sort(unleasedRoots)
	for _, rootID := range unleasedRoots {
		title, extra := "", " (active)"
		if t := snap.swarmTitles[rootID]; t != "" {
			title = fmt.Sprintf(" %q", truncateText(t, 48))
		}
		if ch := rootChildCounts[rootID]; ch > 0 {
			extra = fmt.Sprintf(" (active, +%d child swarms)", ch)
		}
		lines = append(lines, fmt.Sprintf("- [swarm] %s%s%s", rootID, title, extra))
	}
	for _, s := range peerSolos {
		lbl, suffix := soloOwnerTag(&s), " (active)"
		if paths := activeSoftClaimPaths(s, now); len(paths) > 0 {
			suffix = " -> " + strings.Join(paths, ", ")
		}
		lines = append(lines, "- [solo] "+lbl+suffix)
	}
	for _, rs := range snap.remotes {
		allP, br := append(slices.Clone(rs.WritePaths), rs.SoftPaths...), ""
		if rs.Branch != "" {
			br = " branch=" + rs.Branch
		}
		suffix := " (active)"
		if len(allP) > 0 {
			suffix = " -> " + strings.Join(allP, ", ")
		}
		lines = append(lines, fmt.Sprintf("- [remote:%s%s] %s%s", cmp.Or(rs.HostLabel, rs.PeerPrefix), br, rs.FullSessionID, suffix))
	}
	return appendCappedLines(lines, maxWorkspaceHookLeaseLines, "- (+%d more peer leases/sessions; call `nex_workspace(action=\"status\")`)"), peerCount
}

func (m *Manager) collectRelevantPeerLeaseMap(wk string, snap roomPeersSnapshot, convID, rootConvID string, prof *hookCallerProfile, isSameTree func(sid, root string) bool, now time.Time) (map[string]hookLeaseEntry, int) {
	cur := make(map[string]hookLeaseEntry)
	peerRoots := make(map[string]bool)
	for _, sid := range snap.localSwarmIDs {
		rootID := cmp.Or(snap.swarmRoots[sid], sid)
		if !isSameTree(sid, rootID) {
			peerRoots[rootID] = true
		}
	}
	peerSolos := 0
	for _, s := range snap.solos {
		if !isSoloSelfExemptWithContext(s, convID, rootConvID, &prof.soloExempt) {
			peerSolos++
		}
	}
	peerCount := len(peerRoots) + peerSolos + len(snap.remotes)

	matchesCaller := func(p string) bool {
		if len(prof.callerScopePaths) == 0 {
			return prof.isCoordinator
		}
		for _, cp := range prof.callerScopePaths {
			if pathsOverlapDirPkg(p, cp) {
				return true
			}
		}
		return false
	}

	for _, l := range m.pathIndex.Snapshot(append([]string{wk}, snap.siblingWSKeys...)) {
		rootID := cmp.Or(l.RootSwarmID, cmp.Or(snap.swarmRoots[l.SwarmID], l.SwarmID))
		if isSameTree(l.SwarmID, rootID) {
			continue
		}
		if !matchesCaller(l.Path) {
			continue
		}
		scopeTag := ""
		if l.WorkspaceKey != wk {
			scopeTag = " [isolated_worktree]"
		}
		key := "hard|" + l.SwarmID + "|" + l.TaskName + "|" + l.Path
		sig := string(l.Mode) + "|" + l.Assignee + "|" + scopeTag + "|" + strconv.FormatBool(l.ReviewPin)
		line := fmt.Sprintf("- [lease:%s]%s %s task=%s @%s -> %s", l.Mode, scopeTag, l.SwarmID, l.TaskName, l.Assignee, l.Path)
		cur[key] = hookLeaseEntry{sig: sig, line: line}
	}
	for _, s := range snap.solos {
		if isSoloSelfExemptWithContext(s, convID, rootConvID, &prof.soloExempt) {
			continue
		}
		for _, p := range activeSoftClaimPaths(s, now) {
			if !matchesCaller(p) {
				continue
			}
			key := "solo|" + s.SessionID + "|" + p
			cur[key] = hookLeaseEntry{sig: s.Label + "|" + p, line: "- [solo:+] " + soloOwnerTag(&s) + " -> " + p}
		}
	}
	for _, rs := range snap.remotes {
		for _, p := range rs.WritePaths {
			if !matchesCaller(p) {
				continue
			}
			key := "remw|" + rs.FullSessionID + "|" + p
			cur[key] = hookLeaseEntry{sig: "w|" + rs.Branch, line: fmt.Sprintf("- [remote:%s] %s -> %s", cmp.Or(rs.HostLabel, rs.PeerPrefix), rs.FullSessionID, p)}
		}
		for _, p := range rs.SoftPaths {
			if !matchesCaller(p) {
				continue
			}
			key := "rems|" + rs.FullSessionID + "|" + p
			cur[key] = hookLeaseEntry{sig: "s|" + rs.Branch, line: fmt.Sprintf("- [remote:%s] %s -> %s", cmp.Or(rs.HostLabel, rs.PeerPrefix), rs.FullSessionID, p)}
		}
	}
	return cur, peerCount
}

func computeLeaseDeltaLines(prev, cur map[string]hookLeaseEntry) []string {
	var added, released []string
	for k, cEnt := range cur {
		if pEnt, ok := prev[k]; !ok || pEnt.sig != cEnt.sig {
			added = append(added, cEnt.line)
		}
	}
	for k, pEnt := range prev {
		if _, ok := cur[k]; !ok {
			if rel := strings.TrimPrefix(pEnt.line, "- "); strings.HasPrefix(rel, "[lease:") {
				if idx := strings.IndexByte(rel, ']'); idx > 0 {
					rel = "[lease:released" + rel[idx:]
				}
				released = append(released, "- "+rel)
			} else if strings.HasPrefix(rel, "[solo:+]") {
				released = append(released, "- [solo:released]"+strings.TrimPrefix(rel, "[solo:+]"))
			} else {
				released = append(released, "- [released] "+rel)
			}
		}
	}
	slices.Sort(added)
	slices.Sort(released)
	all := append(added, released...)
	return appendCappedLines(all, maxWorkspaceHookLeaseLines, "- (+%d more peer lease deltas; call `nex_workspace(action=\"status\")`)")
}

func (m *Manager) BuildWorkspaceContextForHook(convID, rootConvID string, wsPaths []string, event string, invocationNum int) string {
	keys := normalizeBusWSKeys(wsPaths)
	if m == nil || m.wsBus == nil || len(keys) == 0 {
		return ""
	}
	m.wsBus.hydrateRooms(keys)

	var seen activeconv.WorkspaceSeen
	synthetic := activeconv.IsSyntheticConvID(convID)
	if !synthetic {
		m.wsBus.mu.Lock()
		elem := m.wsBus.seenCache[convID]
		if elem != nil {
			m.wsBus.seenLRU.MoveToFront(elem)
			seen = cloneWorkspaceSeenCopy(elem.Value.(*seenCacheLRUEntry).seen)
		}
		m.wsBus.mu.Unlock()
		if elem == nil && m.pluginDataDir != "" {
			seen, _, _ = activeconv.ReadWorkspaceSeen(m.pluginDataDir, convID)
		}
	}
	if seen.Versions == nil {
		seen.Versions = make(map[string]uint64)
	}
	if seen.BusSeqs == nil {
		seen.BusSeqs = make(map[string]uint64)
	}

	explicitSessionStart := strings.EqualFold(strings.TrimSpace(event), "SessionStart") ||
		strings.EqualFold(strings.TrimSpace(event), "session-start")
	isSessionStart := explicitSessionStart || invocationNum <= 1

	prof := m.collectHookCallerProfile(convID, rootConvID, keys, synthetic)
	isSameTree := func(sid, explicitRoot string) bool {
		if _, ok := prof.callerSwarms[sid]; ok {
			return true
		}
		_, ok := prof.callerRoots[explicitRoot]
		return explicitRoot != "" && ok
	}
	callerSigParts := strings.Join(slices.Sorted(maps.Keys(prof.callerSwarms)), ",") + "|" + strings.Join(slices.Sorted(maps.Keys(prof.callerRoots)), ",") + "|" + strings.Join(prof.callerScopePaths, ",")

	now, seenDirty := m.wsBus.now(), false
	nowNano := now.UnixNano()
	var blocks []string
	advanceSeen := func(wk string, curVer, curSeq uint64) {
		if curVer > seen.Versions[wk] {
			seen.Versions[wk], seenDirty = curVer, true
		}
		if curSeq > seen.BusSeqs[wk] {
			seen.BusSeqs[wk], seenDirty = curSeq, true
		}
	}

	curTrieEpoch := m.pathIndex.Epoch()
	for _, wk := range keys {
		m.wsBus.mu.Lock()
		r := m.wsBus.rooms[wk]
		if r == nil || !m.wsBus.isRoomActiveLocked(r, now) {
			m.wsBus.mu.Unlock()
			continue
		}
		// Repo scope gating: if caller's active task / swarm explicitly targets another repo, emit 0 bytes.
		if !m.wsBus.callerTargetsRoomLocked(wk, r, prof.targetRepos) {
			m.wsBus.mu.Unlock()
			continue
		}
		sibKeys := m.wsBus.relatedRoomKeysLocked(r, wk)[1:]
		var curSibVerSum uint64
		for _, sibWK := range sibKeys {
			if sr := m.wsBus.rooms[sibWK]; sr != nil {
				curSibVerSum += sr.version + sr.busSeq
			}
		}
		leaseKey := hookLeaseKey{convID: convID, wsKey: wk}
		prevState, hadState := m.wsBus.hookRoomStates[leaseKey]
		curState := hookRoomState{trieEpoch: curTrieEpoch, sibVerSum: curSibVerSum}
		alreadySeen := seen.Versions[wk] > 0 && r.version <= seen.Versions[wk] && r.busSeq <= seen.BusSeqs[wk] &&
			(!hadState || prevState == curState)
		if !explicitSessionStart && alreadySeen {
			m.wsBus.mu.Unlock()
			continue
		}
		if !synthetic {
			for _, rm := range append([]*workspaceRoom{r}, func() []*workspaceRoom {
				var out []*workspaceRoom
				for _, sibWK := range sibKeys {
					if sr := m.wsBus.rooms[sibWK]; sr != nil {
						out = append(out, sr)
					}
				}
				return out
			}()...) {
				if solo := rm.solos[convID]; solo != nil && solo.SessionID != "" {
					prof.callerSoloIDs[solo.SessionID] = true
				}
				if rootConvID != "" {
					if rsolo := rm.solos[rootConvID]; rsolo != nil && rsolo.SessionID != "" {
						prof.callerSoloIDs[rsolo.SessionID] = true
					}
				}
			}
		}

		curVer, curSeq, prevSeq := r.version, r.busSeq, seen.BusSeqs[wk]
		eventsSlice := r.events
		if !isSessionStart {
			eventsSlice = r.events[unreadEventsStart(r.events, prevSeq):]
		}
		_, closedNotes := latestEffectiveWorkspaceNotes(r.events)
		filteredEvents := filterHookEventsForAudience(eventsSlice, prevSeq, !isSessionStart, &prof, closedNotes)

		type sibSeqRec struct {
			wk       string
			ver, seq uint64
		}
		var sibSeqs []sibSeqRec
		for _, sibWK := range sibKeys {
			sr := m.wsBus.rooms[sibWK]
			if sr == nil {
				continue
			}
			sibPrevSeq := seen.BusSeqs[sibWK]
			sibSeqs = append(sibSeqs, sibSeqRec{wk: sibWK, ver: sr.version, seq: sr.busSeq})
			sibSlice := sr.events
			if !isSessionStart {
				sibSlice = sr.events[unreadEventsStart(sr.events, sibPrevSeq):]
			}
			_, sibClosed := latestEffectiveWorkspaceNotes(sr.events)
			if sibEvs := filterHookEventsForAudience(sibSlice, sibPrevSeq, !isSessionStart, &prof, sibClosed); len(sibEvs) > 0 {
				filteredEvents = append(filteredEvents, sibEvs...)
			}
		}
		if len(sibKeys) > 0 && len(filteredEvents) > 1 {
			slices.SortStableFunc(filteredEvents, func(a, b WorkspaceEvent) int {
				return cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.Seq, b.Seq))
			})
		}

		if isSessionStart {
			busEpoch, hookCallerKey := m.wsBus.stateEpoch.Load(), callerSigParts
			if m.wsBus.countActiveSolosLocked(r, now) > 0 {
				hookCallerKey = convID + "|" + rootConvID + "|" + callerSigParts
			}
			summaryKey := wk + "\x00" + hookCallerKey
			if cached, ok := m.wsBus.hookSummaryCache[summaryKey]; ok && cached.busEpoch == busEpoch && cached.trieEpoch == curTrieEpoch && (cached.minExpiryNano == 0 || nowNano < cached.minExpiryNano) {
				snap := m.wsBus.snapshotRoomPeersLocked(r, wk, now, false)
				m.wsBus.mu.Unlock()
				relMap, _ := m.collectRelevantPeerLeaseMap(wk, snap, convID, rootConvID, &prof, isSameTree, now)
				if !synthetic {
					m.wsBus.storeHookLeaseBaseline(convID, wk, relMap, curState)
				}
				advanceSeen(wk, curVer, curSeq)
				for _, ss := range sibSeqs {
					advanceSeen(ss.wk, ss.ver, ss.seq)
				}
				if blk := renderHookWorkspaceBlock(wk, curVer, curSeq, cached.peerCount, true, cached.leaseBodyLines, filteredEvents); blk != "" {
					blocks = append(blocks, blk)
				}
				continue
			}
			snap := m.wsBus.snapshotRoomPeersLocked(r, wk, now, false)
			m.wsBus.mu.Unlock()

			relMap, _ := m.collectRelevantPeerLeaseMap(wk, snap, convID, rootConvID, &prof, isSameTree, now)
			if !synthetic {
				m.wsBus.storeHookLeaseBaseline(convID, wk, relMap, curState)
			}
			advanceSeen(wk, curVer, curSeq)
			for _, ss := range sibSeqs {
				advanceSeen(ss.wk, ss.ver, ss.seq)
			}
			bodyLines, peerCount := m.buildHookSummaryLines(wk, snap, convID, rootConvID, &prof, isSameTree, now)
			if peerCount == 0 && len(filteredEvents) == 0 {
				continue
			}
			m.wsBus.mu.Lock()
			if len(m.wsBus.hookSummaryCache) >= maxWorkspaceHookSummaryCache {
				clear(m.wsBus.hookSummaryCache)
			}
			if m.wsBus.stateEpoch.Load() == busEpoch && m.pathIndex.Epoch() == curTrieEpoch {
				m.wsBus.hookSummaryCache[summaryKey] = workspaceHookSummaryEntry{leaseBodyLines: slices.Clone(bodyLines), peerCount: peerCount, busEpoch: busEpoch, trieEpoch: curTrieEpoch, minExpiryNano: snap.minExpiryNano}
			}
			m.wsBus.mu.Unlock()
			if blk := renderHookWorkspaceBlock(wk, curVer, curSeq, peerCount, true, bodyLines, filteredEvents); blk != "" {
				blocks = append(blocks, blk)
			}
			continue
		}

		// PreInvocation (invocationNum > 1): strict delta-only, audience/path-filtered output.
		snap := m.wsBus.snapshotRoomPeersLocked(r, wk, now, false)
		prevRel := maps.Clone(m.wsBus.hookLeaseSnapshots[leaseKey])
		hadBaseline := m.wsBus.hookLeaseSeen[leaseKey]
		m.wsBus.mu.Unlock()

		advanceSeen(wk, curVer, curSeq)
		for _, ss := range sibSeqs {
			advanceSeen(ss.wk, ss.ver, ss.seq)
		}
		curRel, peerCount := m.collectRelevantPeerLeaseMap(wk, snap, convID, rootConvID, &prof, isSameTree, now)
		var leaseDeltaLines []string
		if !synthetic {
			if hadBaseline || len(curRel) > 0 {
				leaseDeltaLines = computeLeaseDeltaLines(prevRel, curRel)
			}
			m.wsBus.storeHookLeaseBaseline(convID, wk, curRel, curState)
		}
		if len(leaseDeltaLines) == 0 && len(filteredEvents) == 0 {
			continue
		}
		if blk := renderHookWorkspaceBlock(wk, curVer, curSeq, peerCount, false, leaseDeltaLines, filteredEvents); blk != "" {
			blocks = append(blocks, blk)
		}
	}

	if !synthetic {
		seen.ConversationID, seen.UpdatedAt = convID, now
		m.wsBus.mu.Lock()
		firstWrite := m.wsBus.putSeenCachedLocked(convID, seen)
		m.wsBus.mu.Unlock()
		if seenDirty && m.pluginDataDir != "" {
			m.wsBus.scheduleSeenWrite(convID, seen, firstWrite)
		}
	}
	return strings.Join(blocks, "\n")
}

func (wb *workspaceBus) storeHookLeaseBaseline(convID, wk string, relMap map[string]hookLeaseEntry, st hookRoomState) {
	if wb == nil || convID == "" || wk == "" {
		return
	}
	k := hookLeaseKey{convID: convID, wsKey: wk}
	wb.mu.Lock()
	if wb.hookLeaseSnapshots == nil {
		wb.hookLeaseSnapshots = make(map[hookLeaseKey]map[string]hookLeaseEntry)
	}
	if wb.hookLeaseSeen == nil {
		wb.hookLeaseSeen = make(map[hookLeaseKey]bool)
	}
	if wb.hookRoomStates == nil {
		wb.hookRoomStates = make(map[hookLeaseKey]hookRoomState)
	}
	if len(wb.hookLeaseSnapshots) >= maxWorkspaceSeenCache {
		clear(wb.hookLeaseSnapshots)
		clear(wb.hookLeaseSeen)
		clear(wb.hookRoomStates)
	}
	wb.hookLeaseSnapshots[k] = maps.Clone(relMap)
	wb.hookLeaseSeen[k] = true
	wb.hookRoomStates[k] = st
	wb.mu.Unlock()
}

func workspacePathRelevanceRank(peerPath string, callerPaths []string) int {
	if len(callerPaths) == 0 || peerPath == "" {
		return 3
	}
	pp := strings.Trim(filepath.ToSlash(peerPath), "/")
	pTop, _, _ := strings.Cut(pp, "/")
	pDir := hookPathDir(pp)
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
			best = min(best, 1)
			continue
		}
		cDir := hookPathDir(cp)
		if pDir == cDir || (pDir != "." && cDir != "." && (strings.HasPrefix(pDir, cDir+"/") || strings.HasPrefix(cDir, pDir+"/"))) {
			best = min(best, 1)
		} else if cTop, _, _ := strings.Cut(cp, "/"); cTop == pTop {
			best = min(best, 2)
		}
	}
	return best
}

// --- Inbound Comlink v2 Mesh Ingestion & Outbound Export ---

func (wb *workspaceBus) peerRepoAndSessionCountsLocked(peerNum, repoFP string) (otherRepos, otherSessions, sameRepoSessions int) {
	for fp, sessions := range wb.remoteByFP {
		hasPeer := false
		for _, s := range sessions {
			if s != nil && s.PeerNumber == peerNum {
				hasPeer = true
				if fp == repoFP {
					sameRepoSessions++
				} else {
					otherSessions++
				}
			}
		}
		if hasPeer && fp != repoFP {
			otherRepos++
		}
	}
	return
}

func (wb *workspaceBus) bumpLocalRoomsForFPLocked(repoFP string, now time.Time) []string {
	var touched []string
	wb.stateEpoch.Add(1)
	for wk := range wb.byRepoFP[repoFP] {
		if r := wb.rooms[wk]; r != nil {
			r.version, r.updatedAt = r.version+1, now
			wb.syncRoomMarkerLocked(r, now)
			touched = append(touched, wk)
		}
	}
	return touched
}

func newRemoteWorkspaceSessionRecord(peerNum, peerPrefix, peerPubID, repoFP, sid, hostLabel, kind, title, goal, branch, headSHA string, w, r, s []string, leaseSeq uint64, now, exp time.Time) *RemoteWorkspaceSession {
	rem := maxPathsPerRemoteSession
	wp, u1 := sanitizeRemotePaths(w, rem)
	rp, u2 := sanitizeRemotePaths(r, rem-u1)
	sp, _ := sanitizeRemotePaths(s, rem-u1-u2)
	return &RemoteWorkspaceSession{
		PeerNumber: peerNum, PeerPrefix: peerPrefix, PeerPubID: peerPubID, HostLabel: strings.TrimSpace(hostLabel), RepoFingerprint: repoFP,
		SessionID: sid, FullSessionID: "peer:" + peerPrefix + ":" + sid, Kind: cmp.Or(strings.TrimSpace(kind), "swarm"),
		Title: truncateText(strings.TrimSpace(title), 120), Goal: truncateText(strings.TrimSpace(goal), 240),
		Branch: strings.TrimSpace(branch), HeadSHA: strings.TrimSpace(headSHA), WritePaths: wp, ReadPaths: rp, SoftPaths: sp,
		LeaseSeq: leaseSeq, UpdatedAt: now, ExpiresAt: exp,
	}
}

func (m *Manager) IngestRemoteWorkspaceAnnounce(peerNum, peerPubID string, msg RemoteWorkspaceAnnounce) bool {
	peerNum, repoFP := strings.TrimSpace(peerNum), strings.TrimSpace(msg.RepoFingerprint)
	if m == nil || m.wsBus == nil || peerNum == "" || repoFP == "" {
		return false
	}
	peerPrefix, now := shortStr(peerNum, 12), m.wsBus.now()
	exp := now.Add(clampTTLSec(msg.TTLSeconds, defaultRemoteSessionTTL, minRemoteSessionTTL, maxRemoteSessionTTL))

	m.wsBus.mu.Lock()
	existingRepos, otherSessions, _ := m.wsBus.peerRepoAndSessionCountsLocked(peerNum, repoFP)
	if len(msg.Sessions) > 0 && existingRepos >= maxRemoteReposPerPeer {
		m.wsBus.mu.Unlock()
		return false
	}
	fpMap := m.wsBus.remoteByFP[repoFP]
	if fpMap == nil && len(msg.Sessions) > 0 {
		fpMap = make(map[string]*RemoteWorkspaceSession)
		m.wsBus.remoteByFP[repoFP] = fpMap
	}
	prevLive := make(map[string]*RemoteWorkspaceSession)
	for k, s := range fpMap {
		if s != nil && s.PeerNumber == peerNum {
			if s.ExpiresAt.IsZero() || s.ExpiresAt.After(now) {
				prevLive[k] = s
			}
			delete(fpMap, k)
		}
	}
	budget, nextLive := max(maxRemoteSessionsLimit()-otherSessions, 0), make(map[string]*RemoteWorkspaceSession)
	for _, s := range msg.Sessions {
		if len(nextLive) >= budget {
			break
		}
		sid := strings.TrimSpace(s.SessionID)
		key := peerNum + "|" + sid
		if sid == "" || nextLive[key] != nil {
			continue
		}
		rec := newRemoteWorkspaceSessionRecord(peerNum, peerPrefix, peerPubID, repoFP, sid, cmp.Or(strings.TrimSpace(s.HostLabel), strings.TrimSpace(msg.HostLabel)),
			s.Kind, s.Title, s.Goal, cmp.Or(strings.TrimSpace(s.Branch), strings.TrimSpace(msg.Branch)), cmp.Or(strings.TrimSpace(s.HeadSHA), strings.TrimSpace(msg.HeadSHA)),
			s.WritePaths, s.ReadPaths, s.SoftPaths, s.LeaseSeq, now, exp)
		fpMap[key], nextLive[key] = rec, rec
	}
	if fpMap != nil && len(fpMap) == 0 {
		delete(m.wsBus.remoteByFP, repoFP)
	}
	changed := len(prevLive) != len(nextLive)
	for k, nv := range nextLive {
		if changed || !remoteSessionProjectionEqual(prevLive[k], nv) {
			changed = true
			break
		}
	}
	var touched []string
	if changed {
		touched = m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
	} else if len(nextLive) > 0 || len(prevLive) > 0 {
		m.wsBus.stateEpoch.Add(1)
	}
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(touched, nil, "", false)
	return false
}

func (m *Manager) IngestRemoteWorkspaceLeaseDelta(peerNum, peerPubID string, delta RemoteWorkspaceLeaseDelta) bool {
	peerNum, repoFP, sid := strings.TrimSpace(peerNum), strings.TrimSpace(delta.RepoFingerprint), strings.TrimSpace(delta.SessionID)
	if m == nil || m.wsBus == nil || peerNum == "" || repoFP == "" || sid == "" {
		return false
	}
	peerPrefix, now, key, needFullSync := shortStr(peerNum, 12), m.wsBus.now(), peerNum+"|"+sid, false

	m.wsBus.mu.Lock()
	fpMap := m.wsBus.remoteByFP[repoFP]
	existing := fpMap[key]
	if existing != nil && delta.LeaseSeq <= existing.LeaseSeq {
		m.wsBus.mu.Unlock()
		return false
	}
	if delta.Removed {
		if existing == nil {
			m.wsBus.mu.Unlock()
			return false
		}
		if delete(fpMap, key); len(fpMap) == 0 {
			delete(m.wsBus.remoteByFP, repoFP)
		}
		touched := m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
		m.wsBus.mu.Unlock()
		m.notifyWorkspaceChanges(touched, nil, "", false)
		return false
	}
	if existing == nil {
		existingRepos, otherSessions, sameRepoSessions := m.wsBus.peerRepoAndSessionCountsLocked(peerNum, repoFP)
		if (sameRepoSessions == 0 && existingRepos >= maxRemoteReposPerPeer) || otherSessions+sameRepoSessions >= maxRemoteSessionsLimit() {
			m.wsBus.mu.Unlock()
			return false
		}
		needFullSync = delta.LeaseSeq > 1
		if fpMap == nil {
			fpMap = make(map[string]*RemoteWorkspaceSession)
			m.wsBus.remoteByFP[repoFP] = fpMap
		}
	} else {
		needFullSync = delta.LeaseSeq > existing.LeaseSeq+1
	}
	hostLabel, title, goal := strings.TrimSpace(delta.HostLabel), strings.TrimSpace(delta.Title), strings.TrimSpace(delta.Goal)
	branch, headSHA, kind := strings.TrimSpace(delta.Branch), strings.TrimSpace(delta.HeadSHA), strings.TrimSpace(delta.Kind)
	if existing != nil {
		hostLabel, title, goal = cmp.Or(hostLabel, existing.HostLabel), cmp.Or(title, existing.Title), cmp.Or(goal, existing.Goal)
		branch, headSHA, kind = cmp.Or(branch, existing.Branch), cmp.Or(headSHA, existing.HeadSHA), cmp.Or(kind, existing.Kind)
	}
	fpMap[key] = newRemoteWorkspaceSessionRecord(peerNum, peerPrefix, peerPubID, repoFP, sid, hostLabel, kind, title, goal, branch, headSHA,
		delta.WritePaths, delta.ReadPaths, delta.SoftPaths, delta.LeaseSeq, now, now.Add(defaultRemoteSessionTTL))
	touched := m.wsBus.bumpLocalRoomsForFPLocked(repoFP, now)
	m.wsBus.mu.Unlock()
	m.notifyWorkspaceChanges(touched, nil, "", false)
	return needFullSync
}

func (m *Manager) ingestRemoteEventForRepoFP(peerNum, peerPubID string, ev WorkspaceEvent, prep func(*WorkspaceEvent), perRoom func(*workspaceRoom, *WorkspaceEvent)) ([]wsBusSeq, []WorkspaceEvent, error) {
	peerNum, repoFP := strings.TrimSpace(peerNum), strings.TrimSpace(ev.RepoFingerprint)
	if m == nil || m.wsBus == nil {
		return nil, nil, errors.New("workspace bus unavailable")
	}
	if peerNum == "" || repoFP == "" {
		return nil, nil, errors.New("peer number and repo_fingerprint are required")
	}
	peerPrefix, now := shortStr(peerNum, 12), m.wsBus.now()
	ev.Paths, _ = SanitizePathList(ev.Paths)
	ev.FromHost, ev.OriginPubID = peerPrefix, peerPubID
	if expectedPrefix := "peer:" + peerPrefix + ":"; ev.FromSession == "" {
		ev.FromSession = "peer:" + peerPrefix
	} else if !strings.HasPrefix(ev.FromSession, expectedPrefix) {
		ev.FromSession = expectedPrefix + ev.FromSession
	}
	prep(&ev)

	m.wsBus.mu.Lock()
	fpKeys := slices.Sorted(maps.Keys(m.wsBus.byRepoFP[repoFP]))
	m.wsBus.mu.Unlock()
	m.wsBus.hydrateRooms(fpKeys)

	var wsSeqs []wsBusSeq
	var events []WorkspaceEvent
	var flushed []*workspaceRoom
	m.wsBus.mu.Lock()
	for _, wk := range fpKeys {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		if _, dup := r.originMsgIDs[ev.OriginMsgID]; ev.OriginMsgID != "" && dup {
			continue
		}
		inEv := ev
		inEv.Timestamp = now
		if perRoom != nil {
			perRoom(r, &inEv)
		}
		if stored, err := m.wsBus.appendEventLocked(r, inEv); err == nil {
			flushed, wsSeqs, events = append(flushed, r), append(wsSeqs, wsBusSeq{wk, stored.Seq}), append(events, stored)
		}
	}
	m.wsBus.mu.Unlock()
	for _, r := range flushed {
		_ = m.wsBus.flushRoomDisk(r)
	}
	return wsSeqs, events, nil
}

func (m *Manager) IngestRemoteWorkspaceMessage(peerNum, peerPubID string, ev WorkspaceEvent) error {
	wsSeqs, events, err := m.ingestRemoteEventForRepoFP(peerNum, peerPubID, ev, func(e *WorkspaceEvent) {
		if e.Kind != WorkspaceEventMessage && e.Kind != WorkspaceEventLeaseRequest && e.Kind != WorkspaceEventLeaseYielded && e.Kind != WorkspaceEventOverlapNotice {
			e.Kind = WorkspaceEventMessage
			if e.Intent == "lease_request" {
				e.Kind = WorkspaceEventLeaseRequest
			} else if e.Intent == "lease_yielded" {
				e.Kind = WorkspaceEventLeaseYielded
			}
		}
		if strings.HasPrefix(e.ToSession, "peer:") {
			if parts := strings.SplitN(e.ToSession, ":", 3); len(parts) == 3 && parts[2] != "" {
				e.ToSession = parts[2]
			} else {
				e.ToSession = "all"
			}
		}
	}, func(r *workspaceRoom, e *WorkspaceEvent) {
		reqTTL := e.TTLHops
		e.TTLHops, e.Silent = m.wsBus.resolveThreadTTLLocked(r, e.ThreadID, &reqTTL, e.Silent)
	})
	if err != nil {
		return err
	}
	seenSwarm, seenSolo := make(map[string]struct{}), make(map[string]struct{})
	for i, d := range wsSeqs {
		m.notifyChange("workspace:"+d.wsKey, d.busSeq)
		m.deliverWorkspaceEventLocalDedup(d.wsKey, events[i], "", "", false, seenSwarm, seenSolo)
	}
	return nil
}

func (m *Manager) IngestRemoteWorkspaceBlackboard(peerNum, peerPubID string, ev WorkspaceEvent) error {
	wsSeqs, _, err := m.ingestRemoteEventForRepoFP(peerNum, peerPubID, ev, func(e *WorkspaceEvent) {
		e.Kind, e.ID = WorkspaceEventNote, cmp.Or(e.ID, randomWorkspaceID("rnote"))
	}, nil)
	if err != nil {
		return err
	}
	for _, d := range wsSeqs {
		m.notifyChange("workspace:"+d.wsKey, d.busSeq)
	}
	return nil
}

func (m *Manager) ClearRemoteWorkspacePeer(peerNum string) {
	if peerNum = strings.TrimSpace(peerNum); m == nil || m.wsBus == nil || peerNum == "" {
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
	m.notifyWorkspaceChanges(touched, nil, "", false)
}

func partitionSwarmLeasePaths(leases []ActivePathLease) (writeBySwarm, readBySwarm map[string][]string) {
	writeBySwarm, readBySwarm = make(map[string][]string), make(map[string][]string)
	for _, l := range leases {
		dst := readBySwarm
		if l.Mode == string(leaseModeWrite) || l.ReviewPin {
			dst = writeBySwarm
		}
		if !slices.Contains(dst[l.SwarmID], l.Path) {
			dst[l.SwarmID] = append(dst[l.SwarmID], l.Path)
		}
	}
	return
}

func (wb *workspaceBus) projectLocalSessionLocked(r *workspaceRoom, sessionID string, writeBySwarm, readBySwarm map[string][]string, now time.Time) (RemoteWorkspaceSession, bool) {
	base := RemoteWorkspaceSession{HostLabel: wb.hostLabel, RepoFingerprint: r.repoFingerprint, SessionID: sessionID, HeadSHA: r.headSHA, LeaseSeq: r.leaseSeqs[sessionID], UpdatedAt: now}
	if _, ok := r.localSwarms[sessionID]; ok {
		meta := wb.swarms[sessionID]
		base.Kind, base.Title, base.Goal, base.Branch = "swarm", meta.Title, meta.Goal, r.branch
		base.WritePaths, base.ReadPaths = slices.Clone(writeBySwarm[sessionID]), slices.Clone(readBySwarm[sessionID])
		return base, true
	}
	for _, s := range r.solos {
		if s != nil && s.SessionID == sessionID && !isExpiredAt(s.ExpiresAt, now) {
			base.Kind, base.Title, base.Goal, base.Branch = "solo", s.Label, s.Goal, cmp.Or(s.Branch, r.branch)
			base.SoftPaths = activeSoftClaimPaths(*s, now)
			return base, true
		}
	}
	return base, false
}

func (m *Manager) ExportLocalWorkspaceAnnounces() []RemoteWorkspaceAnnounce {
	if m == nil || m.wsBus == nil {
		return nil
	}
	now := m.wsBus.now()
	var wsKeys []string
	m.wsBus.mu.Lock()
	for wk, r := range m.wsBus.rooms {
		if r != nil && (len(r.localSwarms) > 0 || m.wsBus.countActiveSolosLocked(r, now) > 0) {
			wsKeys = append(wsKeys, wk)
		}
	}
	m.wsBus.mu.Unlock()
	slices.Sort(wsKeys)
	for _, wk := range wsKeys {
		_ = m.wsBus.resolveRepoIdentity(context.Background(), wk, repoIdentityTimeout)
	}
	wBy, rBy := partitionSwarmLeasePaths(m.pathIndex.Snapshot(wsKeys))

	byFP := make(map[string]*RemoteWorkspaceAnnounce)
	m.wsBus.mu.Lock()
	for _, wk := range wsKeys {
		r := m.wsBus.rooms[wk]
		if r == nil || r.repoFingerprint == "" {
			continue
		}
		ann := byFP[r.repoFingerprint]
		if ann == nil {
			ann = &RemoteWorkspaceAnnounce{HostLabel: m.wsBus.hostLabel, RepoFingerprint: r.repoFingerprint, Branch: r.branch, HeadSHA: r.headSHA, Timestamp: now, TTLSeconds: int(defaultRemoteSessionTTL / time.Second)}
			byFP[r.repoFingerprint] = ann
		}
		for sid := range r.localSwarms {
			if proj, ok := m.wsBus.projectLocalSessionLocked(r, sid, wBy, rBy, now); ok {
				ann.Sessions = append(ann.Sessions, proj)
			}
		}
		for _, s := range r.solos {
			if s != nil && !isExpiredAt(s.ExpiresAt, now) {
				if proj, ok := m.wsBus.projectLocalSessionLocked(r, s.SessionID, wBy, rBy, now); ok {
					ann.Sessions = append(ann.Sessions, proj)
				}
			}
		}
	}
	m.wsBus.mu.Unlock()

	var out []RemoteWorkspaceAnnounce
	for _, fp := range slices.Sorted(maps.Keys(byFP)) {
		ann := byFP[fp]
		slices.SortFunc(ann.Sessions, func(a, b RemoteWorkspaceSession) int { return cmp.Compare(a.SessionID, b.SessionID) })
		out = append(out, *ann)
	}
	return out
}

func (m *Manager) buildLocalWorkspaceLeaseDelta(wsKey, sessionID string) (RemoteWorkspaceLeaseDelta, bool) {
	if m == nil || m.wsBus == nil {
		return RemoteWorkspaceLeaseDelta{}, false
	}
	now := m.wsBus.now()
	wBy, rBy := partitionSwarmLeasePaths(m.pathIndex.Snapshot([]string{wsKey}))
	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	r := m.wsBus.rooms[wsKey]
	if r == nil || r.repoFingerprint == "" {
		return RemoteWorkspaceLeaseDelta{}, false
	}
	r.leaseSeqs[sessionID]++
	proj, ok := m.wsBus.projectLocalSessionLocked(r, sessionID, wBy, rBy, now)
	return RemoteWorkspaceLeaseDelta{
		HostLabel: proj.HostLabel, RepoFingerprint: proj.RepoFingerprint, SessionID: sessionID,
		Kind: proj.Kind, Title: proj.Title, Goal: proj.Goal, Branch: proj.Branch, HeadSHA: proj.HeadSHA,
		LeaseSeq: r.leaseSeqs[sessionID], WritePaths: proj.WritePaths, ReadPaths: proj.ReadPaths, SoftPaths: proj.SoftPaths,
		Removed: !ok, Timestamp: now,
	}, true
}

func (m *Manager) collectWorkspacePeerBlackboardSeed(swarmID string, wsURIs []string) (siblingSwarmIDs []string, noteEntries []BlackboardEntry) {
	keys := normalizeBusWSKeys(wsURIs)
	if m == nil || m.wsBus == nil || len(keys) == 0 {
		return nil, nil
	}
	seenWS, seenSwarm, seenNote := make(map[string]struct{}), map[string]struct{}{swarmID: {}}, make(map[string]struct{})
	m.wsBus.mu.Lock()
	for _, wk := range keys {
		seenWS[wk] = struct{}{}
		for _, otherWK := range m.wsBus.relatedRoomKeysLocked(m.wsBus.rooms[wk], wk) {
			seenWS[otherWK] = struct{}{}
		}
	}
	m.wsBus.mu.Unlock()
	allWS := slices.Sorted(maps.Keys(seenWS))
	m.wsBus.hydrateRooms(allWS)

	m.wsBus.mu.Lock()
	defer m.wsBus.mu.Unlock()
	for _, wk := range allWS {
		r := m.wsBus.rooms[wk]
		if r == nil {
			continue
		}
		for sid := range r.localSwarms {
			if _, skip := seenSwarm[sid]; !skip {
				seenSwarm[sid] = struct{}{}
				siblingSwarmIDs = append(siblingSwarmIDs, sid)
			}
		}
		effectiveNotes, _ := latestEffectiveWorkspaceNotes(r.events)
		for _, ev := range effectiveNotes {
			host := cmp.Or(ev.FromHost, "local")
			nKey := host + "|" + ev.FromSession + "|" + cmp.Or(ev.ID, strconv.FormatUint(ev.Seq, 10))
			if _, dup := seenNote[nKey]; dup {
				continue
			}
			seenNote[nKey] = struct{}{}
			bbKind, bbStatus := ev.Intent, ev.Status
			if ValidateBlackboardKind(bbKind) != nil {
				bbKind = BlackboardKindContract
			}
			if ValidateBlackboardStatus(bbStatus) != nil {
				bbStatus = BlackboardStatusOpen
			}
			noteEntries = append(noteEntries, BlackboardEntry{
				Seq: ev.Seq, SwarmID: "workspace:" + host + ":" + ev.FromSession, ID: cmp.Or(ev.ID, fmt.Sprintf("ws-note-%d", ev.Seq)),
				Kind: bbKind, Domain: "workspace", Files: slices.Clone(ev.Paths), Title: ev.Title, Body: ev.Body,
				Status: bbStatus, SupersedesID: ev.SupersedesID, Author: ev.FromSession, CreatedAt: ev.Timestamp,
				PrevSHA256: ev.PrevSHA256, EntrySHA256: ev.EntrySHA256,
			})
		}
	}
	slices.Sort(siblingSwarmIDs)
	return
}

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
	var snap roomPeersSnapshot
	m.wsBus.mu.Lock()
	if r := m.wsBus.rooms[wsKey]; r != nil {
		snap = m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, false)
	}
	m.wsBus.mu.Unlock()
	snap.recentTouches = append(snap.recentTouches, m.collectSettledPathTouches(wsKey, now)...)
	var hints, pingTargets []string
	for _, p := range overlapErr.Paths {
		owners, _, _ := m.attributePathOwners(wsKey, p, snap.siblingWSKeys, snap.solos, snap.remotes, snap.recentTouches)
		hints = append(hints, fmt.Sprintf("%s (owner: %s)", p, strings.Join(owners, ", ")))
		for _, o := range owners {
			if target := strings.Split(strings.Split(o, "/")[0], " ")[0]; o != "unattributed" && target != "" && !slices.Contains(pingTargets, target) {
				pingTargets = append(pingTargets, target)
			}
		}
	}
	ping := ""
	if len(pingTargets) > 0 {
		ping = fmt.Sprintf("; coordinate via nex_workspace(action=\"message\", to=%q, intent=\"request_reply\", paths=%q, text=\"...\")", pingTargets[0], overlapErr.Paths)
	}
	return fmt.Errorf("%w [overlap owners: %s%s]", err, strings.Join(hints, "; "), ping)
}
