package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	swarmmodel "github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type contextProviderMode string

const (
	contextModeUniversal contextProviderMode = "universal"
	contextModePlan      contextProviderMode = "plan"
	contextModeContext   contextProviderMode = "context"

	contextFailureKindUnauthenticated = "CONTEXT_FAILURE_KIND_UNAUTHENTICATED"

	maxCandidateLabelRunes = 80
	maxCandidateDescRunes  = 160

	localPlanDraftCap = 64
	localPlanDraftTTL = 15 * time.Minute
	maxHydratedSwarms = 3
)

const (
	tierAttentionAccord = 0
	tierAttentionTask   = 1
	tierAttentionRun    = 2
	tierActiveSwarm     = 10
	tierActiveRun       = 15
	tierActiveSubItem   = 20
	tierOnlinePeer      = 30
	tierWorkspace       = 40
	tierDAG             = 50
	tierAgent           = 55
	tierRecentSwarm     = 60
	tierOfflinePeer     = 70
	tierInactiveSubItem = 80
)

var (
	validSidecarHostRE = regexp.MustCompile(`^[a-z0-9._-]+$`)
	errHTTPUnauth      = errors.New("sidecar authentication required")
)

func parseContextMode(raw string) (contextProviderMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(contextModeUniversal):
		return contextModeUniversal, nil
	case string(contextModePlan):
		return contextModePlan, nil
	case string(contextModeContext):
		return contextModeContext, nil
	default:
		return "", fmt.Errorf("unsupported --mode %q (want universal, plan, or context)", raw)
	}
}

func parseScopeCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		k := canonicalKindAlias(p)
		if k == "" {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	return out
}

func canonicalKindAlias(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "swarm", "swarms":
		return "swarm"
	case "task", "tasks":
		return "task"
	case "accord", "accords", "vote", "gate":
		return "accord"
	case "member", "members", "worker", "workers", "verifier", "verifiers":
		return "member"
	case "blackboard", "bb", "note", "notes":
		return "blackboard"
	case "artifact", "artifacts":
		return "artifact"
	case "peer", "peers", "comlink", "mesh":
		return "peer"
	case "dag", "dags", "pipeline", "pipelines":
		return "dag"
	case "run", "runs":
		return "run"
	case "workspace", "workspaces", "ws":
		return "workspace"
	case "worktree", "worktrees", "wt":
		return "worktree"
	case "agent", "agents":
		return "agent"
	case "draft", "drafts", "plan", "plans":
		return "draft"
	case "context", "contexts", "package", "packages":
		return "context"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func persistentStdioRPCEnvVars() []string {
	hostEnv := strings.ToUpper(strings.TrimSpace(activeconv.AntigravityHostID)) + "_STDIORPC_PERSISTENT"
	if hostEnv == "_STDIORPC_PERSISTENT" || hostEnv == persistentStdioRPCEnvVar {
		return []string{persistentStdioRPCEnvVar}
	}
	return []string{hostEnv, persistentStdioRPCEnvVar}
}

func isPersistentStdioRPCEnv() bool {
	for _, key := range persistentStdioRPCEnvVars() {
		if strings.TrimSpace(os.Getenv(key)) == "1" {
			return true
		}
	}
	return false
}

func allowedSidecarHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" {
		return false
	}
	if h == "nectere" {
		return true
	}
	if sh := strings.ToLower(strings.TrimSpace(mcp.SidecarHost())); sh != "" && h == sh {
		return true
	}
	if pr := strings.TrimSpace(os.Getenv("PLUGIN_ROOT")); pr != "" {
		base := strings.ToLower(filepath.Base(strings.TrimRight(pr, `/\`)))
		if validSidecarHostRE.MatchString(base) && h == base {
			return true
		}
	}
	return false
}

func stripAuthQueryParams(rawURI string, u *url.URL) (string, bool) {
	if u == nil {
		return rawURI, false
	}
	hadSensitive := u.User != nil
	q, parseErr := url.ParseQuery(u.RawQuery)
	if parseErr != nil {
		// Fail closed on malformed queries (e.g. legacy ';' separators like
		// ?swarm=swm-1&x=1;token=SECRET): always rebuild from parsed valid pairs.
		hadSensitive = true
	}
	for k := range q {
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "token", "access_token", "auth":
			delete(q, k)
			hadSensitive = true
		}
	}
	if !hadSensitive {
		return rawURI, false
	}
	clone := *u
	clone.User = nil
	clone.RawQuery = q.Encode()
	return clone.String(), true
}

func isHTTPAuthStatus(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden
}

func unauthenticatedSearchResponse(msg string) SearchResponse {
	return SearchResponse{
		Ok:           false,
		ErrorMessage: firstNonEmpty(msg, "Nectere sidecar authentication failed"),
		FailureKind:  contextFailureKindUnauthenticated,
		UserHelp:     "Restart or unlock Nectere in Antigravity Hub to refresh sidecar authentication.",
	}
}

func unauthenticatedResolveResponse(msg string) ResolveUriResponse {
	return ResolveUriResponse{
		Ok:           false,
		ErrorMessage: firstNonEmpty(msg, "Nectere sidecar authentication failed"),
		FailureKind:  contextFailureKindUnauthenticated,
		UserHelp:     "Restart or unlock Nectere in Antigravity Hub to refresh sidecar authentication.",
	}
}

// --- Sanitization & Truncation ---

func collapseSpaces(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSpace := true
	for _, r := range s {
		if r == '\r' || r == '\n' || r == '\t' || unicode.IsSpace(r) {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
			continue
		}
		b.WriteRune(r)
		inSpace = false
	}
	return strings.TrimSpace(b.String())
}

func truncateRunesWord(s string, maxRunes int) string {
	s = collapseSpaces(s)
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	runes := []rune(s)
	cut := maxRunes - 1
	bestSpace := -1
	minBoundary := (cut * 2) / 3
	for i := cut; i >= minBoundary; i-- {
		if unicode.IsSpace(runes[i]) {
			bestSpace = i
			break
		}
	}
	if bestSpace > 0 {
		cut = bestSpace
	}
	trimmed := strings.TrimRightFunc(string(runes[:cut]), func(r rune) bool {
		return unicode.IsSpace(r) || r == ',' || r == ';' || r == ':' || r == '-' || r == '·'
	})
	if trimmed == "" {
		trimmed = string(runes[:maxRunes-1])
	}
	return trimmed + "…"
}

func sanitizeCandidateItem(item CandidateItem) (CandidateItem, bool) {
	item.URI = strings.TrimSpace(item.URI)
	item.Label = truncateRunesWord(item.Label, maxCandidateLabelRunes)
	if item.URI == "" || item.Label == "" {
		return CandidateItem{}, false
	}
	item.Description = truncateRunesWord(item.Description, maxCandidateDescRunes)
	return item, true
}

// --- Pre-encoded 16x16 SVG Icons ---

var preEncodedSVGIcons = buildPreEncodedSVGIcons()

func svgDataURI(inner string) string {
	svg := `<svg xmlns="http://www.w3.org/2000/svg" width="16" height="16" viewBox="0 0 16 16" fill="none">` + inner + `</svg>`
	return "data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString([]byte(svg))
}

func buildPreEncodedSVGIcons() map[string]string {
	shapes := map[string]func(color string) string{
		"swarm": func(c string) string {
			return fmt.Sprintf(`<polygon points="8,1.5 14,5 14,11 8,14.5 2,11 2,5" stroke="%s" stroke-width="1.5" fill="none"/><circle cx="8" cy="8" r="2.2" fill="%s"/>`, c, c)
		},
		"task": func(c string) string {
			return fmt.Sprintf(`<rect x="2.5" y="2.5" width="11" height="11" rx="2.5" stroke="%s" stroke-width="1.5" fill="none"/><path d="M5.5 8l1.8 1.8L10.8 6.2" stroke="%s" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>`, c, c)
		},
		"accord": func(c string) string {
			return fmt.Sprintf(`<path d="M8 2.2L13.5 4.5V8.2c0 3-2.3 4.9-5.5 5.6-3.2-.7-5.5-2.6-5.5-5.6V4.5L8 2.2z" stroke="%s" stroke-width="1.5" fill="none"/><circle cx="8" cy="8" r="1.8" fill="%s"/>`, c, c)
		},
		"member": func(c string) string {
			return fmt.Sprintf(`<circle cx="8" cy="5.5" r="2.5" stroke="%s" stroke-width="1.5" fill="none"/><path d="M3.2 13.5c.8-2.2 2.6-3.3 4.8-3.3s4 1.1 4.8 3.3" stroke="%s" stroke-width="1.5" stroke-linecap="round"/>`, c, c)
		},
		"blackboard": func(c string) string {
			return fmt.Sprintf(`<rect x="2.5" y="2.5" width="11" height="11" rx="1.8" stroke="%s" stroke-width="1.5" fill="none"/><path d="M5 6h6M5 9h4.2" stroke="%s" stroke-width="1.5" stroke-linecap="round"/>`, c, c)
		},
		"artifact": func(c string) string {
			return fmt.Sprintf(`<path d="M4 2h5.5L12.5 5v9H4V2z" stroke="%s" stroke-width="1.5" stroke-linejoin="round" fill="none"/><path d="M6 8.5h4M6 11h3" stroke="%s" stroke-width="1.4" stroke-linecap="round"/>`, c, c)
		},
		"peer": func(c string) string {
			return fmt.Sprintf(`<circle cx="4" cy="4.5" r="1.8" stroke="%s" stroke-width="1.4"/><circle cx="12" cy="4.5" r="1.8" stroke="%s" stroke-width="1.4"/><circle cx="8" cy="12" r="1.8" stroke="%s" stroke-width="1.4"/><path d="M5.6 5.5l1.6 5M10.4 5.5l-1.6 5M5.8 4.5h4.4" stroke="%s" stroke-width="1.3"/>`, c, c, c, c)
		},
		"dag": func(c string) string {
			return fmt.Sprintf(`<circle cx="4" cy="8" r="1.8" fill="%s"/><circle cx="12" cy="4.5" r="1.8" fill="%s"/><circle cx="12" cy="11.5" r="1.8" fill="%s"/><path d="M5.5 7.2L10.3 5M5.5 8.8l4.8 2.2" stroke="%s" stroke-width="1.5"/>`, c, c, c, c)
		},
		"run": func(c string) string {
			return fmt.Sprintf(`<circle cx="8" cy="8" r="6" stroke="%s" stroke-width="1.5" fill="none"/><polygon points="6.5,5.3 11.2,8 6.5,10.7" fill="%s"/>`, c, c)
		},
		"workspace": func(c string) string {
			return fmt.Sprintf(`<path d="M2 4.5c0-.8.7-1.5 1.5-1.5h3l1.3 1.5H12.5c.8 0 1.5.7 1.5 1.5v5.8c0 .8-.7 1.5-1.5 1.5h-9c-.8 0-1.5-.7-1.5-1.5V4.5z" stroke="%s" stroke-width="1.5" fill="none"/>`, c)
		},
		"worktree": func(c string) string {
			return fmt.Sprintf(`<circle cx="5" cy="4" r="1.6" stroke="%s" stroke-width="1.4"/><circle cx="5" cy="12" r="1.6" stroke="%s" stroke-width="1.4"/><circle cx="11.5" cy="6.5" r="1.6" stroke="%s" stroke-width="1.4"/><path d="M5 5.6v4.8M6.5 4.8l3.5 1.3" stroke="%s" stroke-width="1.4"/>`, c, c, c, c)
		},
		"agent": func(c string) string {
			return fmt.Sprintf(`<rect x="3" y="4" width="10" height="8.5" rx="2" stroke="%s" stroke-width="1.5" fill="none"/><circle cx="6.2" cy="8.2" r="1" fill="%s"/><circle cx="9.8" cy="8.2" r="1" fill="%s"/><path d="M8 2v2" stroke="%s" stroke-width="1.5" stroke-linecap="round"/>`, c, c, c, c)
		},
		"draft": func(c string) string {
			return fmt.Sprintf(`<path d="M8 2l5.2 3v6L8 14l-5.2-3V5L8 2z" stroke="%s" stroke-width="1.4" stroke-dasharray="2 1.2" fill="none"/><path d="M5.5 8h5M8 5.5v5" stroke="%s" stroke-width="1.5" stroke-linecap="round"/>`, c, c)
		},
		"context": func(c string) string {
			return fmt.Sprintf(`<path d="M8 2.2L13.8 5 8 7.8 2.2 5 8 2.2z" stroke="%s" stroke-width="1.4" fill="none"/><path d="M2.2 8L8 10.8 13.8 8M2.2 11L8 13.8 13.8 11" stroke="%s" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>`, c, c)
		},
		"sidecar": func(c string) string {
			return fmt.Sprintf(`<rect x="2" y="2.5" width="12" height="11" rx="2" stroke="%s" stroke-width="1.5" fill="none"/><path d="M2 5.8h12M6.5 5.8v7.7" stroke="%s" stroke-width="1.4"/>`, c, c)
		},
	}

	colors := map[string]string{
		"active":    "#22c55e",
		"attention": "#f59e0b",
		"error":     "#ef4444",
		"completed": "#60a5fa",
		"idle":      "#94a3b8",
		"default":   "#38bdf8",
	}

	icons := make(map[string]string, len(shapes)*len(colors))
	for kind, render := range shapes {
		for state, color := range colors {
			icons[kind+":"+state] = svgDataURI(render(color))
		}
	}
	return icons
}

func iconToneForState(kind, status string) string {
	st := strings.ToLower(strings.TrimSpace(status))
	switch st {
	case swarmmodel.TaskStatusRejected, string(nex.AccordPhaseDeadlocked), string(nex.AccordPhaseExpired), "breached", "failed", "failed_safely", "dissent", "error", "parse_error", "specification_defect_reported", "killed", "orphaned":
		return "error"
	case string(nex.AccordPhaseOpen), "voting", "proposing", swarmmodel.TaskStatusBlocked, swarmmodel.TaskStatusIncomplete, swarmmodel.TaskStatusWaitingHold, swarmmodel.TaskStatusWaitingGate, "hold", "dirty", "attention", "paused", "hazard":
		return "attention"
	case swarmmodel.TaskStatusActive, swarmmodel.TaskStatusUnclaimed, swarmmodel.TaskStatusWaitingDeps, swarmmodel.TaskStatusWaitingPaths, swarmmodel.TaskStatusReported, swarmmodel.TaskStatusReviewed, "running", "working", "in_progress", "leased", "online", "connected", "ready", "claimed", "balanced", "parallel", "live", "handoff", "brief":
		return "active"
	case swarmmodel.TaskStatusAccepted, string(nex.AccordPhaseDecided), "completed", "settled", "resolved", "done", "merged", "focused", "glance", "deep", "user", "contract":
		return "completed"
	case swarmmodel.TaskStatusSkipped, swarmmodel.TaskStatusCancelled, swarmmodel.TaskStatusSuperseded, swarmmodel.TaskStatusBypassed, "offline", "archived", "pruned", "parked", "idle", "unknown":
		return "idle"
	}
	switch kind {
	case "accord", "blackboard":
		return "attention"
	case "draft", "context", "sidecar":
		return "default"
	default:
		return "default"
	}
}

func iconURIForKindState(kind, status string) string {
	k := canonicalKindAlias(kind)
	if k == "" {
		k = "swarm"
	}
	tone := iconToneForState(k, status)
	if uri, ok := preEncodedSVGIcons[k+":"+tone]; ok {
		return uri
	}
	if uri, ok := preEncodedSVGIcons[k+":default"]; ok {
		return uri
	}
	return preEncodedSVGIcons["swarm:default"]
}

// --- Option B Index & Hydration Structs ---

type richArtifactAPIItem struct {
	Slot      string `json:"slot,omitempty"`
	Digest    string `json:"digest,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	Path      string `json:"path,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

type richTaskReviewAPIItem struct {
	Dissent bool `json:"dissent"`
}

type richTaskAPIItem struct {
	Name               string                         `json:"name"`
	Purpose            string                         `json:"purpose"`
	AcceptanceCriteria string                         `json:"acceptance_criteria"`
	Scope              string                         `json:"scope"`
	Status             string                         `json:"status"`
	DissentPolicy      string                         `json:"dissent_policy,omitempty"`
	Outcome            string                         `json:"outcome,omitempty"`
	ReportHash         string                         `json:"report_hash,omitempty"`
	ReportOutcome      string                         `json:"report_outcome,omitempty"`
	ReportSummary      string                         `json:"report_summary,omitempty"`
	Assignee           string                         `json:"assignee,omitempty"`
	HoldReason         string                         `json:"hold_reason,omitempty"`
	CostTier           string                         `json:"cost_tier,omitempty"`
	UpdatedAt          time.Time                      `json:"updated_at,omitempty"`
	PhaseEnteredAt     *time.Time                     `json:"phase_entered_at,omitempty"`
	ClaimedAt          *time.Time                     `json:"claimed_at,omitempty"`
	ReportedAt         *time.Time                     `json:"reported_at,omitempty"`
	Artifacts          map[string]richArtifactAPIItem `json:"artifacts,omitempty"`
	Reviews            []richTaskReviewAPIItem        `json:"reviews,omitempty"`
}

type richAccordAPIItem struct {
	GateID    string    `json:"gate_id"`
	AccordID  string    `json:"accord_id"`
	Purpose   string    `json:"purpose"`
	Domain    string    `json:"domain,omitempty"`
	Phase     string    `json:"phase"`
	Voters    []string  `json:"voters,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

type richMemberAPIItem struct {
	Name        string    `json:"name"`
	Role        string    `json:"role"`
	Agent       string    `json:"agent,omitempty"`
	ModelLabel  string    `json:"model_label,omitempty"`
	ModelEnum   string    `json:"model_enum,omitempty"`
	State       string    `json:"state"`
	HostKind    string    `json:"host_kind,omitempty"`
	ComlinkPeer string    `json:"comlink_peer,omitempty"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
}

type richBlackboardAPIItem struct {
	ID        string    `json:"id"`
	Seq       uint64    `json:"seq"`
	Kind      string    `json:"kind"`
	Domain    string    `json:"domain"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	Status    string    `json:"status"`
	Author    string    `json:"author"`
	CreatedAt time.Time `json:"created_at,omitempty"`
}

type richSwarmAPIItem struct {
	SwarmID          string                       `json:"swarm_id"`
	Title            string                       `json:"title"`
	GoalPurpose      string                       `json:"goal_purpose"`
	Constraints      string                       `json:"constraints,omitempty"`
	Status           string                       `json:"status"`
	BoardSeq         uint64                       `json:"board_seq"`
	MemberCount      int                          `json:"member_count"`
	ActiveMembers    int                          `json:"active_members"`
	TaskCount        int                          `json:"task_count"`
	AcceptedTasks    int                          `json:"accepted_tasks"`
	OpenAccords      int                          `json:"open_accords"`
	BlockedTasks     int                          `json:"blocked_tasks,omitempty"`
	FailedTasks      int                          `json:"failed_tasks,omitempty"`
	IssueCount       int                          `json:"issue_count,omitempty"`
	Archived         bool                         `json:"archived,omitempty"`
	Paused           bool                         `json:"paused,omitempty"`
	UpdatedAt        time.Time                    `json:"updated_at"`
	TaskOrder        []string                     `json:"task_order,omitempty"`
	AccordOrder      []string                     `json:"accord_order,omitempty"`
	Members          map[string]richMemberAPIItem `json:"members,omitempty"`
	Tasks            map[string]richTaskAPIItem   `json:"tasks,omitempty"`
	Accords          map[string]richAccordAPIItem `json:"accords,omitempty"`
	Blackboard       []richBlackboardAPIItem      `json:"blackboard,omitempty"`
	SeededBlackboard []richBlackboardAPIItem      `json:"seeded_blackboard,omitempty"`
}

type runSummaryAPIItem struct {
	RunID               string     `json:"run_id"`
	PipelineName        string     `json:"pipeline_name"`
	PipelineDescription string     `json:"pipeline_description,omitempty"`
	Status              string     `json:"status"`
	Error               string     `json:"error,omitempty"`
	NexumGoalID         string     `json:"nexum_goal_id,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
	FinishedAt          *time.Time `json:"finished_at,omitempty"`
}

type worktreeAPIItem struct {
	Info struct {
		ID         string `json:"id,omitempty"`
		Path       string `json:"path,omitempty"`
		Branch     string `json:"branch,omitempty"`
		SwarmID    string `json:"swarm_id,omitempty"`
		MemberName string `json:"member_name,omitempty"`
	} `json:"info"`
	SwarmID    string    `json:"swarm_id,omitempty"`
	MemberName string    `json:"member_name,omitempty"`
	Exists     bool      `json:"exists"`
	Tracked    bool      `json:"tracked"`
	Dirty      bool      `json:"dirty"`
	Merged     bool      `json:"merged"`
	Orphan     bool      `json:"orphan"`
	ModTime    time.Time `json:"mod_time,omitempty"`
}

type agentAPIItem struct {
	Name           string   `json:"name"`
	Description    string   `json:"description,omitempty"`
	Model          string   `json:"model,omitempty"`
	Style          string   `json:"style,omitempty"`
	DefaultRole    string   `json:"default_role,omitempty"`
	CapabilityTags []string `json:"capability_tags,omitempty"`
	ReadOnly       bool     `json:"read_only,omitempty"`
}

type contextIndexResponse struct {
	GeneratedAt          string              `json:"generated_at"`
	FederationConfigured *bool               `json:"federation_configured,omitempty"`
	HostLabel            string              `json:"host_label,omitempty"`
	ActiveSwarms         int                 `json:"active_swarms"`
	ActiveRuns           int                 `json:"active_runs"`
	Swarms               []richSwarmAPIItem  `json:"swarms"`
	Pipelines            []pipelineAPIItem   `json:"pipelines"`
	Runs                 []runSummaryAPIItem `json:"runs"`
	Workspaces           []workspaceAPIItem  `json:"workspaces"`
	Worktrees            []worktreeAPIItem   `json:"worktrees"`
	Agents               []agentAPIItem      `json:"agents"`
	Peers                []federationPeerAPI `json:"peers,omitempty"`
}

func (sw richSwarmAPIItem) summaryItem() swarmAPIItem {
	out := swarmAPIItem{
		SwarmID:       sw.SwarmID,
		Title:         sw.Title,
		GoalPurpose:   sw.GoalPurpose,
		Status:        sw.Status,
		BoardSeq:      sw.BoardSeq,
		MemberCount:   sw.MemberCount,
		ActiveMembers: sw.ActiveMembers,
		TaskCount:     sw.TaskCount,
		AcceptedTasks: sw.AcceptedTasks,
		OpenAccords:   sw.OpenAccords,
		UpdatedAt:     sw.UpdatedAt,
	}
	if len(sw.Members) > 0 {
		out.Members = make(map[string]struct {
			State string `json:"state"`
		}, len(sw.Members))
		for k, m := range sw.Members {
			out.Members[k] = struct {
				State string `json:"state"`
			}{State: m.State}
		}
	}
	if len(sw.Tasks) > 0 {
		out.Tasks = make(map[string]struct {
			Status string `json:"status"`
		}, len(sw.Tasks))
		for k, t := range sw.Tasks {
			out.Tasks[k] = struct {
				Status string `json:"status"`
			}{Status: t.Status}
		}
	}
	if len(sw.Accords) > 0 {
		out.Accords = make(map[string]struct {
			Phase string `json:"phase"`
		}, len(sw.Accords))
		for k, ac := range sw.Accords {
			out.Accords[k] = struct {
				Phase string `json:"phase"`
			}{Phase: ac.Phase}
		}
	}
	return out
}

func (sw richSwarmAPIItem) toSwarmCandidate() rankedCandidate {
	cand := sw.summaryItem().toCandidate()
	cand.kind = "swarm"
	cand.swarmID = sw.SwarmID
	cand.swarmTitle = firstNonEmpty(sw.Title, sw.SwarmID)
	st := strings.ToLower(strings.TrimSpace(sw.Status))
	if st == "active" {
		cand.tier = tierActiveSwarm
	} else {
		cand.tier = tierRecentSwarm
	}
	cand.status = st
	if sw.Paused {
		cand.tags = append(cand.tags, "paused", "resume", "attention")
	}
	if st == "active" {
		cand.tags = append(cand.tags, "active", "resume")
	} else if st != "" {
		cand.tags = append(cand.tags, st)
	}
	if sw.OpenAccords > 0 || sw.BlockedTasks > 0 || sw.FailedTasks > 0 || sw.IssueCount > 0 {
		cand.tags = append(cand.tags, "attention")
	}
	if sw.OpenAccords > 0 {
		cand.tags = append(cand.tags, "accord")
	}
	if sw.Archived {
		cand.tags = append(cand.tags, "archived")
	}
	if sw.Constraints != "" {
		cand.extraText = strings.TrimSpace(cand.extraText + " " + sw.Constraints)
	}
	toneStatus := sw.Status
	if sw.FailedTasks > 0 {
		toneStatus = "failed"
	} else if sw.Paused || sw.BlockedTasks > 0 || sw.OpenAccords > 0 {
		toneStatus = "attention"
	}
	cand.item.IconURI = iconURIForKindState("swarm", toneStatus)
	return cand
}

func (r runSummaryAPIItem) toCandidate() rankedCandidate {
	st := strings.ToLower(strings.TrimSpace(r.Status))
	if st == "" {
		st = "unknown"
	}
	tier := tierInactiveSubItem
	tags := []string{st}
	switch st {
	case "failed", "error":
		tier = tierAttentionRun
		tags = append(tags, "attention", "failed", "resume")
	case "waiting", "waiting_gate", "paused":
		tier = tierAttentionRun
		tags = append(tags, "attention", "resume")
	case "running", "active", "pending", "queued":
		tier = tierActiveRun
		tags = append(tags, "active", "resume")
	}
	desc := firstNonEmpty(r.Error, r.PipelineDescription)
	if desc != "" {
		desc = st + " · " + desc
	} else {
		desc = st + " · DAG run"
	}
	updated := r.UpdatedAt
	if updated.IsZero() {
		updated = r.CreatedAt
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://run/" + sanitizeURISegment(r.RunID),
			IconURI:     iconURIForKindState("run", st),
			Label:       firstNonEmpty(r.PipelineName, r.RunID),
			Description: desc,
		},
		tier:       tier,
		kind:       "run",
		status:     st,
		tags:       tags,
		primaryOrd: updated.UnixNano(),
		updatedAt:  updated,
		extraText:  r.RunID + " " + r.PipelineName + " " + r.NexumGoalID + " " + r.Error,
	}
}

func (wt worktreeAPIItem) effectiveSwarmID() string {
	return firstNonEmpty(wt.SwarmID, wt.Info.SwarmID)
}

func (wt worktreeAPIItem) effectiveMemberName() string {
	return firstNonEmpty(wt.MemberName, wt.Info.MemberName)
}

func (wt worktreeAPIItem) uriID() string {
	swID := wt.effectiveSwarmID()
	mem := strings.TrimPrefix(wt.effectiveMemberName(), "@")
	if swID != "" && mem != "" {
		return sanitizeURISegment(swID) + "/" + sanitizeURISegment(mem)
	}
	if id := sanitizeURISegment(wt.Info.ID); id != "" {
		return id
	}
	if br := sanitizeURISegment(wt.Info.Branch); br != "" {
		return br
	}
	if p := strings.TrimSpace(wt.Info.Path); p != "" {
		return firstNonEmpty(sanitizeURISegment(filepath.Base(p)), "worktree")
	}
	return "worktree"
}

func (wt worktreeAPIItem) toCandidate() rankedCandidate {
	swID := wt.effectiveSwarmID()
	mem := wt.effectiveMemberName()
	label := firstNonEmpty(wt.Info.Branch, wt.Info.ID)
	if mem != "" {
		if label != "" {
			label = fmt.Sprintf("%s (%s)", mem, label)
		} else {
			label = mem
		}
	}
	if label == "" && wt.Info.Path != "" {
		label = filepath.Base(wt.Info.Path)
	}
	if label == "" {
		label = wt.uriID()
	}

	var parts []string
	status := "clean"
	tags := []string{}
	tier := tierInactiveSubItem
	if wt.Orphan {
		parts = append(parts, "orphan")
		tags = append(tags, "orphan", "attention")
		status = "orphaned"
		tier = tierWorkspace
	}
	if wt.Dirty {
		parts = append(parts, "dirty")
		tags = append(tags, "dirty", "active", "resume", "attention")
		status = "dirty"
		tier = tierWorkspace
	} else {
		parts = append(parts, "clean")
	}
	if wt.Merged {
		parts = append(parts, "merged")
		tags = append(tags, "merged")
	} else if !wt.Orphan {
		tier = tierWorkspace
		tags = append(tags, "active")
	}
	if swID != "" {
		parts = append(parts, swID)
	}
	if wt.Info.Branch != "" {
		parts = append(parts, "branch "+wt.Info.Branch)
	}

	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://worktree/" + wt.uriID(),
			IconURI:     iconURIForKindState("worktree", status),
			Label:       label,
			Description: strings.Join(parts, " · "),
		},
		tier:       tier,
		kind:       "worktree",
		status:     status,
		tags:       tags,
		swarmID:    swID,
		primaryOrd: wt.ModTime.UnixNano(),
		updatedAt:  wt.ModTime,
		extraText:  strings.Join([]string{wt.Info.ID, wt.Info.Branch, wt.Info.Path, swID, mem}, " "),
	}
}

func (ag agentAPIItem) toCandidate() rankedCandidate {
	parts := []string{}
	if ag.Style != "" {
		parts = append(parts, ag.Style)
	}
	if ag.Model != "" {
		parts = append(parts, ag.Model)
	}
	if ag.DefaultRole != "" {
		parts = append(parts, ag.DefaultRole)
	}
	if ag.Description != "" {
		parts = append(parts, ag.Description)
	}
	desc := strings.Join(parts, " · ")
	if desc == "" {
		desc = "Nectere agent archetype"
	}
	state := "active"
	var ord int64
	if strings.EqualFold(ag.Style, "main") {
		ord = 2
	} else if strings.EqualFold(ag.Style, "subagent") {
		ord = 1
	}
	if ag.ReadOnly {
		state = "completed"
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://agent/" + sanitizeURISegment(ag.Name),
			IconURI:     iconURIForKindState("agent", state),
			Label:       ag.Name,
			Description: desc,
		},
		tier:       tierAgent,
		kind:       "agent",
		status:     strings.ToLower(ag.Style),
		primaryOrd: ord,
		extraText:  strings.Join(ag.CapabilityTags, " ") + " " + ag.Description + " " + ag.Model,
	}
}

func taskToCandidate(swarmID, swarmTitle, mapKey string, t richTaskAPIItem, parentActive bool) (rankedCandidate, bool) {
	name := firstNonEmpty(t.Name, mapKey)
	purpose := strings.TrimSpace(t.Purpose)
	// Skip skeleton count-only stubs that contain only {"status": "..."} with no task metadata.
	if strings.TrimSpace(t.Name) == "" && purpose == "" && strings.TrimSpace(t.AcceptanceCriteria) == "" && strings.TrimSpace(t.Assignee) == "" {
		return rankedCandidate{}, false
	}
	st := strings.ToLower(strings.TrimSpace(t.Status))
	if st == "" {
		st = "unknown"
	}
	hasBlockingDissent := false
	if !strings.EqualFold(strings.TrimSpace(t.DissentPolicy), "record") {
		for _, rev := range t.Reviews {
			if rev.Dissent {
				hasBlockingDissent = true
				break
			}
		}
	}
	tier := tierInactiveSubItem
	tags := []string{st}
	iconStatus := st
	switch {
	case st == swarmmodel.TaskStatusRejected ||
		st == "breached" ||
		st == "failed" ||
		st == "failed_safely" ||
		st == "dissent" ||
		st == "specification_defect_reported" ||
		((st == swarmmodel.TaskStatusReported || st == swarmmodel.TaskStatusReviewed) && hasBlockingDissent):
		tier = tierAttentionTask
		tags = append(tags, "attention", "failed", "resume")
		iconStatus = "failed"
	case st == swarmmodel.TaskStatusBlocked ||
		st == swarmmodel.TaskStatusIncomplete ||
		st == swarmmodel.TaskStatusWaitingHold ||
		st == swarmmodel.TaskStatusWaitingGate ||
		st == "hold":
		tier = tierAttentionTask
		tags = append(tags, "attention", "blocked", "resume")
	case st == swarmmodel.TaskStatusUnclaimed ||
		st == swarmmodel.TaskStatusWaitingDeps ||
		st == swarmmodel.TaskStatusWaitingPaths ||
		st == swarmmodel.TaskStatusActive ||
		st == swarmmodel.TaskStatusReported ||
		st == swarmmodel.TaskStatusReviewed ||
		st == "claimed" ||
		st == "leased" ||
		st == "in_progress" ||
		st == "reviewing" ||
		st == "ready":
		if parentActive {
			tier = tierActiveSubItem
			tags = append(tags, "active", "resume")
		}
	case st == swarmmodel.TaskStatusAccepted || st == "completed":
		tags = append(tags, "completed")
	case st == swarmmodel.TaskStatusSkipped ||
		st == swarmmodel.TaskStatusCancelled ||
		st == swarmmodel.TaskStatusSuperseded ||
		st == swarmmodel.TaskStatusBypassed:
		// Omitted / terminal-inactive states keep their exact status tag and idle tier/icon.
	}

	parts := []string{st}
	if t.Assignee != "" {
		parts = append(parts, t.Assignee)
	}
	if t.HoldReason != "" {
		parts = append(parts, t.HoldReason)
	} else if purpose != "" {
		parts = append(parts, purpose)
	}
	if swarmTitle != "" {
		parts = append(parts, swarmTitle)
	}

	ts := t.UpdatedAt
	if ts.IsZero() && t.ReportedAt != nil {
		ts = *t.ReportedAt
	}
	if ts.IsZero() && t.PhaseEnteredAt != nil {
		ts = *t.PhaseEnteredAt
	}
	if ts.IsZero() && t.ClaimedAt != nil {
		ts = *t.ClaimedAt
	}

	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://task/" + swarmID + "/" + sanitizeURISegment(name),
			IconURI:     iconURIForKindState("task", iconStatus),
			Label:       name,
			Description: strings.Join(parts, " · "),
		},
		tier:       tier,
		kind:       "task",
		status:     st,
		tags:       tags,
		swarmID:    swarmID,
		swarmTitle: swarmTitle,
		updatedAt:  ts,
		primaryOrd: ts.UnixNano(),
		extraText:  strings.Join([]string{swarmID, swarmTitle, name, purpose, t.AcceptanceCriteria, t.ReportSummary, t.HoldReason, t.Assignee, t.Scope}, " "),
	}, true
}

func accordToCandidate(swarmID, swarmTitle, mapKey string, ac richAccordAPIItem, parentActive bool) (rankedCandidate, bool) {
	gateID := firstNonEmpty(ac.GateID, ac.AccordID, mapKey)
	purpose := strings.TrimSpace(ac.Purpose)
	// Skip skeleton count-only stubs with only {"phase": "..."}.
	if strings.TrimSpace(ac.GateID) == "" && strings.TrimSpace(ac.AccordID) == "" && purpose == "" {
		return rankedCandidate{}, false
	}
	phase := strings.ToLower(strings.TrimSpace(ac.Phase))
	if phase == "" {
		phase = "unknown"
	}
	tier := tierInactiveSubItem
	tags := []string{phase, "accord"}
	switch nex.AccordPhase(phase) {
	case nex.AccordPhaseOpen, "proposing", "voting", "sealed", "pending":
		tier = tierAttentionAccord
		tags = append(tags, "attention", "open", "active", "resume")
	case nex.AccordPhaseDeadlocked, nex.AccordPhaseExpired, "failed":
		tier = tierAttentionAccord
		tags = append(tags, "attention", "failed", "resume")
	case nex.AccordPhaseDecided, "resolved", "settled", "ratified", "rejected", "cancelled":
		tags = append(tags, "completed")
	}
	if !parentActive && tier == tierAttentionAccord {
		tier = tierActiveSubItem
	}

	parts := []string{phase + " accord"}
	if ac.Domain != "" {
		parts = append(parts, ac.Domain)
	}
	if purpose != "" {
		parts = append(parts, purpose)
	}
	if swarmTitle != "" {
		parts = append(parts, swarmTitle)
	}

	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://accord/" + swarmID + "/" + sanitizeURISegment(gateID),
			IconURI:     iconURIForKindState("accord", phase),
			Label:       firstNonEmpty(purpose, gateID),
			Description: strings.Join(parts, " · "),
		},
		tier:       tier,
		kind:       "accord",
		status:     phase,
		tags:       tags,
		swarmID:    swarmID,
		swarmTitle: swarmTitle,
		updatedAt:  ac.UpdatedAt,
		primaryOrd: ac.UpdatedAt.UnixNano(),
		extraText:  strings.Join([]string{swarmID, swarmTitle, gateID, ac.AccordID, purpose, ac.Domain}, " "),
	}, true
}

func memberToCandidate(swarmID, swarmTitle, mapKey string, m richMemberAPIItem, parentActive bool) (rankedCandidate, bool) {
	name := firstNonEmpty(m.Name, mapKey)
	if strings.TrimSpace(m.Name) == "" && strings.TrimSpace(m.Role) == "" && strings.TrimSpace(m.Agent) == "" {
		return rankedCandidate{}, false
	}
	st := strings.ToLower(strings.TrimSpace(m.State))
	if st == "" {
		st = "unknown"
	}
	tier := tierInactiveSubItem
	tags := []string{st}
	if parentActive && st != "killed" && st != "completed" {
		tier = tierActiveSubItem
		tags = append(tags, "active")
	}
	parts := []string{}
	if m.Role != "" {
		parts = append(parts, m.Role)
	}
	parts = append(parts, st)
	if model := firstNonEmpty(m.ModelLabel, m.ModelEnum); model != "" {
		parts = append(parts, model)
	}
	if m.ComlinkPeer != "" {
		parts = append(parts, "@"+m.ComlinkPeer)
	}
	if swarmTitle != "" {
		parts = append(parts, swarmTitle)
	}
	cleanName := strings.TrimPrefix(name, "@")
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://member/" + swarmID + "/" + sanitizeURISegment(cleanName),
			IconURI:     iconURIForKindState("member", st),
			Label:       name,
			Description: strings.Join(parts, " · "),
		},
		tier:       tier,
		kind:       "member",
		status:     st,
		tags:       tags,
		swarmID:    swarmID,
		swarmTitle: swarmTitle,
		updatedAt:  m.UpdatedAt,
		primaryOrd: m.UpdatedAt.UnixNano(),
		extraText:  strings.Join([]string{swarmID, swarmTitle, name, m.Role, m.Agent, m.ModelLabel, m.ModelEnum, m.ComlinkPeer}, " "),
	}, true
}

func blackboardToCandidate(swarmID, swarmTitle string, bb richBlackboardAPIItem, parentActive bool) (rankedCandidate, bool) {
	id := firstNonEmpty(bb.ID, strconv.FormatUint(bb.Seq, 10))
	if id == "" || (strings.TrimSpace(bb.Title) == "" && strings.TrimSpace(bb.Body) == "") {
		return rankedCandidate{}, false
	}
	kind := strings.ToLower(strings.TrimSpace(bb.Kind))
	status := strings.ToLower(strings.TrimSpace(bb.Status))
	tier := tierInactiveSubItem
	if parentActive && status != "superseded" && status != "resolved" {
		tier = tierActiveSubItem
		if kind == "hazard" && status == "open" {
			tier = tierAttentionTask
		}
	}
	tags := []string{"blackboard"}
	if kind != "" {
		tags = append(tags, kind)
	}
	if status != "" {
		tags = append(tags, status)
	}
	parts := []string{}
	if kind != "" {
		parts = append(parts, kind)
	}
	if bb.Domain != "" {
		parts = append(parts, bb.Domain)
	}
	if bb.Author != "" {
		parts = append(parts, bb.Author)
	}
	if bb.Body != "" {
		parts = append(parts, bb.Body)
	}
	tone := firstNonEmpty(kind, status)
	if kind == "hazard" && (status == "" || status == "open") {
		tone = "attention"
		tags = append(tags, "attention")
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         "nectere://blackboard/" + swarmID + "/" + sanitizeURISegment(id),
			IconURI:     iconURIForKindState("blackboard", tone),
			Label:       firstNonEmpty(bb.Title, id),
			Description: strings.Join(parts, " · "),
		},
		tier:       tier,
		kind:       "blackboard",
		status:     firstNonEmpty(status, kind),
		tags:       tags,
		swarmID:    swarmID,
		swarmTitle: swarmTitle,
		updatedAt:  bb.CreatedAt,
		primaryOrd: int64(bb.Seq),
		extraText:  strings.Join([]string{swarmID, swarmTitle, id, bb.Kind, bb.Domain, bb.Title, bb.Body, bb.Author}, " "),
	}, true
}

func artifactSlotCandidate(swarmID, swarmTitle, taskName, slot string, ref richArtifactAPIItem) (rankedCandidate, bool) {
	digest := firstNonEmpty(ref.Digest, ref.SHA256)
	if digest == "" && ref.Path == "" {
		return rankedCandidate{}, false
	}
	uri := "nectere://artifact/" + swarmID + "/" + sanitizeURISegment(taskName)
	if slot != "" && slot != "output" {
		uri += "/" + sanitizeURISegment(slot)
	}
	parts := []string{"artifact"}
	if slot != "" {
		parts = append(parts, slot)
	}
	if ref.MediaType != "" {
		parts = append(parts, ref.MediaType)
	}
	if digest != "" {
		parts = append(parts, shortStr(digest, 12))
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         uri,
			IconURI:     iconURIForKindState("artifact", "completed"),
			Label:       fmt.Sprintf("%s (%s)", taskName, firstNonEmpty(slot, "output")),
			Description: strings.Join(parts, " · "),
		},
		tier:       tierInactiveSubItem,
		kind:       "artifact",
		status:     "completed",
		tags:       []string{"artifact", "completed"},
		swarmID:    swarmID,
		swarmTitle: swarmTitle,
		extraText:  strings.Join([]string{swarmID, swarmTitle, taskName, slot, digest, ref.Path, ref.MediaType}, " "),
	}, true
}

func sortedArtifactSlots(artifacts map[string]richArtifactAPIItem) []string {
	slots := make([]string, 0, len(artifacts))
	for slot := range artifacts {
		slots = append(slots, slot)
	}
	sort.Slice(slots, func(i, j int) bool {
		a, b := slots[i], slots[j]
		aDef := a == "output" || a == ""
		bDef := b == "output" || b == ""
		if aDef != bDef {
			return aDef
		}
		return a < b
	})
	return slots
}

func artifactToCandidates(swarmID, swarmTitle, taskKey string, t richTaskAPIItem) []rankedCandidate {
	taskName := firstNonEmpty(t.Name, taskKey)
	if taskName == "" {
		return nil
	}
	var out []rankedCandidate
	for _, slot := range sortedArtifactSlots(t.Artifacts) {
		if c, ok := artifactSlotCandidate(swarmID, swarmTitle, taskName, slot, t.Artifacts[slot]); ok {
			out = append(out, c)
		}
	}
	if len(out) == 0 && strings.TrimSpace(t.ReportHash) != "" {
		out = append(out, rankedCandidate{
			item: CandidateItem{
				URI:         "nectere://artifact/" + swarmID + "/" + sanitizeURISegment(taskName),
				IconURI:     iconURIForKindState("artifact", "completed"),
				Label:       fmt.Sprintf("%s report", taskName),
				Description: strings.Join([]string{"artifact", shortStr(t.ReportHash, 12), t.ReportSummary}, " · "),
			},
			tier:       tierInactiveSubItem,
			kind:       "artifact",
			status:     "completed",
			tags:       []string{"artifact", "completed"},
			swarmID:    swarmID,
			swarmTitle: swarmTitle,
			extraText:  strings.Join([]string{swarmID, swarmTitle, taskName, t.ReportHash, t.ReportSummary}, " "),
		})
	}
	return out
}

func extractSwarmSubCandidates(sw richSwarmAPIItem) []rankedCandidate {
	parentActive := strings.EqualFold(strings.TrimSpace(sw.Status), "active")
	swarmTitle := firstNonEmpty(sw.Title, sw.SwarmID)
	var out []rankedCandidate

	for k, ac := range sw.Accords {
		if c, ok := accordToCandidate(sw.SwarmID, swarmTitle, k, ac, parentActive); ok {
			out = append(out, c)
		}
	}
	for k, t := range sw.Tasks {
		if c, ok := taskToCandidate(sw.SwarmID, swarmTitle, k, t, parentActive); ok {
			out = append(out, c)
		}
		out = append(out, artifactToCandidates(sw.SwarmID, swarmTitle, k, t)...)
	}
	for k, m := range sw.Members {
		if c, ok := memberToCandidate(sw.SwarmID, swarmTitle, k, m, parentActive); ok {
			out = append(out, c)
		}
	}
	seenBB := make(map[string]struct{})
	for _, bb := range append(append([]richBlackboardAPIItem{}, sw.Blackboard...), sw.SeededBlackboard...) {
		key := firstNonEmpty(bb.ID, strconv.FormatUint(bb.Seq, 10))
		if _, dup := seenBB[key]; dup {
			continue
		}
		seenBB[key] = struct{}{}
		if c, ok := blackboardToCandidate(sw.SwarmID, swarmTitle, bb, parentActive); ok {
			out = append(out, c)
		}
	}
	return out
}

// --- Structured Query DSL Parser & Ranker ---

type parsedSearchQuery struct {
	types          []string
	statuses       []string
	swarms         []string
	negTypes       []string
	negStatuses    []string
	negSwarms      []string
	phrases        []string
	terms          []string
	negPhrases     []string
	negTerms       []string
	resumeShortcut bool
}

func splitQueryParts(raw string) []string {
	var parts []string
	var cur strings.Builder
	inQuote := false
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch == '"' {
			inQuote = !inQuote
			cur.WriteByte(ch)
			continue
		}
		if !inQuote && (ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r') {
			if cur.Len() > 0 {
				parts = append(parts, cur.String())
				cur.Reset()
			}
			continue
		}
		cur.WriteByte(ch)
	}
	if cur.Len() > 0 {
		parts = append(parts, cur.String())
	}
	return parts
}

func unquoteQueryVal(s string) (val string, wasQuoted bool) {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ToLower(strings.TrimSpace(s[1 : len(s)-1])), true
	}
	return strings.ToLower(strings.TrimSpace(s)), false
}

func parseSearchDSL(raw string) parsedSearchQuery {
	var q parsedSearchQuery
	parts := splitQueryParts(strings.TrimSpace(raw))
	for _, tok := range parts {
		neg := false
		if strings.HasPrefix(tok, "-") && len(tok) > 1 {
			neg = true
			tok = tok[1:]
		}
		if colon := strings.IndexByte(tok, ':'); colon > 0 {
			prefix := strings.ToLower(tok[:colon])
			valRaw := tok[colon+1:]
			val, _ := unquoteQueryVal(valRaw)
			if val != "" {
				switch prefix {
				case "type", "kind":
					for _, seg := range strings.Split(val, ",") {
						if k := canonicalKindAlias(seg); k != "" {
							if neg {
								q.negTypes = append(q.negTypes, k)
							} else {
								q.types = append(q.types, k)
							}
						}
					}
					continue
				case "is", "status":
					for _, seg := range strings.Split(val, ",") {
						if st := strings.TrimSpace(seg); st != "" {
							if neg {
								q.negStatuses = append(q.negStatuses, st)
							} else {
								q.statuses = append(q.statuses, st)
							}
						}
					}
					continue
				case "swarm":
					if neg {
						q.negSwarms = append(q.negSwarms, val)
					} else {
						q.swarms = append(q.swarms, val)
					}
					continue
				}
			}
		}

		val, quoted := unquoteQueryVal(tok)
		if val == "" {
			continue
		}
		if neg {
			if quoted {
				q.negPhrases = append(q.negPhrases, val)
			} else {
				q.negTerms = append(q.negTerms, val)
			}
			continue
		}
		if quoted {
			q.phrases = append(q.phrases, val)
		} else {
			q.terms = append(q.terms, val)
		}
	}
	if len(q.terms) == 1 && q.terms[0] == "resume" && len(q.phrases) == 0 && len(q.types) == 0 && len(q.statuses) == 0 {
		q.resumeShortcut = true
	}
	return q
}

func (c rankedCandidate) effectiveKind() string {
	if c.kind != "" {
		return c.kind
	}
	if u, err := url.Parse(c.item.URI); err == nil && strings.EqualFold(u.Scheme, "nectere") {
		return canonicalKindAlias(u.Host)
	}
	return ""
}

func (c rankedCandidate) hasStatusOrTag(want string) bool {
	want = strings.ToLower(strings.TrimSpace(want))
	if want == "" {
		return false
	}
	if strings.EqualFold(c.status, want) {
		return true
	}
	for _, t := range c.tags {
		if strings.EqualFold(t, want) {
			return true
		}
	}
	return false
}

func (c rankedCandidate) haystackLower() string {
	return strings.ToLower(c.item.Label + "\n" + c.item.URI + "\n" + c.item.Description + "\n" + c.extraText)
}

func matchAndScoreCandidate(c rankedCandidate, q parsedSearchQuery, scopeSet map[string]bool) (matched bool, score int) {
	kind := c.effectiveKind()
	if len(scopeSet) > 0 && !scopeSet[kind] {
		return false, 0
	}
	if len(q.types) > 0 {
		ok := false
		for _, want := range q.types {
			if kind == want {
				ok = true
				break
			}
		}
		if !ok {
			return false, 0
		}
	}
	for _, nt := range q.negTypes {
		if kind == nt {
			return false, 0
		}
	}
	if len(q.statuses) > 0 {
		ok := false
		for _, st := range q.statuses {
			if c.hasStatusOrTag(st) {
				ok = true
				break
			}
		}
		if !ok {
			return false, 0
		}
	}
	for _, ns := range q.negStatuses {
		if c.hasStatusOrTag(ns) {
			return false, 0
		}
	}
	if len(q.swarms) > 0 {
		swHay := strings.ToLower(c.swarmID + " " + c.swarmTitle + " " + c.item.URI)
		ok := false
		for _, sw := range q.swarms {
			if strings.Contains(swHay, sw) {
				ok = true
				break
			}
		}
		if !ok {
			return false, 0
		}
	}
	for _, nsw := range q.negSwarms {
		swHay := strings.ToLower(c.swarmID + " " + c.swarmTitle + " " + c.item.URI)
		if strings.Contains(swHay, nsw) {
			return false, 0
		}
	}

	hay := c.haystackLower()
	for _, np := range q.negPhrases {
		if strings.Contains(hay, np) {
			return false, 0
		}
	}
	for _, nt := range q.negTerms {
		if strings.Contains(hay, nt) {
			return false, 0
		}
	}

	if q.resumeShortcut {
		if c.hasStatusOrTag("resume") || c.hasStatusOrTag("attention") || c.hasStatusOrTag("paused") || strings.Contains(hay, "resume") {
			sc := 100
			if strings.Contains(hay, "resume") {
				sc += 200
			}
			sc += max(0, 80-c.tier)
			return true, sc
		}
		return false, 0
	}

	labelLow := strings.ToLower(c.item.Label)
	uriLow := strings.ToLower(c.item.URI)
	descLow := strings.ToLower(c.item.Description)
	extraLow := strings.ToLower(c.extraText)

	for _, ph := range q.phrases {
		if !strings.Contains(hay, ph) {
			return false, 0
		}
		if strings.Contains(labelLow, ph) {
			score += 400
		} else if strings.Contains(descLow, ph) || strings.Contains(uriLow, ph) {
			score += 150
		} else {
			score += 60
		}
	}

	for _, term := range q.terms {
		if !strings.Contains(hay, term) {
			return false, 0
		}
		switch {
		case labelLow == term || strings.HasSuffix(uriLow, "/"+term):
			score += 1000
		case strings.HasPrefix(labelLow, term):
			score += 500
		case strings.Contains(labelLow, term):
			score += 250
		case strings.Contains(uriLow, term):
			score += 150
		case strings.Contains(descLow, term):
			score += 100
		case strings.Contains(extraLow, term):
			score += 40
		}
	}

	if len(q.terms) > 0 || len(q.phrases) > 0 {
		if c.tier <= tierActiveSwarm {
			score += 50
		} else if c.tier <= tierOnlinePeer {
			score += 25
		}
	}
	return true, score
}

// --- Universal Search Orchestration ---

func (s *contextProviderServer) fetchHealthState(ctx context.Context) (fedConfigured *bool, status int, err error) {
	var payload struct {
		Status               string `json:"status"`
		FederationConfigured *bool  `json:"federation_configured,omitempty"`
	}
	status, err = s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/health", nil, &payload)
	if err != nil {
		return nil, status, err
	}
	return payload.FederationConfigured, status, nil
}

func (s *contextProviderServer) isFederationDisabled(ctx context.Context) (bool, int, error) {
	s.epMu.RLock()
	cached := s.federationDisabled
	hasKnown := s.hasFederationFlag
	s.epMu.RUnlock()
	if hasKnown {
		return cached, http.StatusOK, nil
	}
	fed, status, err := s.fetchHealthState(ctx)
	if err != nil {
		return false, status, err
	}
	if fed != nil {
		disabled := !*fed
		s.epMu.Lock()
		s.federationDisabled = disabled
		s.hasFederationFlag = true
		s.epMu.Unlock()
		return disabled, http.StatusOK, nil
	}
	return false, http.StatusOK, nil
}

func (s *contextProviderServer) handleUniversalSearch(ctx context.Context, req SearchRequest) SearchResponse {
	searchCtx, cancel := context.WithTimeout(ctx, s.cfg.searchTimeout)
	defer cancel()

	var all []rankedCandidate
	var unauthErr error
	usedIndex := false

	var idxResp contextIndexResponse
	ep, idxStatus, idxErr := s.sidecarDecodeJSONWithEndpoint(searchCtx, http.MethodGet, "/api/context/index", nil, &idxResp)
	if ep.baseURL == "" && idxErr != nil {
		return SearchResponse{
			Ok:           false,
			ErrorMessage: sidecarNotRunningMsg,
			FailureKind:  contextFailureKindUnavailable,
			UserHelp:     sidecarUserHelp,
		}
	}
	if isHTTPAuthStatus(idxStatus) {
		return unauthenticatedSearchResponse(idxErr.Error())
	}
	if idxErr == nil {
		usedIndex = true
		if idxResp.FederationConfigured != nil {
			s.epMu.Lock()
			s.federationDisabled = !*idxResp.FederationConfigured
			s.hasFederationFlag = true
			s.epMu.Unlock()
		}
		all = append(all, s.candidatesFromIndex(searchCtx, idxResp)...)
	}

	if !usedIndex {
		var fbErr error
		all, fbErr = s.fetchLegacyUniversalCandidates(searchCtx)
		if errors.Is(fbErr, errHTTPUnauth) {
			unauthErr = fbErr
		} else if fbErr != nil {
			return SearchResponse{
				Ok:           false,
				ErrorMessage: fmt.Sprintf("%s: %v", sidecarNotReachableMsg, fbErr),
				FailureKind:  contextFailureKindUnavailable,
				UserHelp:     sidecarUserHelp,
			}
		}
	}
	if unauthErr != nil {
		return unauthenticatedSearchResponse(unauthErr.Error())
	}

	return s.filterSortPaginateCandidates(req, all)
}

func (s *contextProviderServer) candidatesFromIndex(ctx context.Context, idx contextIndexResponse) []rankedCandidate {
	var out []rankedCandidate
	needPeers := len(idx.Peers) == 0 && (idx.FederationConfigured == nil || *idx.FederationConfigured)
	if len(s.cfg.scopeSet) > 0 && !s.cfg.scopeSet["peer"] {
		needPeers = false
	}

	var peerCands []rankedCandidate
	var wg sync.WaitGroup
	if needPeers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if peers, err := s.fetchPeerCandidates(ctx); err == nil {
				peerCands = peers
			}
		}()
	}

	for _, sw := range idx.Swarms {
		if strings.TrimSpace(sw.SwarmID) == "" {
			continue
		}
		out = append(out, sw.toSwarmCandidate())
		out = append(out, extractSwarmSubCandidates(sw)...)
	}
	for _, p := range idx.Peers {
		cand := p.toCandidate()
		cand.kind = "peer"
		cand.status = strings.ToLower(strings.TrimSpace(p.State))
		if p.isOnline() {
			cand.tier = tierOnlinePeer
			cand.tags = []string{"online"}
			cand.item.IconURI = iconURIForKindState("peer", "online")
		} else {
			cand.tier = tierOfflinePeer
			cand.tags = []string{"offline"}
			cand.item.IconURI = iconURIForKindState("peer", "offline")
		}
		out = append(out, cand)
	}
	for _, p := range idx.Pipelines {
		if strings.TrimSpace(p.ID) == "" && strings.TrimSpace(p.Name) == "" {
			continue
		}
		out = append(out, decorateDAGCandidate(p))
	}
	for _, r := range idx.Runs {
		if strings.TrimSpace(r.RunID) == "" {
			continue
		}
		out = append(out, r.toCandidate())
	}
	out = append(out, deduplicateWorkspaceCandidates(idx.Workspaces)...)
	for _, wt := range idx.Worktrees {
		out = append(out, wt.toCandidate())
	}
	for _, ag := range idx.Agents {
		if strings.TrimSpace(ag.Name) == "" {
			continue
		}
		out = append(out, ag.toCandidate())
	}

	if needPeers {
		wg.Wait()
		for _, c := range peerCands {
			out = append(out, decoratePeerCandidate(c))
		}
	}
	return out
}

func decoratePeerCandidate(c rankedCandidate) rankedCandidate {
	c.kind = "peer"
	if c.tier == 1 {
		c.tier = tierOnlinePeer
		c.status = "online"
		c.tags = []string{"online"}
		c.item.IconURI = iconURIForKindState("peer", "online")
	} else {
		c.tier = tierOfflinePeer
		c.status = "offline"
		c.tags = []string{"offline"}
		c.item.IconURI = iconURIForKindState("peer", "offline")
	}
	return c
}

func decorateDAGCandidate(p pipelineAPIItem) rankedCandidate {
	c := p.toCandidate()
	c.tier = tierDAG
	c.kind = "dag"
	st := "active"
	if p.ParseError != "" {
		st = "parse_error"
		c.tags = []string{"error", "attention"}
	} else if strings.EqualFold(p.Source, "user") {
		st = "user"
	}
	c.status = st
	c.item.IconURI = iconURIForKindState("dag", st)
	return c
}

func deduplicateWorkspaceCandidates(workspaces []workspaceAPIItem) []rankedCandidate {
	out := make([]rankedCandidate, 0, len(workspaces))
	seenURIs := make(map[string]int, len(workspaces))
	for _, w := range workspaces {
		if strings.TrimSpace(w.WSKey) == "" && strings.TrimSpace(w.RepoFingerprint) == "" {
			continue
		}
		cand := w.toCandidate()
		cand.tier = tierWorkspace
		cand.kind = "workspace"
		st := "active"
		if len(w.DirtyFiles) > 0 {
			st = "dirty"
			cand.tags = append(cand.tags, "dirty")
		}
		if len(w.Swarms) > 0 {
			cand.tags = append(cand.tags, "active", "resume")
		}
		cand.status = st
		cand.item.IconURI = iconURIForKindState("workspace", st)
		if seenURIs[cand.item.URI] > 0 {
			if fp := sanitizeURISegment(shortStr(w.RepoFingerprint, 8)); fp != "" {
				cand.item.URI += "-" + fp
			} else {
				cand.item.URI += "-" + strconv.Itoa(seenURIs[cand.item.URI]+1)
			}
		}
		seenURIs[cand.item.URI]++
		out = append(out, cand)
	}
	return out
}

func (s *contextProviderServer) fetchLegacyUniversalCandidates(ctx context.Context) ([]rankedCandidate, error) {
	// Pre-check /api/health to gate /api/mcp/call when federation_configured == false.
	fed, healthStatus, healthErr := s.fetchHealthState(ctx)
	if isHTTPAuthStatus(healthStatus) {
		return nil, fmt.Errorf("%w: %v", errHTTPUnauth, healthErr)
	}
	skipPeers := fed != nil && !*fed
	if fed != nil {
		s.epMu.Lock()
		s.federationDisabled = skipPeers
		s.hasFederationFlag = true
		s.epMu.Unlock()
	}

	type fetchResult struct {
		items   []rankedCandidate
		err     error
		fatal   bool
		skipped bool
	}

	var rawSwarms []richSwarmAPIItem
	results := make([]fetchResult, 7)
	var wg sync.WaitGroup
	wg.Add(7)

	go func() {
		defer wg.Done()
		var resp struct {
			Swarms []richSwarmAPIItem `json:"swarms"`
		}
		st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/swarms", nil, &resp)
		if isHTTPAuthStatus(st) {
			results[0] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
			return
		}
		if err != nil {
			results[0] = fetchResult{err: err, fatal: true}
			return
		}
		rawSwarms = resp.Swarms
		items := make([]rankedCandidate, 0, len(resp.Swarms))
		for _, sw := range resp.Swarms {
			if strings.TrimSpace(sw.SwarmID) == "" {
				continue
			}
			items = append(items, sw.toSwarmCandidate())
		}
		results[0] = fetchResult{items: items}
	}()

	go func() {
		defer wg.Done()
		if skipPeers {
			results[1] = fetchResult{skipped: true}
			return
		}
		peers, err := s.fetchPeerCandidates(ctx)
		if err != nil {
			if strings.Contains(err.Error(), "HTTP 401") || strings.Contains(err.Error(), "HTTP 403") {
				results[1] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
				return
			}
			results[1] = fetchResult{err: err, fatal: true}
			return
		}
		items := make([]rankedCandidate, 0, len(peers))
		for _, p := range peers {
			items = append(items, decoratePeerCandidate(p))
		}
		results[1] = fetchResult{items: items}
	}()

	go func() {
		defer wg.Done()
		var resp struct {
			Pipelines []pipelineAPIItem `json:"pipelines"`
		}
		st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/pipelines", nil, &resp)
		if isHTTPAuthStatus(st) {
			results[2] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
			return
		}
		if err != nil {
			results[2] = fetchResult{err: err, fatal: true}
			return
		}
		items := make([]rankedCandidate, 0, len(resp.Pipelines))
		for _, p := range resp.Pipelines {
			if strings.TrimSpace(p.ID) == "" && strings.TrimSpace(p.Name) == "" {
				continue
			}
			items = append(items, decorateDAGCandidate(p))
		}
		results[2] = fetchResult{items: items}
	}()

	go func() {
		defer wg.Done()
		var resp struct {
			Workspaces []workspaceAPIItem `json:"workspaces"`
		}
		st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/workspaces", nil, &resp)
		if isHTTPAuthStatus(st) {
			results[3] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
			return
		}
		if err != nil {
			results[3] = fetchResult{err: err, fatal: true}
			return
		}
		results[3] = fetchResult{items: deduplicateWorkspaceCandidates(resp.Workspaces)}
	}()

	go func() {
		defer wg.Done()
		var resp struct {
			Runs []runSummaryAPIItem `json:"runs"`
		}
		st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/runs", nil, &resp)
		if isHTTPAuthStatus(st) {
			results[4] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
			return
		}
		if err != nil {
			results[4] = fetchResult{err: err}
			return
		}
		items := make([]rankedCandidate, 0, len(resp.Runs))
		for _, r := range resp.Runs {
			if strings.TrimSpace(r.RunID) == "" {
				continue
			}
			items = append(items, r.toCandidate())
		}
		results[4] = fetchResult{items: items}
	}()

	go func() {
		defer wg.Done()
		var resp struct {
			Worktrees []worktreeAPIItem `json:"worktrees"`
		}
		st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/worktrees", nil, &resp)
		if isHTTPAuthStatus(st) {
			results[5] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
			return
		}
		if err != nil {
			results[5] = fetchResult{err: err}
			return
		}
		items := make([]rankedCandidate, 0, len(resp.Worktrees))
		for _, wt := range resp.Worktrees {
			items = append(items, wt.toCandidate())
		}
		results[5] = fetchResult{items: items}
	}()

	go func() {
		defer wg.Done()
		var resp struct {
			Agents []agentAPIItem `json:"agents"`
		}
		st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/agents", nil, &resp)
		if isHTTPAuthStatus(st) {
			results[6] = fetchResult{err: fmt.Errorf("%w: %v", errHTTPUnauth, err), fatal: true}
			return
		}
		if err != nil {
			results[6] = fetchResult{err: err}
			return
		}
		items := make([]rankedCandidate, 0, len(resp.Agents))
		for _, ag := range resp.Agents {
			if strings.TrimSpace(ag.Name) == "" {
				continue
			}
			items = append(items, ag.toCandidate())
		}
		results[6] = fetchResult{items: items}
	}()

	wg.Wait()

	successes := 0
	var firstErr error
	var all []rankedCandidate
	for _, r := range results {
		if errors.Is(r.err, errHTTPUnauth) {
			return nil, r.err
		}
		if r.skipped {
			continue
		}
		if r.err == nil {
			successes++
			all = append(all, r.items...)
		} else if r.fatal || firstErr == nil {
			if firstErr == nil || r.fatal {
				firstErr = r.err
			}
		}
	}

	if successes == 0 {
		if firstErr == nil {
			firstErr = errors.New("no endpoints succeeded")
		}
		return nil, firstErr
	}

	// Hydrate sub-items (tasks, accords, members, blackboard, artifacts) for top-3 active swarms.
	if len(rawSwarms) > 0 {
		all = append(all, s.hydrateTopActiveSwarms(ctx, rawSwarms)...)
	}

	return all, nil
}

func (s *contextProviderServer) hydrateTopActiveSwarms(ctx context.Context, rawSwarms []richSwarmAPIItem) []rankedCandidate {
	active := make([]richSwarmAPIItem, 0, len(rawSwarms))
	for _, sw := range rawSwarms {
		if strings.EqualFold(strings.TrimSpace(sw.Status), "active") && strings.TrimSpace(sw.SwarmID) != "" {
			active = append(active, sw)
		}
	}
	if len(active) == 0 {
		return nil
	}
	sort.SliceStable(active, func(i, j int) bool {
		return active[i].UpdatedAt.After(active[j].UpdatedAt)
	})
	if len(active) > maxHydratedSwarms {
		active = active[:maxHydratedSwarms]
	}

	subLists := make([][]rankedCandidate, len(active))
	var wg sync.WaitGroup
	for i, sw := range active {
		wg.Add(1)
		go func(idx int, baseSw richSwarmAPIItem) {
			defer wg.Done()
			var cands []rankedCandidate
			detail, ok, _ := s.fetchSwarmDetail(ctx, baseSw.SwarmID)
			if ok {
				cands = append(cands, extractSwarmSubCandidates(detail)...)
			} else {
				cands = append(cands, extractSwarmSubCandidates(baseSw)...)
			}
			var bbResp struct {
				Entries []richBlackboardAPIItem `json:"entries"`
			}
			if _, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(baseSw.SwarmID)+"/blackboard", nil, &bbResp); err == nil && len(bbResp.Entries) > 0 {
				swarmTitle := firstNonEmpty(detail.Title, baseSw.Title, baseSw.SwarmID)
				for _, bb := range bbResp.Entries {
					if c, ok := blackboardToCandidate(baseSw.SwarmID, swarmTitle, bb, true); ok {
						cands = append(cands, c)
					}
				}
			}
			subLists[idx] = cands
		}(i, sw)
	}
	wg.Wait()

	var out []rankedCandidate
	seen := make(map[string]struct{})
	for _, list := range subLists {
		for _, c := range list {
			if _, dup := seen[c.item.URI]; dup {
				continue
			}
			seen[c.item.URI] = struct{}{}
			out = append(out, c)
		}
	}
	return out
}

func decodeWrappedOrTop[T any](raw json.RawMessage, field string, valid func(T) bool) (T, bool) {
	var zero T
	if len(raw) == 0 {
		return zero, false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err == nil {
		if sub, ok := m[field]; ok && len(sub) > 0 && string(sub) != "null" {
			var v T
			if err := json.Unmarshal(sub, &v); err == nil && valid(v) {
				return v, true
			}
		}
	}
	var top T
	if err := json.Unmarshal(raw, &top); err == nil && valid(top) {
		return top, true
	}
	return zero, false
}

func (s *contextProviderServer) fetchSwarmDetail(ctx context.Context, swarmID string) (richSwarmAPIItem, bool, int) {
	path := "/api/swarms/" + url.PathEscape(swarmID)
	var dec json.RawMessage
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, path, nil, &dec)
	if err != nil {
		return richSwarmAPIItem{}, false, st
	}
	sw, ok := decodeWrappedOrTop(dec, "swarm", func(v richSwarmAPIItem) bool {
		return strings.TrimSpace(v.SwarmID) != ""
	})
	return sw, ok, st
}

func (s *contextProviderServer) filterSortPaginateCandidates(req SearchRequest, all []rankedCandidate) SearchResponse {
	parsedQ := parseSearchDSL(req.Query)
	hasTextQuery := len(parsedQ.terms) > 0 || len(parsedQ.phrases) > 0

	filtered := make([]rankedCandidate, 0, len(all))
	seenURIs := make(map[string]struct{}, len(all))
	for _, cand := range all {
		origLabel := collapseSpaces(cand.item.Label)
		origDesc := collapseSpaces(cand.item.Description)
		sanitized, ok := sanitizeCandidateItem(cand.item)
		if !ok {
			continue
		}
		if _, dup := seenURIs[sanitized.URI]; dup {
			continue
		}
		if origLabel != sanitized.Label || origDesc != sanitized.Description {
			cand.extraText = strings.TrimSpace(origLabel + " " + origDesc + " " + cand.extraText)
		}
		cand.item = sanitized
		if cand.item.IconURI == "" {
			cand.item.IconURI = iconURIForKindState(cand.effectiveKind(), cand.status)
		}
		okMatch, score := matchAndScoreCandidate(cand, parsedQ, s.cfg.scopeSet)
		if !okMatch {
			continue
		}
		cand.score = score
		seenURIs[sanitized.URI] = struct{}{}
		filtered = append(filtered, cand)
	}

	sort.SliceStable(filtered, func(i, j int) bool {
		a, b := filtered[i], filtered[j]
		if hasTextQuery && a.score != b.score {
			return a.score > b.score
		}
		if a.tier != b.tier {
			return a.tier < b.tier
		}
		if a.tier == tierActiveSwarm || a.tier == tierRecentSwarm || a.kind == "context" {
			if !a.updatedAt.Equal(b.updatedAt) {
				return a.updatedAt.After(b.updatedAt)
			}
		}
		if a.primaryOrd != b.primaryOrd {
			return a.primaryOrd > b.primaryOrd
		}
		la := strings.ToLower(a.item.Label)
		lb := strings.ToLower(b.item.Label)
		if la != lb {
			return la < lb
		}
		return a.item.URI < b.item.URI
	})

	offset := 0
	if pt := strings.TrimSpace(req.effectivePageToken()); pt != "" {
		if n, err := strconv.Atoi(pt); err == nil && n > 0 {
			offset = n
		}
	}
	if offset > len(filtered) {
		offset = len(filtered)
	}
	end := offset + defaultContextSearchCap
	nextToken := ""
	if end < len(filtered) {
		nextToken = strconv.Itoa(end)
	} else {
		end = len(filtered)
	}

	items := make([]CandidateItem, 0, end-offset)
	for _, c := range filtered[offset:end] {
		items = append(items, c.item)
	}
	return SearchResponse{
		Ok:              true,
		Items:           items,
		CacheTtlSeconds: defaultContextCacheTTL,
		NextPageToken:   nextToken,
	}
}

// --- Plan Mode (@nplan) ---

type contextPlanDraft struct {
	ID                string               `json:"id"`
	URI               string               `json:"uri"`
	Variant           string               `json:"variant"`
	Title             string               `json:"title"`
	Goal              string               `json:"goal"`
	Constraints       string               `json:"constraints,omitempty"`
	Tasks             []cogitamus.PlanTask `json:"tasks"`
	CreatedAt         time.Time            `json:"created_at"`
	GenerationMs      float64              `json:"generation_ms"`
	TaskCount         int                  `json:"task_count"`
	ParallelTracks    int                  `json:"parallel_tracks"`
	VerificationTasks int                  `json:"verification_tasks"`
}

type localPlanDraftCache struct {
	mu      sync.Mutex
	byID    map[string]contextPlanDraft
	order   []string
	maxSize int
	ttl     time.Duration
}

func newLocalPlanDraftCache() *localPlanDraftCache {
	return &localPlanDraftCache{
		byID:    make(map[string]contextPlanDraft),
		maxSize: localPlanDraftCap,
		ttl:     localPlanDraftTTL,
	}
}

func (c *localPlanDraftCache) removeOrderLocked(id string) {
	dst := c.order[:0]
	for _, existing := range c.order {
		if existing != id {
			dst = append(dst, existing)
		}
	}
	for i := len(dst); i < len(c.order); i++ {
		c.order[i] = ""
	}
	c.order = dst
}

func (c *localPlanDraftCache) pruneExpiredLocked(now time.Time) {
	dst := c.order[:0]
	seen := make(map[string]struct{}, len(c.order))
	for _, id := range c.order {
		if _, dup := seen[id]; dup {
			continue
		}
		d, ok := c.byID[id]
		if !ok {
			continue
		}
		if !d.CreatedAt.IsZero() && now.Sub(d.CreatedAt) > c.ttl {
			delete(c.byID, id)
			continue
		}
		seen[id] = struct{}{}
		dst = append(dst, id)
	}
	for i := len(dst); i < len(c.order); i++ {
		c.order[i] = ""
	}
	c.order = dst
}

func (c *localPlanDraftCache) put(draft contextPlanDraft) {
	if c == nil || strings.TrimSpace(draft.ID) == "" {
		return
	}
	now := time.Now().UTC()
	if draft.CreatedAt.IsZero() {
		draft.CreatedAt = now
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	if _, exists := c.byID[draft.ID]; exists {
		c.removeOrderLocked(draft.ID)
	} else {
		for len(c.order) >= c.maxSize && len(c.order) > 0 {
			evict := c.order[0]
			c.order = c.order[1:]
			delete(c.byID, evict)
		}
	}
	c.order = append(c.order, draft.ID)
	c.byID[draft.ID] = draft
}

func (c *localPlanDraftCache) get(id string) (contextPlanDraft, bool) {
	if c == nil {
		return contextPlanDraft{}, false
	}
	now := time.Now().UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.byID[id]
	if !ok {
		return contextPlanDraft{}, false
	}
	if !d.CreatedAt.IsZero() && now.Sub(d.CreatedAt) > c.ttl {
		delete(c.byID, id)
		c.removeOrderLocked(id)
		return contextPlanDraft{}, false
	}
	return d, true
}

func (c *localPlanDraftCache) listFresh() []contextPlanDraft {
	if c == nil {
		return nil
	}
	now := time.Now().UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	out := make([]contextPlanDraft, 0, len(c.order))
	for i := len(c.order) - 1; i >= 0; i-- {
		if d, ok := c.byID[c.order[i]]; ok {
			out = append(out, d)
		}
	}
	return out
}

func parsePlanQuery(raw string) (goal, constraints string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ""
	}
	low := strings.ToLower(trimmed)
	if idx := strings.Index(low, "constraints:"); idx >= 0 {
		before := strings.TrimSpace(strings.TrimRight(trimmed[:idx], " |"))
		after := strings.TrimSpace(trimmed[idx+len("constraints:"):])
		var cVal, rem string
		if strings.HasPrefix(after, `"`) && len(after) > 1 {
			if end := strings.IndexByte(after[1:], '"'); end >= 0 {
				cVal = strings.TrimSpace(after[1 : 1+end])
				rem = strings.TrimSpace(strings.TrimLeft(after[2+end:], " |"))
			}
		}
		if cVal == "" && before == "" {
			// Leading constraints without quotes, take until "|", else whole string.
			if bar := strings.IndexByte(after, '|'); bar >= 0 {
				cVal = strings.TrimSpace(after[:bar])
				rem = strings.TrimSpace(after[bar+1:])
			}
		}
		if cVal == "" {
			cVal = strings.Trim(after, `"`)
		}
		goal = strings.TrimSpace(strings.Join([]string{before, rem}, " "))
		return goal, cVal
	}
	if left, right, ok := strings.Cut(trimmed, "|"); ok {
		return strings.TrimSpace(left), strings.TrimSpace(right)
	}
	return trimmed, ""
}

func countParallelAndVerification(tasks []cogitamus.PlanTask) (parallelTracks, verificationTasks int) {
	if len(tasks) == 0 {
		return 0, 0
	}
	depth := make(map[string]int, len(tasks))
	layerWidth := make(map[int]int)
	for _, t := range tasks {
		d := 0
		for _, dep := range t.DependsOn {
			if dp, ok := depth[dep]; ok && dp+1 > d {
				d = dp + 1
			}
		}
		depth[t.Name] = d
		layerWidth[d]++
		if layerWidth[d] > parallelTracks {
			parallelTracks = layerWidth[d]
		}
		low := strings.ToLower(t.Name + " " + t.Purpose)
		if strings.Contains(low, "validat") || strings.Contains(low, "verif") || strings.Contains(low, "test") || strings.Contains(low, "measur") {
			verificationTasks++
		}
	}
	if parallelTracks == 0 {
		parallelTracks = 1
	}
	return parallelTracks, verificationTasks
}

func deterministicDraftID(goal, constraints string, tasks []cogitamus.PlanTask) string {
	raw, _ := json.Marshal(struct {
		Goal        string               `json:"goal"`
		Constraints string               `json:"constraints"`
		Tasks       []cogitamus.PlanTask `json:"tasks"`
	}{
		Goal:        strings.TrimSpace(goal),
		Constraints: strings.TrimSpace(constraints),
		Tasks:       tasks,
	})
	sum := sha256.Sum256(raw)
	return "drf-" + hex.EncodeToString(sum[:6])
}

func joinPlanConstraints(base, extra string) string {
	base = strings.TrimSpace(base)
	extra = strings.TrimSpace(extra)
	switch {
	case base == "":
		return extra
	case extra == "":
		return base
	default:
		return base + "; " + extra
	}
}

func generateCogitamusPlanDrafts(goal, constraints string) []contextPlanDraft {
	variants := []struct {
		name string
		run  func() ([]cogitamus.PlanTask, error)
	}{
		{
			name: "balanced",
			run: func() ([]cogitamus.PlanTask, error) {
				return cogitamus.PlanWithComputeBudget(goal, constraints, 3)
			},
		},
		{
			name: "focused",
			run: func() ([]cogitamus.PlanTask, error) {
				return cogitamus.PlanWithConstraints(goal, joinPlanConstraints(constraints, "minimal scope, smallest workable change"))
			},
		},
		{
			name: "parallel",
			run: func() ([]cogitamus.PlanTask, error) {
				return cogitamus.PlanWithComputeBudget(goal, joinPlanConstraints(constraints, "parallel independent tracks with thorough verification"), 6)
			},
		},
	}

	out := make([]contextPlanDraft, 0, len(variants))
	seenIDs := make(map[string]struct{}, len(variants))
	now := time.Now().UTC()

	for _, v := range variants {
		start := time.Now()
		tasks, err := v.run()
		elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
		if err != nil || len(tasks) == 0 {
			continue
		}
		id := deterministicDraftID(goal, constraints, tasks)
		if _, dup := seenIDs[id]; dup {
			continue
		}
		seenIDs[id] = struct{}{}
		par, verif := countParallelAndVerification(tasks)
		out = append(out, contextPlanDraft{
			ID:                id,
			URI:               "nectere://draft/" + id,
			Variant:           v.name,
			Title:             truncateRunesWord(goal, 56),
			Goal:              goal,
			Constraints:       constraints,
			Tasks:             tasks,
			CreatedAt:         now,
			GenerationMs:      elapsedMs,
			TaskCount:         len(tasks),
			ParallelTracks:    par,
			VerificationTasks: verif,
		})
	}
	return out
}

func draftToCandidate(d contextPlanDraft) (CandidateItem, bool) {
	uri := firstNonEmpty(d.URI, "nectere://draft/"+d.ID)
	variant := firstNonEmpty(d.Variant, "balanced")
	title := firstNonEmpty(d.Title, d.Goal, d.ID)
	label := fmt.Sprintf("[%s] %s", variant, title)
	var names []string
	for _, t := range d.Tasks {
		names = append(names, t.Name)
	}
	tc := d.TaskCount
	if tc == 0 {
		tc = len(d.Tasks)
	}
	desc := fmt.Sprintf("%d tasks · %d parallel · %d verify", tc, d.ParallelTracks, d.VerificationTasks)
	if len(names) > 0 {
		desc += " · " + strings.Join(names, " -> ")
	}
	return sanitizeCandidateItem(CandidateItem{
		URI:         uri,
		IconURI:     iconURIForKindState("draft", variant),
		Label:       label,
		Description: desc,
	})
}

func (s *contextProviderServer) handlePlanSearch(ctx context.Context, req SearchRequest) SearchResponse {
	goal, constraints := parsePlanQuery(req.Query)
	var drafts []contextPlanDraft

	if goal == "" {
		searchCtx, cancel := context.WithTimeout(ctx, s.cfg.searchTimeout)
		defer cancel()
		var resp struct {
			Drafts []contextPlanDraft `json:"drafts"`
		}
		st, err := s.sidecarDecodeJSON(searchCtx, http.MethodGet, "/api/context/plan-draft?preview=1", nil, &resp)
		if isHTTPAuthStatus(st) {
			return unauthenticatedSearchResponse(err.Error())
		}
		if err == nil {
			// Server supports /api/context/plan-draft: offer only server-owned drafts
			// (never unresolvable local fallback drafts on a 200 OK response).
			drafts = resp.Drafts
		} else {
			drafts = s.planCache.listFresh()
			if len(drafts) == 0 {
				drafts = generateCogitamusPlanDrafts("Survey workspace and verify changes", "")
			}
		}
	} else {
		searchCtx, cancel := context.WithTimeout(ctx, s.cfg.searchTimeout)
		defer cancel()
		q := url.Values{}
		q.Set("q", goal)
		if constraints != "" {
			q.Set("constraints", constraints)
		}
		q.Set("preview", "1")
		var resp struct {
			Drafts []contextPlanDraft `json:"drafts"`
		}
		st, err := s.sidecarDecodeJSON(searchCtx, http.MethodGet, "/api/context/plan-draft?"+q.Encode(), nil, &resp)
		if isHTTPAuthStatus(st) {
			return unauthenticatedSearchResponse(err.Error())
		}
		if err == nil {
			drafts = resp.Drafts
		} else {
			drafts = generateCogitamusPlanDrafts(goal, constraints)
		}
	}

	items := make([]CandidateItem, 0, len(drafts))
	for _, d := range drafts {
		if d.ID == "" && strings.HasPrefix(d.URI, "nectere://draft/") {
			d.ID = strings.TrimPrefix(d.URI, "nectere://draft/")
		}
		s.planCache.put(d)
		if item, ok := draftToCandidate(d); ok {
			items = append(items, item)
		}
	}
	return SearchResponse{
		Ok:              true,
		Items:           items,
		CacheTtlSeconds: 5,
	}
}

// --- Context Package Mode (@ncontext) ---

type contextPackageSummary struct {
	URI             string    `json:"uri"`
	SwarmID         string    `json:"swarm_id"`
	SwarmTitle      string    `json:"swarm_title"`
	Tier            string    `json:"tier"`
	Label           string    `json:"label"`
	Description     string    `json:"description"`
	TokenBudget     int       `json:"token_budget"`
	EstimatedTokens int       `json:"estimated_tokens"`
	BoardSeq        uint64    `json:"board_seq"`
	Status          string    `json:"status"`
	HasIssues       bool      `json:"has_issues"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type contextPackageDetail struct {
	contextPackageSummary
	Content        string `json:"content"`
	Truncated      bool   `json:"truncated"`
	RequestedSeq   uint64 `json:"requested_seq,omitempty"`
	SnapshotPinned bool   `json:"snapshot_pinned,omitempty"`
}

var contextTierBudgets = []struct {
	name   string
	tokens int
	desc   string
}{
	{name: "brief", tokens: 1000, desc: "Compact overview & active blockers"},
	{name: "glance", tokens: 250, desc: "Ultra-brief status & health pulse"},
	{name: "handoff", tokens: 4000, desc: "Full handoff brief & blackboard state"},
	{name: "deep", tokens: 16000, desc: "Deep task outputs, accords & transcripts"},
}

func contextPackageToCandidate(p contextPackageSummary, tierOrder int64) rankedCandidate {
	uri := firstNonEmpty(p.URI, fmt.Sprintf("nectere://context/%s/%s", p.SwarmID, firstNonEmpty(p.Tier, "brief")))
	label := firstNonEmpty(p.Label, fmt.Sprintf("%s · %s", firstNonEmpty(p.SwarmTitle, p.SwarmID), firstNonEmpty(p.Tier, "brief")))
	parts := []string{}
	if p.Tier != "" {
		parts = append(parts, p.Tier)
	}
	if p.TokenBudget > 0 {
		if p.EstimatedTokens > 0 {
			parts = append(parts, fmt.Sprintf("~%d/%d tok", p.EstimatedTokens, p.TokenBudget))
		} else {
			parts = append(parts, fmt.Sprintf("%d tok budget", p.TokenBudget))
		}
	}
	if p.BoardSeq > 0 {
		parts = append(parts, fmt.Sprintf("seq#%d", p.BoardSeq))
	}
	if p.Status != "" {
		parts = append(parts, p.Status)
	}
	if p.Description != "" && !strings.Contains(p.Description, "tok") {
		parts = append(parts, p.Description)
	}
	tone := p.Tier
	if p.HasIssues {
		tone = "attention"
	} else if !strings.EqualFold(p.Status, "active") && p.Status != "" {
		tone = p.Status
	}
	tierRank := tierRecentSwarm
	if strings.EqualFold(p.Status, "active") {
		tierRank = tierActiveSwarm
	}
	if p.HasIssues {
		tierRank = tierAttentionAccord
	}
	tags := []string{}
	if p.Tier != "" {
		tags = append(tags, strings.ToLower(strings.TrimSpace(p.Tier)))
	}
	if p.Status != "" {
		tags = append(tags, strings.ToLower(strings.TrimSpace(p.Status)))
	}
	if p.HasIssues {
		tags = append(tags, "attention")
	}
	return rankedCandidate{
		item: CandidateItem{
			URI:         uri,
			IconURI:     iconURIForKindState("context", tone),
			Label:       label,
			Description: strings.Join(parts, " · "),
		},
		tier:       tierRank,
		kind:       "context",
		status:     p.Tier,
		tags:       tags,
		swarmID:    p.SwarmID,
		swarmTitle: p.SwarmTitle,
		primaryOrd: tierOrder,
		updatedAt:  p.UpdatedAt,
		extraText:  strings.Join([]string{p.SwarmID, p.SwarmTitle, p.Tier, p.Status, p.Description}, " "),
	}
}

func (s *contextProviderServer) handleContextSearch(ctx context.Context, req SearchRequest) SearchResponse {
	searchCtx, cancel := context.WithTimeout(ctx, s.cfg.searchTimeout)
	defer cancel()

	var apiResp struct {
		Packages []contextPackageSummary `json:"packages"`
	}
	qParam := ""
	if trimmed := strings.TrimSpace(req.Query); trimmed != "" {
		qParam = "?q=" + url.QueryEscape(trimmed)
	}
	ep, st, apiErr := s.sidecarDecodeJSONWithEndpoint(searchCtx, http.MethodGet, "/api/context/packages"+qParam, nil, &apiResp)
	if ep.baseURL == "" && apiErr != nil {
		return SearchResponse{
			Ok:           false,
			ErrorMessage: sidecarNotRunningMsg,
			FailureKind:  contextFailureKindUnavailable,
			UserHelp:     sidecarUserHelp,
		}
	}
	if isHTTPAuthStatus(st) {
		return unauthenticatedSearchResponse(apiErr.Error())
	}
	if apiErr == nil {
		cands := make([]rankedCandidate, 0, len(apiResp.Packages))
		for i, pkg := range apiResp.Packages {
			cands = append(cands, contextPackageToCandidate(pkg, int64(len(apiResp.Packages)-i)))
		}
		return s.filterSortPaginateCandidates(SearchRequest{PageToken: req.PageToken, PageTokenAlt: req.PageTokenAlt}, cands)
	}

	// Fallback to /api/swarms and synthesize multi-tier context package candidates.
	var swResp struct {
		Swarms []richSwarmAPIItem `json:"swarms"`
	}
	st, swErr := s.sidecarDecodeJSON(searchCtx, http.MethodGet, "/api/swarms", nil, &swResp)
	if isHTTPAuthStatus(swStatusOrErr(st, swErr)) {
		return unauthenticatedSearchResponse(swErr.Error())
	}
	if swErr != nil {
		return SearchResponse{
			Ok:           false,
			ErrorMessage: fmt.Sprintf("%s: %v", sidecarNotReachableMsg, swErr),
			FailureKind:  contextFailureKindUnavailable,
			UserHelp:     sidecarUserHelp,
		}
	}

	var cands []rankedCandidate
	for _, sw := range swResp.Swarms {
		if strings.TrimSpace(sw.SwarmID) == "" {
			continue
		}
		title := firstNonEmpty(sw.Title, sw.SwarmID)
		hasIssues := sw.OpenAccords > 0 || sw.BlockedTasks > 0 || sw.FailedTasks > 0 || sw.IssueCount > 0 || sw.Paused
		estBase := 200 + sw.TaskCount*180 + sw.MemberCount*90 + int(sw.BoardSeq)*15
		for idx, tb := range contextTierBudgets {
			est := min(tb.tokens, estBase)
			pkg := contextPackageSummary{
				URI:             fmt.Sprintf("nectere://context/%s/%s", sw.SwarmID, tb.name),
				SwarmID:         sw.SwarmID,
				SwarmTitle:      title,
				Tier:            tb.name,
				Label:           fmt.Sprintf("%s (%s)", title, tb.name),
				Description:     tb.desc,
				TokenBudget:     tb.tokens,
				EstimatedTokens: est,
				BoardSeq:        sw.BoardSeq,
				Status:          sw.Status,
				HasIssues:       hasIssues,
				UpdatedAt:       sw.UpdatedAt,
			}
			cands = append(cands, contextPackageToCandidate(pkg, int64(len(contextTierBudgets)-idx)))
		}
	}
	return s.filterSortPaginateCandidates(req, cands)
}

func swStatusOrErr(status int, err error) int {
	if status != 0 {
		return status
	}
	if err != nil {
		if strings.Contains(err.Error(), "HTTP 401") {
			return http.StatusUnauthorized
		}
		if strings.Contains(err.Error(), "HTTP 403") {
			return http.StatusForbidden
		}
	}
	return 0
}

// --- Rich URI Resolution (all 14 nectere:// kinds + sidecar:// + http://localhost|127.0.0.1) ---

func notNectereURIResponse() ResolveUriResponse {
	return ResolveUriResponse{
		Ok:           false,
		ErrorMessage: "not a Nectere URI",
	}
}

func (s *contextProviderServer) finishResolveItem(rawURI string, item *CandidateItem, kind, status string) ResolveUriResponse {
	if item == nil {
		return notNectereURIResponse()
	}
	item.URI = rawURI
	if item.IconURI == "" {
		item.IconURI = iconURIForKindState(kind, status)
	}
	clean, ok := sanitizeCandidateItem(*item)
	if !ok {
		return notNectereURIResponse()
	}
	return ResolveUriResponse{Ok: true, Item: &clean}
}

func (s *contextProviderServer) handleRichResolveURI(ctx context.Context, req ResolveUriRequest) ResolveUriResponse {
	rawURI := strings.TrimSpace(req.URI)
	if rawURI == "" {
		return notNectereURIResponse()
	}
	u, err := url.Parse(rawURI)
	if err != nil {
		return notNectereURIResponse()
	}

	resolveCtx, cancel := context.WithTimeout(ctx, s.cfg.resolveTimeout)
	defer cancel()

	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())

	switch scheme {
	case "sidecar":
		if !allowedSidecarHost(u.Host) || (u.Path != "/dag_runner" && !strings.HasPrefix(u.Path, "/dag_runner/")) {
			return notNectereURIResponse()
		}
		cleanURI, _ := stripAuthQueryParams(rawURI, u)
		item, st := s.resolveSidecarURIWithStatus(resolveCtx, cleanURI, u)
		if isHTTPAuthStatus(st) {
			return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
		}
		return s.finishResolveItem(cleanURI, item, "sidecar", "active")

	case "http":
		if host != "127.0.0.1" && host != "localhost" {
			return notNectereURIResponse()
		}
		portStr := strings.TrimSpace(u.Port())
		urlPort, portErr := strconv.Atoi(portStr)
		if portErr != nil || urlPort <= 0 {
			return notNectereURIResponse()
		}
		ep, epErr := s.resolveEndpoint()
		if epErr != nil {
			return ResolveUriResponse{
				Ok:           false,
				ErrorMessage: sidecarNotRunningMsg,
				FailureKind:  contextFailureKindUnavailable,
				UserHelp:     sidecarUserHelp,
			}
		}
		epPort := func(base string) (int, bool) {
			epURL, parseErr := url.Parse(base)
			if parseErr != nil {
				return 0, false
			}
			p, pErr := strconv.Atoi(epURL.Port())
			return p, pErr == nil && p > 0
		}
		livePort, liveOK := epPort(ep.baseURL)
		if (!liveOK || livePort != urlPort) && strings.TrimSpace(s.cfg.baseURL) == "" {
			s.invalidateEndpoint(ep)
			if ep2, err2 := s.resolveEndpoint(); err2 == nil {
				livePort, liveOK = epPort(ep2.baseURL)
			}
		}
		if !liveOK || livePort != urlPort {
			return notNectereURIResponse()
		}
		if u.Path == "" {
			u.Path = "/"
		}
		cleanURI, _ := stripAuthQueryParams(u.String(), u)
		if swarmID := strings.TrimSpace(u.Query().Get("swarm")); swarmID != "" {
			item, st := s.resolveRichSwarmURI(resolveCtx, cleanURI, swarmID)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(cleanURI, item, "swarm", "active")
		}
		item, st := s.resolveSidecarURIWithStatus(resolveCtx, cleanURI, u)
		if isHTTPAuthStatus(st) {
			return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
		}
		return s.finishResolveItem(cleanURI, item, "sidecar", "active")

	case "nectere":
		id := strings.TrimPrefix(u.Path, "/")
		if id == "" || strings.ContainsAny(id, " \t\r\n") {
			return notNectereURIResponse()
		}
		kind := strings.ToLower(u.Host)
		switch kind {
		case "swarm":
			item, st := s.resolveRichSwarmURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "swarm", "active")
		case "task":
			item, st, valid := s.resolveTaskURI(resolveCtx, rawURI, id)
			if !valid {
				return notNectereURIResponse()
			}
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "task", "")
		case "accord":
			item, st, valid := s.resolveAccordURI(resolveCtx, rawURI, id)
			if !valid {
				return notNectereURIResponse()
			}
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "accord", "open")
		case "member":
			item, st, valid := s.resolveMemberURI(resolveCtx, rawURI, id)
			if !valid {
				return notNectereURIResponse()
			}
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "member", "active")
		case "blackboard":
			item, st, valid := s.resolveBlackboardURI(resolveCtx, rawURI, id)
			if !valid {
				return notNectereURIResponse()
			}
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "blackboard", "open")
		case "artifact":
			item, st, valid := s.resolveArtifactURI(resolveCtx, rawURI, id)
			if !valid {
				return notNectereURIResponse()
			}
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "artifact", "completed")
		case "peer":
			item, st := s.resolveRichPeerURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "peer", "")
		case "dag":
			item, st := s.resolveRichDAGURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "dag", "")
		case "run":
			item, st := s.resolveRunURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "run", "")
		case "workspace":
			item, st := s.resolveRichWorkspaceURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "workspace", "")
		case "worktree":
			item, st := s.resolveWorktreeURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "worktree", "")
		case "agent":
			item, st := s.resolveAgentURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "agent", "active")
		case "draft":
			item, st := s.resolveDraftURI(resolveCtx, rawURI, id)
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "draft", "balanced")
		case "context":
			item, st, valid := s.resolveContextPkgURI(resolveCtx, rawURI, id)
			if !valid {
				return notNectereURIResponse()
			}
			if isHTTPAuthStatus(st) {
				return unauthenticatedResolveResponse("HTTP " + strconv.Itoa(st))
			}
			return s.finishResolveItem(rawURI, item, "context", "brief")
		default:
			return notNectereURIResponse()
		}

	default:
		return notNectereURIResponse()
	}
}

func (s *contextProviderServer) resolveSidecarURIWithStatus(ctx context.Context, rawURI string, u *url.URL) (*CandidateItem, int) {
	item := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("sidecar", "active"),
		Label:       "Nectere Sidecar UI",
		Description: "Live Nexum Swarm & DAG dashboard",
	}
	if view := strings.TrimSpace(u.Query().Get("view")); view != "" {
		item.Label = fmt.Sprintf("Nectere Sidecar (%s)", view)
	}
	if swarmID := strings.TrimSpace(u.Query().Get("swarm")); swarmID != "" {
		item.Label = "Nectere Swarm " + swarmID
	}
	var h healthSnapshot
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/health", nil, &h)
	if err == nil {
		item.Description = fmt.Sprintf("Live dashboard · %s · %s",
			pluralCount(h.ActiveSwarms, "active swarm", "active swarms"),
			pluralCount(h.ActiveRuns, "active run", "active runs"))
	}
	return item, st
}

func (s *contextProviderServer) resolveRichSwarmURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("swarm", "default"),
		Label:       id,
		Description: "Nexum Swarm",
	}
	sw, ok, st := s.fetchSwarmDetail(ctx, id)
	if !ok {
		return fallback, st
	}
	cand := sw.toSwarmCandidate()
	cand.item.URI = rawURI
	return &cand.item, http.StatusOK
}

func splitTwoSegID(id string) (first, rest string, ok bool) {
	a, b, found := strings.Cut(strings.Trim(id, "/"), "/")
	if !found || strings.TrimSpace(a) == "" || strings.TrimSpace(b) == "" {
		return "", "", false
	}
	return strings.TrimSpace(a), strings.TrimSpace(b), true
}

func (s *contextProviderServer) resolveTaskURI(ctx context.Context, rawURI, id string) (*CandidateItem, int, bool) {
	swarmID, taskName, ok := splitTwoSegID(id)
	if !ok {
		return nil, 0, false
	}
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("task", "default"),
		Label:       taskName,
		Description: "Task in " + swarmID,
	}
	var rawTask json.RawMessage
	if st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(swarmID)+"/tasks/"+url.PathEscape(taskName), nil, &rawTask); isHTTPAuthStatus(st) {
		return nil, st, true
	} else if err == nil {
		if t, okT := decodeWrappedOrTop(rawTask, "task", func(v richTaskAPIItem) bool {
			return v.Name != "" || v.Purpose != "" || v.Status != ""
		}); okT {
			if cand, okC := taskToCandidate(swarmID, swarmID, taskName, t, true); okC {
				return &cand.item, http.StatusOK, true
			}
		}
	}
	sw, found, st := s.fetchSwarmDetail(ctx, swarmID)
	if isHTTPAuthStatus(st) {
		return nil, st, true
	}
	if found {
		if t, exists := sw.Tasks[taskName]; exists {
			if cand, okC := taskToCandidate(swarmID, firstNonEmpty(sw.Title, swarmID), taskName, t, strings.EqualFold(sw.Status, "active")); okC {
				return &cand.item, http.StatusOK, true
			}
		}
	}
	return fallback, 0, true
}

func (s *contextProviderServer) resolveAccordURI(ctx context.Context, rawURI, id string) (*CandidateItem, int, bool) {
	swarmID, gateID, ok := splitTwoSegID(id)
	if !ok {
		return nil, 0, false
	}
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("accord", "open"),
		Label:       gateID,
		Description: "Accord in " + swarmID,
	}
	var rawAcc json.RawMessage
	if st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(swarmID)+"/accords/"+url.PathEscape(gateID), nil, &rawAcc); isHTTPAuthStatus(st) {
		return nil, st, true
	} else if err == nil {
		if ac, okA := decodeWrappedOrTop(rawAcc, "accord", func(v richAccordAPIItem) bool {
			return v.GateID != "" || v.AccordID != "" || v.Purpose != ""
		}); okA {
			if cand, okC := accordToCandidate(swarmID, swarmID, gateID, ac, true); okC {
				return &cand.item, http.StatusOK, true
			}
		}
	}
	sw, found, st := s.fetchSwarmDetail(ctx, swarmID)
	if isHTTPAuthStatus(st) {
		return nil, st, true
	}
	if found {
		if ac, exists := sw.Accords[gateID]; exists {
			if cand, okC := accordToCandidate(swarmID, firstNonEmpty(sw.Title, swarmID), gateID, ac, strings.EqualFold(sw.Status, "active")); okC {
				return &cand.item, http.StatusOK, true
			}
		}
	}
	return fallback, 0, true
}

func (s *contextProviderServer) resolveMemberURI(ctx context.Context, rawURI, id string) (*CandidateItem, int, bool) {
	swarmID, memName, ok := splitTwoSegID(id)
	if !ok {
		return nil, 0, false
	}
	cleanName := strings.TrimPrefix(memName, "@")
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("member", "active"),
		Label:       "@" + cleanName,
		Description: "Member in " + swarmID,
	}
	var rawMem json.RawMessage
	if st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(swarmID)+"/members/"+url.PathEscape(cleanName), nil, &rawMem); isHTTPAuthStatus(st) {
		return nil, st, true
	} else if err == nil {
		if m, okM := decodeWrappedOrTop(rawMem, "member", func(v richMemberAPIItem) bool {
			return v.Name != "" || v.Role != "" || v.Agent != ""
		}); okM {
			if cand, okC := memberToCandidate(swarmID, swarmID, cleanName, m, true); okC {
				return &cand.item, http.StatusOK, true
			}
		}
	}
	sw, found, st := s.fetchSwarmDetail(ctx, swarmID)
	if isHTTPAuthStatus(st) {
		return nil, st, true
	}
	if found {
		for _, candidateKey := range []string{memName, cleanName, "@" + cleanName} {
			if m, exists := sw.Members[candidateKey]; exists {
				if cand, okC := memberToCandidate(swarmID, firstNonEmpty(sw.Title, swarmID), candidateKey, m, strings.EqualFold(sw.Status, "active")); okC {
					return &cand.item, http.StatusOK, true
				}
			}
		}
	}
	return fallback, 0, true
}

func (s *contextProviderServer) resolveBlackboardURI(ctx context.Context, rawURI, id string) (*CandidateItem, int, bool) {
	swarmID, entryID, ok := splitTwoSegID(id)
	if !ok {
		return nil, 0, false
	}
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("blackboard", "open"),
		Label:       entryID,
		Description: "Blackboard entry in " + swarmID,
	}
	var bbResp struct {
		Entries []richBlackboardAPIItem `json:"entries"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/swarms/"+url.PathEscape(swarmID)+"/blackboard", nil, &bbResp)
	if isHTTPAuthStatus(st) {
		return nil, st, true
	}
	if err == nil {
		for _, bb := range bbResp.Entries {
			if strings.EqualFold(bb.ID, entryID) || strconv.FormatUint(bb.Seq, 10) == entryID {
				if cand, okC := blackboardToCandidate(swarmID, swarmID, bb, true); okC {
					return &cand.item, http.StatusOK, true
				}
			}
		}
	}
	return fallback, 0, true
}

func (s *contextProviderServer) resolveArtifactURI(ctx context.Context, rawURI, id string) (*CandidateItem, int, bool) {
	segs := strings.Split(strings.Trim(id, "/"), "/")
	if len(segs) < 1 || strings.TrimSpace(segs[0]) == "" {
		return nil, 0, false
	}
	if len(segs) == 1 {
		return &CandidateItem{
			URI:         rawURI,
			IconURI:     iconURIForKindState("artifact", "completed"),
			Label:       shortStr(segs[0], 24),
			Description: "SHA-256 artifact",
		}, 0, true
	}
	swarmID := strings.TrimSpace(segs[0])
	taskName := strings.TrimSpace(segs[1])
	explicitSlot := len(segs) >= 3 && strings.TrimSpace(segs[2]) != ""
	slot := "output"
	if explicitSlot {
		slot = strings.TrimSpace(segs[2])
	}
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("artifact", "completed"),
		Label:       fmt.Sprintf("%s (%s)", taskName, slot),
		Description: "Task artifact in " + swarmID,
	}
	sw, found, st := s.fetchSwarmDetail(ctx, swarmID)
	if isHTTPAuthStatus(st) {
		return nil, st, true
	}
	if found {
		if t, exists := sw.Tasks[taskName]; exists {
			swarmTitle := firstNonEmpty(sw.Title, swarmID)
			resolvedTaskName := firstNonEmpty(t.Name, taskName)
			if ref, okRef := t.Artifacts[slot]; okRef {
				if cand, okC := artifactSlotCandidate(swarmID, swarmTitle, resolvedTaskName, slot, ref); okC {
					return &cand.item, http.StatusOK, true
				}
			}
			if slot == "output" {
				if ref, okRef := t.Artifacts[""]; okRef {
					if cand, okC := artifactSlotCandidate(swarmID, swarmTitle, resolvedTaskName, "output", ref); okC {
						return &cand.item, http.StatusOK, true
					}
				}
			}
			for _, k := range sortedArtifactSlots(t.Artifacts) {
				if strings.EqualFold(k, slot) || strings.EqualFold(sanitizeURISegment(k), slot) {
					if cand, okC := artifactSlotCandidate(swarmID, swarmTitle, resolvedTaskName, k, t.Artifacts[k]); okC {
						return &cand.item, http.StatusOK, true
					}
				}
			}
			if len(t.Artifacts) == 0 && slot == "output" && strings.TrimSpace(t.ReportHash) != "" {
				if cands := artifactToCandidates(swarmID, swarmTitle, taskName, t); len(cands) > 0 {
					return &cands[0].item, http.StatusOK, true
				}
			}
			if !explicitSlot {
				if cands := artifactToCandidates(swarmID, swarmTitle, taskName, t); len(cands) > 0 {
					return &cands[0].item, http.StatusOK, true
				}
			}
		}
	}
	return fallback, 0, true
}

func (s *contextProviderServer) resolveRichPeerURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	disabled, st, _ := s.isFederationDisabled(ctx)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if disabled {
		return &CandidateItem{
			URI:         rawURI,
			IconURI:     iconURIForKindState("peer", "idle"),
			Label:       id,
			Description: "Comlink v2 peer (federation unconfigured)",
		}, http.StatusOK
	}

	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("peer", "default"),
		Label:       id,
		Description: "Comlink v2 peer",
	}
	var callRes struct {
		IsError           bool `json:"isError"`
		StructuredContent struct {
			Peers []federationPeerAPI `json:"peers"`
		} `json:"structuredContent"`
	}
	st, callErr := s.sidecarDecodeJSON(ctx, http.MethodPost, "/api/mcp/call", map[string]any{
		"name":      "nex_federation_peers",
		"arguments": map[string]any{"include_offline": true},
	}, &callRes)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if callErr != nil || callRes.IsError {
		return fallback, 0
	}
	for _, p := range callRes.StructuredContent.Peers {
		if p.matchesID(id) {
			cand := decoratePeerCandidate(p.toCandidate())
			cand.item.URI = rawURI
			return &cand.item, http.StatusOK
		}
	}
	return fallback, 0
}

func (s *contextProviderServer) resolveRichDAGURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("dag", "default"),
		Label:       id,
		Description: "Nectere DAG pipeline",
	}
	var resp struct {
		Pipelines []pipelineAPIItem `json:"pipelines"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/pipelines", nil, &resp)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err != nil {
		return fallback, st
	}
	for _, p := range resp.Pipelines {
		if strings.EqualFold(strings.TrimSpace(p.ID), id) || strings.EqualFold(strings.TrimSpace(p.Name), id) || strings.EqualFold(sanitizeURISegment(p.ID), id) {
			cand := decorateDAGCandidate(p)
			cand.item.URI = rawURI
			return &cand.item, http.StatusOK
		}
	}
	return fallback, 0
}

func (s *contextProviderServer) resolveRunURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("run", "default"),
		Label:       id,
		Description: "Nectere DAG run",
	}
	var rawRun json.RawMessage
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/runs/"+url.PathEscape(id), nil, &rawRun)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err == nil {
		if run, okR := decodeWrappedOrTop(rawRun, "run", func(v runSummaryAPIItem) bool {
			return v.RunID != ""
		}); okR {
			cand := run.toCandidate()
			return &cand.item, http.StatusOK
		}
	}
	var listResp struct {
		Runs []runSummaryAPIItem `json:"runs"`
	}
	st, err = s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/runs", nil, &listResp)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err == nil {
		for _, r := range listResp.Runs {
			if strings.EqualFold(r.RunID, id) || strings.EqualFold(sanitizeURISegment(r.RunID), id) {
				cand := r.toCandidate()
				return &cand.item, http.StatusOK
			}
		}
	}
	return fallback, 0
}

func (s *contextProviderServer) resolveRichWorkspaceURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("workspace", "default"),
		Label:       id,
		Description: "Nectere workspace session",
	}
	var resp struct {
		Workspaces []workspaceAPIItem `json:"workspaces"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/workspaces", nil, &resp)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err != nil {
		return fallback, st
	}
	for _, w := range resp.Workspaces {
		base := w.baseName()
		if strings.EqualFold(base, id) ||
			strings.EqualFold(sanitizeURISegment(base), id) ||
			strings.EqualFold(strings.TrimSpace(w.WSKey), id) ||
			strings.EqualFold(strings.TrimSpace(w.RepoFingerprint), id) {
			cand := w.toCandidate()
			cand.item.URI = rawURI
			cand.item.IconURI = iconURIForKindState("workspace", "active")
			return &cand.item, http.StatusOK
		}
	}
	return fallback, 0
}

func (s *contextProviderServer) resolveWorktreeURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("worktree", "default"),
		Label:       id,
		Description: "Git worktree",
	}
	var resp struct {
		Worktrees []worktreeAPIItem `json:"worktrees"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/worktrees", nil, &resp)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err != nil {
		return fallback, st
	}
	for _, wt := range resp.Worktrees {
		if strings.EqualFold(wt.uriID(), id) ||
			strings.EqualFold(wt.Info.ID, id) ||
			strings.EqualFold(wt.Info.Branch, id) {
			cand := wt.toCandidate()
			return &cand.item, http.StatusOK
		}
	}
	return fallback, 0
}

func (s *contextProviderServer) resolveAgentURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("agent", "active"),
		Label:       id,
		Description: "Nectere agent archetype",
	}
	var resp struct {
		Agents []agentAPIItem `json:"agents"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/agents", nil, &resp)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err != nil {
		return fallback, st
	}
	for _, ag := range resp.Agents {
		if strings.EqualFold(ag.Name, id) || strings.EqualFold(sanitizeURISegment(ag.Name), id) {
			cand := ag.toCandidate()
			return &cand.item, http.StatusOK
		}
	}
	return fallback, 0
}

func (s *contextProviderServer) resolveDraftURI(ctx context.Context, rawURI, id string) (*CandidateItem, int) {
	var resp struct {
		Draft *contextPlanDraft `json:"draft"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, "/api/context/plan-draft/"+url.PathEscape(id), nil, &resp)
	if isHTTPAuthStatus(st) {
		return nil, st
	}
	if err == nil && resp.Draft != nil {
		s.planCache.put(*resp.Draft)
		if item, ok := draftToCandidate(*resp.Draft); ok {
			return &item, http.StatusOK
		}
	}
	if cached, ok := s.planCache.get(id); ok {
		if item, okC := draftToCandidate(cached); okC {
			return &item, http.StatusOK
		}
	}
	return &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("draft", "idle"),
		Label:       id,
		Description: "Nectere plan draft (uncached or expired; re-run @nplan)",
	}, 0
}

func parseContextPkgPath(id string) (swarmID, tier, seqStr string, valid bool) {
	clean := strings.Trim(id, "/")
	if clean == "" {
		return "", "", "", false
	}
	sw, rest, hasTier := strings.Cut(clean, "/")
	sw = strings.TrimSpace(sw)
	if sw == "" {
		return "", "", "", false
	}
	if !hasTier || strings.TrimSpace(rest) == "" {
		return sw, "brief", "", true
	}
	tierPart, seqPart, hasSeq := strings.Cut(strings.TrimSpace(rest), "@")
	tierLow := strings.ToLower(strings.TrimSpace(tierPart))
	switch tierLow {
	case "glance", "brief", "handoff", "deep":
	default:
		return "", "", "", false
	}
	if hasSeq {
		n, err := strconv.ParseUint(strings.TrimSpace(seqPart), 10, 64)
		if err != nil {
			return "", "", "", false
		}
		seqStr = strconv.FormatUint(n, 10)
	}
	return sw, tierLow, seqStr, true
}

func (s *contextProviderServer) resolveContextPkgURI(ctx context.Context, rawURI, id string) (*CandidateItem, int, bool) {
	swarmID, tier, seqStr, ok := parseContextPkgPath(id)
	if !ok {
		return nil, 0, false
	}
	budget := 1000
	for _, tb := range contextTierBudgets {
		if tb.name == tier {
			budget = tb.tokens
			break
		}
	}
	seqLabel := ""
	if seqStr != "" {
		seqLabel = " · @" + seqStr
	}
	fallback := &CandidateItem{
		URI:         rawURI,
		IconURI:     iconURIForKindState("context", tier),
		Label:       fmt.Sprintf("%s (%s)", swarmID, tier),
		Description: fmt.Sprintf("%s · %d tok budget%s", tier, budget, seqLabel),
	}

	apiPath := fmt.Sprintf("/api/context/packages/%s/%s", url.PathEscape(swarmID), url.PathEscape(tier))
	if seqStr != "" {
		apiPath += "?seq=" + url.QueryEscape(seqStr)
	}
	var pkgResp struct {
		Package *contextPackageDetail `json:"package"`
	}
	st, err := s.sidecarDecodeJSON(ctx, http.MethodGet, apiPath, nil, &pkgResp)
	if isHTTPAuthStatus(st) {
		return nil, st, true
	}
	if err == nil && pkgResp.Package != nil {
		cand := contextPackageToCandidate(pkgResp.Package.contextPackageSummary, 1)
		if seqStr != "" && !strings.Contains(cand.item.Description, "@") {
			cand.item.Description += " · @" + seqStr
		}
		return &cand.item, http.StatusOK, true
	}

	// Fallback to /api/swarms/{id}
	sw, found, swSt := s.fetchSwarmDetail(ctx, swarmID)
	if isHTTPAuthStatus(swSt) {
		return nil, swSt, true
	}
	if found {
		title := firstNonEmpty(sw.Title, sw.SwarmID)
		hasIssues := sw.OpenAccords > 0 || sw.BlockedTasks > 0 || sw.FailedTasks > 0 || sw.IssueCount > 0 || sw.Paused
		est := min(budget, 200+sw.TaskCount*180+sw.MemberCount*90+int(sw.BoardSeq)*15)
		seqVal := sw.BoardSeq
		if seqStr != "" {
			if n, pErr := strconv.ParseUint(seqStr, 10, 64); pErr == nil {
				seqVal = n
			}
		}
		cand := contextPackageToCandidate(contextPackageSummary{
			URI:             rawURI,
			SwarmID:         swarmID,
			SwarmTitle:      title,
			Tier:            tier,
			Label:           fmt.Sprintf("%s (%s)", title, tier),
			TokenBudget:     budget,
			EstimatedTokens: est,
			BoardSeq:        seqVal,
			Status:          sw.Status,
			HasIssues:       hasIssues,
			UpdatedAt:       sw.UpdatedAt,
		}, 1)
		return &cand.item, http.StatusOK, true
	}
	return fallback, 0, true
}
