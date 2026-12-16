package swarm

import (
	"context"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

type remoteMemberKey struct {
	swarmID    string
	memberName string
}

// RemoteTaskProgressSnapshot carries a decoupled live execution progress and
// split token-usage snapshot reported by a remote Comlink worker host.
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteTaskProgressSnapshot struct {
	SwarmID          string                        `json:"swarm_id"`
	MemberName       string                        `json:"member_name"`
	TaskName         string                        `json:"task_name,omitempty"`
	ConvID           string                        `json:"conv_id,omitempty"`
	Peer             string                        `json:"peer,omitempty"`
	Status           string                        `json:"status,omitempty"`
	CurrentModelEnum string                        `json:"current_model_enum,omitempty"`
	LastReplyExcerpt string                        `json:"last_reply_excerpt,omitempty"`
	LastError        string                        `json:"last_error,omitempty"`
	RecentTools      []string                      `json:"recent_tools,omitempty"`
	RecentSteps      []lsclient.SessionStepSummary `json:"recent_steps,omitempty"`
	Usage            *lsclient.TokenUsage          `json:"usage,omitempty"`
	ObservedAt       time.Time                     `json:"observed_at,omitempty"`
	ReceivedAt       time.Time                     `json:"received_at,omitempty"`

	// Pointer-free scalar tail.
	Generation           uint64 `json:"generation,omitempty"`
	StepCount            int    `json:"step_count,omitempty"`
	ReadSteps            int    `json:"read_steps,omitempty"`
	EditSteps            int    `json:"edit_steps,omitempty"`
	CommandSteps         int    `json:"command_steps,omitempty"`
	MCPSteps             int    `json:"mcp_steps,omitempty"`
	ErrorSteps           int    `json:"error_steps,omitempty"`
	RecentErrors         int    `json:"recent_errors,omitempty"`
	WaitingStepCount     int    `json:"waiting_step_count,omitempty"`
	CheckpointCount      int    `json:"checkpoint_count,omitempty"`
	LastCheckpointStep   int    `json:"last_checkpoint_step,omitempty"`
	StepsSinceCheckpoint int    `json:"steps_since_checkpoint,omitempty"`
	ActiveMutatingTool   bool   `json:"active_mutating_tool,omitempty"`
	ReportingWork        bool   `json:"reporting_work,omitempty"`
	ContractToolCalled   bool   `json:"contract_tool_called,omitempty"`
	Killed               bool   `json:"killed,omitempty"`
}

// RemoteMidTaskTaperRequest carries a parent-initiated mid-task model/thinking
// switch command for an active remote Comlink worker.
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteMidTaskTaperRequest struct {
	SwarmID          string `json:"swarm_id"`
	Peer             string `json:"peer,omitempty"`
	MemberName       string `json:"member_name"`
	TaskName         string `json:"task_name"`
	ConvID           string `json:"conv_id,omitempty"`
	Action           string `json:"action"`
	FromModelEnum    string `json:"from_model_enum,omitempty"`
	FromModelLabel   string `json:"from_model_label,omitempty"`
	TargetModelEnum  string `json:"target_model_enum"`
	TargetModelAlias string `json:"target_model_alias,omitempty"`
	TargetModelLabel string `json:"target_model_label,omitempty"`
	CheckpointModel  string `json:"checkpoint_model,omitempty"`
	Category         string `json:"category,omitempty"`
	CheckpointGroup  string `json:"checkpoint_group,omitempty"`
	DecisionID       string `json:"decision_id,omitempty"`
	Reason           string `json:"reason,omitempty"`
	ClientMessageID  string `json:"client_message_id,omitempty"`

	// Pointer-free scalar tail.
	Generation   uint64  `json:"generation"`
	Confidence   float64 `json:"confidence,omitempty"`
	SafeStepGate bool    `json:"safe_step_gate,omitempty"`
	Compact      bool    `json:"compact,omitempty"`
}

// RemoteMidTaskTaperResult reports the outcome of a parent-driven remote
// Comlink mid-task taper switch. Parent commits MemberRecord and TaperSwitchEvent
// ONLY when Applied == true (fail-open otherwise).
// Pointer-containing fields precede the scalar tail to keep GC ptrdata minimal.
type RemoteMidTaskTaperResult struct {
	Reason           string               `json:"reason,omitempty"`
	ActualModelEnum  string               `json:"actual_model_enum,omitempty"`
	ActualModelLabel string               `json:"actual_model_label,omitempty"`
	Usage            *lsclient.TokenUsage `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	InterruptOverheadMs int64  `json:"interrupt_overhead_ms,omitempty"`
	StepCount           uint32 `json:"step_count,omitempty"`
	Applied             bool   `json:"applied"`
	CompactSkipped      bool   `json:"compact_skipped,omitempty"`
}

// RemoteMidTaskTaperFunc dispatches a parent-driven mid-task taper switch to a
// remote Comlink peer. Nil, error, or Applied==false fails open safely.
type RemoteMidTaskTaperFunc func(ctx context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error)

type remoteProgressState struct {
	snap RemoteTaskProgressSnapshot

	// Pointer-free scalar tail.
	usage    lsclient.TokenUsage
	hasUsage bool
}

// RecordRemoteTaskProgress caches the latest live execution progress and split
// lsclient.TokenUsage snapshot reported for a remote Comlink worker so parent-driven
// mid-task tapering and real split-token CostEstimateUSD accounting can operate
// without importing internal/comlinkbridge.
func (m *Manager) RecordRemoteTaskProgress(snap RemoteTaskProgressSnapshot) {
	if m == nil || m.dynamicModel == nil {
		return
	}
	m.dynamicModel.recordRemoteTaskProgress(snap)
}

// SetRemoteMidTaskTaperFunc installs (or clears when nil) the decoupled callback
// used by parent-driven mid-task tapering to actuate safe-step switches on remote
// Comlink workers.
func (m *Manager) SetRemoteMidTaskTaperFunc(fn RemoteMidTaskTaperFunc) {
	if m == nil || m.dynamicModel == nil {
		return
	}
	m.dynamicModel.setRemoteMidTaskTaperFunc(fn)
}

func hasAnyTokenUsage(u lsclient.TokenUsage) bool {
	return u.InputTokens > 0 || u.OutputTokens > 0 || u.CacheReadTokens > 0 ||
		u.CacheWriteTokens > 0 || u.ThinkingTokens > 0 || u.ModelCalls > 0
}

func cloneRemoteTaskProgressSnapshot(snap RemoteTaskProgressSnapshot) RemoteTaskProgressSnapshot {
	out := snap
	if snap.Usage != nil {
		u := *snap.Usage
		out.Usage = &u
	}
	out.RecentTools = slices.Clone(snap.RecentTools)
	out.RecentSteps = slices.Clone(snap.RecentSteps)
	return out
}

func (c *dynamicModelController) setRemoteMidTaskTaperFunc(fn RemoteMidTaskTaperFunc) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.remoteMidTaskTaperFn = fn
	c.mu.Unlock()
}

func (c *dynamicModelController) remoteMidTaskTaperFunc() RemoteMidTaskTaperFunc {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	fn := c.remoteMidTaskTaperFn
	c.mu.Unlock()
	return fn
}

func (c *dynamicModelController) recordRemoteTaskProgress(snap RemoteTaskProgressSnapshot) {
	if c == nil || c.closed.Load() {
		return
	}
	swarmID := strings.TrimSpace(snap.SwarmID)
	normMem := normalizeMemberName(snap.MemberName)
	if swarmID == "" || normMem == "" {
		return
	}
	cp := cloneRemoteTaskProgressSnapshot(snap)
	cp.SwarmID = swarmID
	cp.MemberName = normMem
	cp.TaskName = strings.TrimSpace(cp.TaskName)
	cp.ConvID = strings.TrimSpace(cp.ConvID)
	cp.Peer = strings.TrimSpace(cp.Peer)
	if c.mgr != nil {
		if ls, err := c.mgr.getLiveShallow(swarmID); err == nil && ls != nil {
			ls.mu.RLock()
			if mem := ls.aggregate.Member(normMem); mem != nil && isComlinkMember(mem) && strings.TrimSpace(mem.ConversationID) != "" {
				// Normalize remote cascade UUIDs onto the parent's canonical comlink:*
				// MemberRecord.ConversationID so RecordRemoteTokenUsage, activity touches,
				// and latestRemoteUsage all agree on the same key.
				cp.ConvID = strings.TrimSpace(mem.ConversationID)
			}
			ls.mu.RUnlock()
		}
	}

	now := c.nowUTC()
	if cp.ReceivedAt.IsZero() {
		cp.ReceivedAt = now
	}
	if cp.ObservedAt.IsZero() {
		cp.ObservedAt = cp.ReceivedAt
	}

	key := remoteMemberKey{swarmID: swarmID, memberName: normMem}
	var (
		prevStep    int
		mergedUsage lsclient.TokenUsage
		hasUsage    bool
		convID      string
	)
	c.mu.Lock()
	if c.remoteProgress == nil {
		c.remoteProgress = make(map[remoteMemberKey]*remoteProgressState)
	}
	prev := c.remoteProgress[key]
	sameRun := prev != nil &&
		(cp.ConvID == "" || prev.snap.ConvID == "" || cp.ConvID == prev.snap.ConvID) &&
		(cp.TaskName == "" || prev.snap.TaskName == "" || sanitizeName(cp.TaskName) == sanitizeName(prev.snap.TaskName)) &&
		(cp.Generation == 0 || prev.snap.Generation == 0 || cp.Generation == prev.snap.Generation)
	if sameRun {
		prevStep = prev.snap.StepCount
		if cp.ConvID == "" {
			cp.ConvID = prev.snap.ConvID
		}
		if cp.TaskName == "" {
			cp.TaskName = prev.snap.TaskName
		}
		if cp.Generation == 0 {
			cp.Generation = prev.snap.Generation
		}
		if cp.Peer == "" {
			cp.Peer = prev.snap.Peer
		}
		// Usage-only final updates (e.g. OpWorkReport UsageDetail) carry no step/status
		// metadata; preserve the previous run's monotonic execution snapshot.
		if cp.StepCount == 0 && prev.snap.StepCount > 0 && cp.Status == "" && !cp.Killed {
			cp.Status = prev.snap.Status
			if cp.CurrentModelEnum == "" {
				cp.CurrentModelEnum = prev.snap.CurrentModelEnum
			}
			if cp.LastReplyExcerpt == "" {
				cp.LastReplyExcerpt = prev.snap.LastReplyExcerpt
			}
			if cp.LastError == "" {
				cp.LastError = prev.snap.LastError
			}
			if len(cp.RecentTools) == 0 {
				cp.RecentTools = slices.Clone(prev.snap.RecentTools)
			}
			if len(cp.RecentSteps) == 0 {
				cp.RecentSteps = slices.Clone(prev.snap.RecentSteps)
			}
			cp.StepCount = prev.snap.StepCount
			cp.ReadSteps = prev.snap.ReadSteps
			cp.EditSteps = prev.snap.EditSteps
			cp.CommandSteps = prev.snap.CommandSteps
			cp.MCPSteps = prev.snap.MCPSteps
			cp.ErrorSteps = prev.snap.ErrorSteps
			cp.RecentErrors = prev.snap.RecentErrors
			cp.WaitingStepCount = prev.snap.WaitingStepCount
			cp.CheckpointCount = prev.snap.CheckpointCount
			cp.LastCheckpointStep = prev.snap.LastCheckpointStep
			cp.StepsSinceCheckpoint = prev.snap.StepsSinceCheckpoint
			cp.ActiveMutatingTool = prev.snap.ActiveMutatingTool
			cp.ReportingWork = prev.snap.ReportingWork
			cp.ContractToolCalled = prev.snap.ContractToolCalled
		}
	}
	if cp.Usage != nil {
		if sameRun && prev.hasUsage {
			mergedUsage = clampMonotonicTokenUsage(*cp.Usage, prev.usage)
		} else {
			mergedUsage = *cp.Usage
		}
		hasUsage = hasAnyTokenUsage(mergedUsage)
	} else if sameRun && prev.hasUsage {
		mergedUsage = prev.usage
		hasUsage = true
	}
	if hasUsage {
		uCopy := mergedUsage
		cp.Usage = &uCopy
	}
	convID = cp.ConvID
	c.remoteProgress[key] = &remoteProgressState{
		snap:     cp,
		usage:    mergedUsage,
		hasUsage: hasUsage,
	}
	c.mu.Unlock()

	if c.mgr != nil && convID != "" {
		if hasUsage {
			totalTok := mergedUsage.InputTokens + mergedUsage.OutputTokens + mergedUsage.CacheReadTokens
			if totalTok > 0 {
				c.mgr.RecordRemoteTokenUsage(swarmID, convID, uint64(totalTok))
			}
		}
		if !cp.Killed && cp.StepCount > prevStep {
			c.mgr.touchMemberActivityAtomic(swarmID, normMem, convID, now)
			c.mgr.touchSubtreeActivity(swarmID, now)
		}
	}
}

func (c *dynamicModelController) isRemoteProgressFresh(snap RemoteTaskProgressSnapshot, now time.Time) bool {
	if c == nil {
		return false
	}
	ttl := c.remoteProgressTTL
	if ttl <= 0 {
		ttl = defaultRemoteProgressFreshTTL
	}
	ref := snap.ObservedAt
	if ref.IsZero() || (!snap.ReceivedAt.IsZero() && snap.ReceivedAt.Before(ref)) {
		ref = snap.ReceivedAt
	}
	if ref.IsZero() {
		return false
	}
	if now.IsZero() {
		now = c.nowUTC()
	}
	return now.Sub(ref) <= ttl
}

func remoteProgressRunnableForTaper(snap RemoteTaskProgressSnapshot) bool {
	var waiting uint64
	if snap.WaitingStepCount > 0 {
		waiting = uint64(snap.WaitingStepCount)
	}
	killed := fariBoolGlyph(snap.Killed)
	reporting := fariBoolGlyph(snap.ReportingWork)
	st := waveCUpperSanitizeASCII(snap.Status)
	if len(st) <= 2048 {
		res, err := DecideRemoteProgressRunnable(DecideRemoteProgressRunnableInput{
			Killed:        killed,
			ReportingWork: reporting,
			WaitingSteps:  waiting,
			Status:        st,
			PriorRunning:  fariBoolFalse,
		})
		return err == nil && res == "yes"
	}
	priorRunning := false
	for _, chunk := range waveCChunkString(st, 2048, 64) {
		res, err := DecideRemoteProgressRunnable(DecideRemoteProgressRunnableInput{
			Killed:        killed,
			ReportingWork: reporting,
			WaitingSteps:  waiting,
			Status:        chunk,
			PriorRunning:  fariBoolGlyph(priorRunning),
		})
		if err != nil {
			return false
		}
		priorRunning = res == "yes"
	}
	return priorRunning
}

func (c *dynamicModelController) latestFreshRemoteProgress(swarmID, memberName string) (RemoteTaskProgressSnapshot, bool) {
	return c.latestFreshRemoteProgressForTask(swarmID, memberName, "", 0)
}

func (c *dynamicModelController) latestFreshRemoteProgressForTask(swarmID, memberName, taskName string, gen uint64) (RemoteTaskProgressSnapshot, bool) {
	if c == nil {
		return RemoteTaskProgressSnapshot{}, false
	}
	normSwarm := strings.TrimSpace(swarmID)
	normMem := normalizeMemberName(memberName)
	if normSwarm == "" || normMem == "" {
		return RemoteTaskProgressSnapshot{}, false
	}
	now := c.nowUTC()
	c.mu.Lock()
	st := c.remoteProgress[remoteMemberKey{swarmID: normSwarm, memberName: normMem}]
	var snap RemoteTaskProgressSnapshot
	found := false
	if st != nil {
		snap = cloneRemoteTaskProgressSnapshot(st.snap)
		found = true
	}
	c.mu.Unlock()
	if !found || !c.isRemoteProgressFresh(snap, now) {
		return RemoteTaskProgressSnapshot{}, false
	}
	if taskName != "" && snap.TaskName != "" && sanitizeName(snap.TaskName) != sanitizeName(taskName) {
		return RemoteTaskProgressSnapshot{}, false
	}
	if gen > 0 && snap.Generation > 0 && snap.Generation != gen {
		return RemoteTaskProgressSnapshot{}, false
	}
	return snap, true
}

func (c *dynamicModelController) hasFreshRemoteProgress(swarmID, memberName string) bool {
	snap, ok := c.latestFreshRemoteProgress(swarmID, memberName)
	return ok && remoteProgressRunnableForTaper(snap)
}

func (c *dynamicModelController) latestRemoteUsage(swarmID, memberName, convID, taskName string, gen uint64) (lsclient.TokenUsage, bool) {
	if c == nil {
		return lsclient.TokenUsage{}, false
	}
	normSwarm := strings.TrimSpace(swarmID)
	normMem := normalizeMemberName(memberName)
	if normSwarm == "" || normMem == "" {
		return lsclient.TokenUsage{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.remoteProgress[remoteMemberKey{swarmID: normSwarm, memberName: normMem}]
	if st == nil || !st.hasUsage {
		return lsclient.TokenUsage{}, false
	}
	if convID != "" && st.snap.ConvID != "" && st.snap.ConvID != convID {
		return lsclient.TokenUsage{}, false
	}
	if taskName != "" && st.snap.TaskName != "" && sanitizeName(st.snap.TaskName) != sanitizeName(taskName) {
		return lsclient.TokenUsage{}, false
	}
	if gen > 0 && st.snap.Generation > 0 && st.snap.Generation != gen {
		return lsclient.TokenUsage{}, false
	}
	return st.usage, true
}

func (c *dynamicModelController) isParentMidTaskComlinkEnabled(swarmID string) bool {
	if c == nil {
		return false
	}
	if c.mgr != nil && strings.TrimSpace(swarmID) != "" {
		if ls, err := c.mgr.getLiveShallow(swarmID); err == nil && ls != nil {
			ls.mu.RLock()
			pol := c.effectivePolicyLocked(ls)
			ls.mu.RUnlock()
			return pol.ParentMidTaskComlinkEnabled
		}
	}
	return c.policy().ParentMidTaskComlinkEnabled
}

func remoteProgressToSessionState(snap RemoteTaskProgressSnapshot, fallbackConvID string) *lsclient.SessionState {
	ss := &lsclient.SessionState{
		CascadeID:            nonEmpty(snap.ConvID, fallbackConvID),
		Status:               nonEmpty(snap.Status, "CASCADE_RUN_STATUS_RUNNING"),
		LastReplyExcerpt:     snap.LastReplyExcerpt,
		LastError:            snap.LastError,
		StepCount:            snap.StepCount,
		ReadSteps:            snap.ReadSteps,
		EditSteps:            snap.EditSteps,
		CommandSteps:         snap.CommandSteps,
		MCPSteps:             snap.MCPSteps,
		ErrorSteps:           snap.ErrorSteps,
		RecentErrors:         snap.RecentErrors,
		WaitingStepCount:     snap.WaitingStepCount,
		CheckpointCount:      snap.CheckpointCount,
		LastCheckpointStep:   snap.LastCheckpointStep,
		StepsSinceCheckpoint: snap.StepsSinceCheckpoint,
		ActiveMutatingTool:   snap.ActiveMutatingTool,
		ReportingWork:        snap.ReportingWork,
		ContractToolCalled:   snap.ContractToolCalled,
	}
	if snap.Usage != nil {
		u := *snap.Usage
		ss.Usage = &u
	}
	if len(snap.RecentSteps) > 0 {
		ss.RecentSteps = slices.Clone(snap.RecentSteps)
	} else if len(snap.RecentTools) > 0 {
		steps := make([]lsclient.SessionStepSummary, 0, len(snap.RecentTools))
		for i, tool := range snap.RecentTools {
			steps = append(steps, lsclient.SessionStepSummary{ToolName: tool, StepIndex: i})
		}
		ss.RecentSteps = steps
	}
	return ss
}

func isComlinkMember(mem *MemberRecord) bool {
	return mem != nil && (mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID))
}

func waveCExactASCII(s string) string {
	if len(s) > 2048 {
		return "|invalid|"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return "|invalid|"
		}
	}
	return s
}

func waveCLowerTrimExact(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 2048 {
		return "|invalid|"
	}
	hasUpper := false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b > 0x7e {
			return "|invalid|"
		}
		if b >= 'A' && b <= 'Z' {
			hasUpper = true
		}
	}
	if !hasUpper {
		return s
	}
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

func waveCFoldTrimExact(s string) string {
	s = strings.TrimSpace(s)
	hasUpper, hasNonASCII := false, false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x80 {
			hasNonASCII = true
			break
		}
		if b < 0x20 || b == 0x7f {
			return "|invalid|"
		}
		if b >= 'A' && b <= 'Z' {
			hasUpper = true
		}
	}
	if !hasNonASCII {
		if len(s) > 2048 {
			return "|invalid|"
		}
		if !hasUpper {
			return s
		}
		return waveCLowerTrimExact(s)
	}
	var out strings.Builder
	for i := 0; i < len(s); {
		r, w := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && w == 1 {
			return "|invalid|"
		}
		i += w
		if r < 128 {
			if r < 0x20 || r == 0x7f {
				return "|invalid|"
			}
			if r >= 'A' && r <= 'Z' {
				r += 'a' - 'A'
			}
			out.WriteByte(byte(r))
		} else {
			folded := waveCFoldToLowerASCII(r)
			if folded == 0 {
				return "|invalid|"
			}
			out.WriteByte(folded)
		}
		if out.Len() > 2048 {
			return "|invalid|"
		}
	}
	return out.String()
}

func waveCFoldToLowerASCII(r rune) byte {
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if f >= 'a' && f <= 'z' {
			return byte(f)
		}
		if f >= 'A' && f <= 'Z' {
			return byte(f + ('a' - 'A'))
		}
	}
	return 0
}

func waveCPrefixASCII(s string) string {
	s = strings.TrimSpace(s)
	fast := len(s) <= 2048
	needLower := false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b > 0x7e {
			fast = false
			break
		}
		if b >= 'A' && b <= 'Z' {
			needLower = true
		}
	}
	if fast && !needLower {
		return s
	}
	if !fast {
		s = strings.ToLower(s)
	}
	limit := min(len(s), 2048)
	buf := make([]byte, limit)
	for i := 0; i < limit; i++ {
		b := s[i]
		if b >= 'A' && b <= 'Z' {
			buf[i] = b + ('a' - 'A')
		} else if b < 0x20 || b > 0x7e {
			buf[i] = '|'
		} else {
			buf[i] = b
		}
	}
	return string(buf)
}

func waveCUpperSanitizeASCII(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	needSlow := false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x20 || b > 0x7e || (b >= 'a' && b <= 'z') {
			needSlow = true
			if b >= 0x80 {
				s = strings.ToUpper(s)
				break
			}
		}
	}
	if !needSlow {
		return s
	}
	buf := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 'a' && b <= 'z' {
			buf[i] = b - ('a' - 'A')
		} else if b < 0x20 || b > 0x7e {
			buf[i] = '|'
		} else {
			buf[i] = b
		}
	}
	return string(buf)
}

func waveCChunkString(s string, maxBytes, overlap int) []string {
	if len(s) <= maxBytes {
		return []string{s}
	}
	step := maxBytes - overlap
	if step <= 0 {
		step = maxBytes
	}
	chunks := make([]string, 0, (len(s)+step-1)/step)
	for start := 0; start < len(s); start += step {
		end := min(start+maxBytes, len(s))
		chunks = append(chunks, s[start:end])
		if end == len(s) {
			break
		}
	}
	return chunks
}
