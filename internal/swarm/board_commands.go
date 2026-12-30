package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PostBoardRequest appends a Discussion Plane message with optional @mentions,
// scoped channel/thread/intent routing, server-monotonic ttl_hops,
// Silent (no wakes), and explicit Notify target filtering.
type PostBoardRequest struct {
	SwarmID      string   `json:"swarm_id"`
	CallerConvID string   `json:"caller_conv_id"`
	Text         string   `json:"text"`
	TaskName     string   `json:"task_name,omitempty"`
	AccordGateID string   `json:"accord_gate_id,omitempty"`
	Channel      string   `json:"channel,omitempty"`
	ThreadID     string   `json:"thread_id,omitempty"`
	Intent       string   `json:"intent,omitempty"` // fyi | contract | request_reply | critique
	TTLHops      *int     `json:"ttl_hops,omitempty"`
	Silent       bool     `json:"silent,omitempty"`
	Notify       []string `json:"notify,omitempty"`
}

// PostBoard records a Discussion Plane message with server-authoritative monotonic ttl_hops
// and per-(sender, recipient) peer wake rate limiting, waking mentioned / notified / WakeModeAny
// idle members (unless effectiveSilent=true, which skips all wakes).
func (m *Manager) PostBoard(req PostBoardRequest) (*BoardEntry, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Text) == "" {
		return nil, errors.New("message text is required")
	}
	intent, err := validateBoardIntent(req.Intent)
	if err != nil {
		return nil, err
	}
	channel := normalizeChannelName(req.Channel)
	if intent == BoardIntentContract && channel == "" {
		channel = DefaultChannelContracts
	}
	threadID := normalizeThreadID(req.ThreadID)

	proseMentions := extractMentions(req.Text)
	var effectiveMentions []string
	if len(req.Notify) > 0 && !req.Silent {
		for _, n := range req.Notify {
			if nn := normalizeMemberName(n); nn != "" && !slices.Contains(effectiveMentions, nn) {
				effectiveMentions = append(effectiveMentions, nn)
			}
		}
	} else {
		effectiveMentions = proseMentions
	}

	if !req.Silent {
		m.refreshCodexRouting()
	}
	taskName := sanitizeName(req.TaskName)
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	if mem := ls.aggregate.Member(caller); mem != nil {
		if gErr := checkMemberCursorGuard(mem.Name, "record board post", ls.cursorGuardLocked(mem, taskName, mem.Role == RoleVerifier)); gErr != nil {
			ls.mu.Unlock()
			return nil, gErr
		}
	}
	receipt, err := ls.coordinateLocked(&ls.mu, localCommand{Op: "board_post", From: caller, Request: req}, req.CallerConvID, nil)
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	now := m.nowForLineage().UTC()
	mem := ls.aggregate.Member(caller)
	if mem == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("member @%s is not enrolled", caller)
	}
	if _, pErr := ls.aggregate.RecordBoardPostGuarded(lifecycle.ObserveEnrollment(mem), now, ls.cursorGuardLocked(mem, taskName, mem.Role == RoleVerifier)); pErr != nil {
		ls.mu.Unlock()
		return nil, pErr
	}
	effectiveTTL, recordTTL, downgradeSilent := ls.resolveThreadTTLLocked(threadID, req.TTLHops, req.Silent, intent)
	effectiveSilent := req.Silent || downgradeSilent
	urgentPeer := !effectiveSilent && (intent == BoardIntentRequestReply || intent == BoardIntentCritique) && effectiveTTL > 0

	if effectiveSilent && len(req.Notify) > 0 {
		// When auto-downgraded to silent (ttl_hops == 0), preserve prose mentions on the record but skip wakes.
		effectiveMentions = proseMentions
	}

	var meta map[string]string
	setMeta := func(k, v string) {
		if v == "" {
			return
		}
		if meta == nil {
			meta = make(map[string]string)
		}
		meta[k] = v
	}
	setMeta("channel", channel)
	setMeta("thread_id", threadID)
	setMeta("intent", intent)
	if recordTTL {
		setMeta("ttl_hops", strconv.Itoa(effectiveTTL))
	}
	if effectiveSilent {
		setMeta("silent", "true")
		if downgradeSilent && !req.Silent {
			setMeta("ttl_exhausted", "true")
		}
	} else if len(req.Notify) > 0 {
		setMeta("notify", strings.Join(effectiveMentions, ","))
	}

	swarmID := ls.aggregate.SwarmID()
	nextSeq := ls.aggregate.BoardSeq() + 1
	var wakes []wakeRequest
	rateLimitedAny := false
	if !effectiveSilent {
		broadcast := slices.Contains(effectiveMentions, "all")
		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.Name == caller || mem.State == MemberStateKilled {
				continue
			}
			var shouldWake bool
			if len(req.Notify) > 0 {
				shouldWake = broadcast || slices.Contains(effectiveMentions, mem.Name)
			} else {
				mentioned := broadcast || slices.Contains(effectiveMentions, mem.Name)
				shouldWake = mentioned || mem.WakeMode == WakeModeAny
			}
			if !shouldWake {
				continue
			}
			if !m.allowPeerWakeLocked(ls, caller, mem.Name, now) {
				rateLimitedAny = true
				continue
			}
			if IsDispatchableWorkerRole(mem.Role) {
				_, _ = m.maybeAnnealEligibleWorkerLocked(ls, mem, sanitizeName(req.TaskName), 0)
			}
			wakes = append(wakes, wakeRequest{
				swarmID:    swarmID,
				memberName: mem.Name,
				convID:     mem.ConversationID,
				modelEnum:  mem.ModelEnum,
				seq:        nextSeq,
				reason:     fmt.Sprintf("@%s posted #%d: %s", caller, nextSeq, truncateText(req.Text, 120)),
				urgentPeer: urgentPeer,
			})
		}
	}
	if rateLimitedAny {
		setMeta("wake_rate_limited", "true")
	}

	// Chat entries already name the author and action. Keep the verified
	// root without duplicating three more fields on every board message.
	if receipt.root != "" {
		setMeta("fari_root", receipt.root)
	}
	entryTTLHops := 0
	if recordTTL {
		entryTTLHops = effectiveTTL
	}
	entry, err := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindChat,
		Action:       "post",
		Author:       caller,
		Mentions:     effectiveMentions,
		TaskName:     sanitizeName(req.TaskName),
		AccordGateID: sanitizeName(req.AccordGateID),
		Channel:      channel,
		ThreadID:     threadID,
		Intent:       intent,
		TTLHops:      entryTTLHops,
		Text:         req.Text,
		Meta:         meta,
	})
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	for i := range wakes {
		wakes[i].seq = entry.Seq
	}
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(caller)
	m.scheduleDirtyFlushLocked(ls)
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	m.RecordMCPActivity(req.CallerConvID)
	return &entry, nil
}

// ReadBoardOptions configures filtered, unread-aware, compact/full/digest Two-Plane Board reads.
type ReadBoardOptions struct {
	SwarmID          string   `json:"swarm_id"`
	CallerConvID     string   `json:"caller_conv_id"`
	SinceSeq         uint64   `json:"since_seq,omitempty"`
	SinceSeqExplicit bool     `json:"-"`
	UnreadOnly       *bool    `json:"unread_only,omitempty"`
	Tail             *bool    `json:"tail,omitempty"`
	Author           string   `json:"author,omitempty"`
	TaskName         string   `json:"task_name,omitempty"`
	AccordGateID     string   `json:"accord_gate_id,omitempty"`
	Channel          string   `json:"channel,omitempty"`
	ThreadID         string   `json:"thread_id,omitempty"`
	Intent           string   `json:"intent,omitempty"`
	Kinds            []string `json:"kinds,omitempty"`   // chat | commitment | system
	Actions          []string `json:"actions,omitempty"` // post | work_reported | witness_reviewed | ...
	Mention          string   `json:"mention,omitempty"` // "me" or member name
	Format           string   `json:"format,omitempty"`  // compact (default) | full | digest
	IncludePreview   int      `json:"include_preview,omitempty"`
	Limit            int      `json:"limit,omitempty"` // default 50, max 1000
}

// BoardWindowResult describes a bounded slice of Two-Plane board entries along
// with pagination, truncation, format/digest, and read-cursor advancement metadata.
type BoardWindowResult struct {
	Entries          []BoardEntry `json:"entries"`
	HeadSeq          uint64       `json:"head_seq"`
	Mode             string       `json:"mode"` // "tail" | "forward"
	Format           string       `json:"format,omitempty"`
	UnreadOnly       bool         `json:"unread_only,omitempty"`
	AppliedSinceSeq  uint64       `json:"applied_since_seq,omitempty"`
	TailRequested    bool         `json:"tail_requested"`
	TotalMatching    int          `json:"total_matching"`
	Truncated        bool         `json:"truncated"`
	HasMore          bool         `json:"has_more"`
	OmittedCount     int          `json:"omitted_count"`
	OmittedBeforeSeq uint64       `json:"omitted_before_seq"`
	NextSinceSeq     uint64       `json:"next_since_seq"`
	CursorAdvanced   bool         `json:"cursor_advanced"`
	Digest           *BoardDigest `json:"digest,omitempty"`
}

// ReadBoard returns board entries after sinceSeq (optionally filtered) and advances caller's
// read cursor only on unfiltered reads.
func (m *Manager) ReadBoard(swarmID, callerConvID string, sinceSeq uint64, filterAuthor, filterTask, filterAccord string, limit int) ([]BoardEntry, uint64, error) {
	return m.ReadBoardWindow(swarmID, callerConvID, sinceSeq, filterAuthor, filterTask, filterAccord, limit, false)
}

// ReadBoardWindow returns board entries after sinceSeq (or the latest `limit` matching
// entries when tail=true and sinceSeq==0) as a backward-compatible wrapper around ReadBoardWindowMeta.
func (m *Manager) ReadBoardWindow(swarmID, callerConvID string, sinceSeq uint64, filterAuthor, filterTask, filterAccord string, limit int, tail bool) ([]BoardEntry, uint64, error) {
	res, err := m.ReadBoardWindowMeta(swarmID, callerConvID, sinceSeq, filterAuthor, filterTask, filterAccord, limit, tail)
	if err != nil {
		var head uint64
		if res != nil {
			head = res.HeadSeq
		}
		return nil, head, err
	}
	return res.Entries, res.HeadSeq, nil
}

// ReadBoardWindowMeta preserves exact 8-argument backward compatibility (default limit=200, format="full", unread_only=false).
func (m *Manager) ReadBoardWindowMeta(swarmID, callerConvID string, sinceSeq uint64, filterAuthor, filterTask, filterAccord string, limit int, tail bool) (*BoardWindowResult, error) {
	if limit <= 0 {
		limit = 200
	}
	unreadFalse := false
	tailCopy := tail
	return m.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:          swarmID,
		CallerConvID:     callerConvID,
		SinceSeq:         sinceSeq,
		SinceSeqExplicit: true,
		UnreadOnly:       &unreadFalse,
		Tail:             &tailCopy,
		Author:           filterAuthor,
		TaskName:         filterTask,
		AccordGateID:     filterAccord,
		Format:           "full",
		Limit:            limit,
	})
}

// ReadBoardWithOptions provides the upgraded Two-Plane Board query engine supporting
// unread_only defaults (when caller LastReadSeq > 0), kind/action/mention filters,
// format=compact|full|digest, and optional verified artifact previews on work_reported cards.
func (m *Manager) ReadBoardWithOptions(opts ReadBoardOptions) (*BoardWindowResult, error) {
	ls, err := m.getLiveShallow(opts.SwarmID)
	if err != nil {
		return nil, err
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = defaultReadOptionsLimit
	} else if limit > 1000 {
		limit = 1000
	}
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	if format == "" {
		format = "compact"
	}
	switch format {
	case "compact", "full", "digest":
	default:
		return nil, fmt.Errorf("invalid board format %q (want compact, full, or digest)", opts.Format)
	}

	filterAuthor := strings.TrimSpace(opts.Author)
	filterTask := strings.TrimSpace(opts.TaskName)
	filterAccord := strings.TrimSpace(opts.AccordGateID)
	filterChannel := normalizeChannelName(opts.Channel)
	filterThread := normalizeThreadID(opts.ThreadID)
	filterIntent := strings.ToLower(strings.TrimSpace(opts.Intent))
	filterMention := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.Mention), "@"))
	var filterKinds []string
	for _, k := range opts.Kinds {
		if ck := strings.ToLower(strings.TrimSpace(k)); ck != "" {
			filterKinds = append(filterKinds, ck)
		}
	}
	var filterActions []string
	for _, a := range opts.Actions {
		if ca := strings.ToLower(strings.TrimSpace(a)); ca != "" {
			filterActions = append(filterActions, ca)
		}
	}
	unfiltered := filterAuthor == "" && filterTask == "" && filterAccord == "" &&
		filterChannel == "" && filterThread == "" && filterIntent == "" &&
		len(filterKinds) == 0 && len(filterActions) == 0 && filterMention == ""

	// Take RLock ONLY when we will not advance caller cursor AND (SQLite-backed || boardCache already hydrated);
	// otherwise take write Lock to safely hydrate boardCache or advance caller cursor.
	// ls.sqlState is immutable after construction (set before ls is published to Manager.swarms).
	usedRLock := false
	for {
		if ls.sqlState != nil || ls.boardLoadedAtomic.Load() {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() && (ls.sqlState != nil || ls.boardLoaded) {
				usedRLock = true
				break
			}
			needHydrate := !ls.aggregate.Hydrated()
			ls.mu.RUnlock()
			if !needHydrate {
				ls.mu.Lock()
				if ls.aggregate.Hydrated() {
					usedRLock = false
					break
				}
				ls.mu.Unlock()
			}
		} else {
			ls.mu.Lock()
			if ls.aggregate.Hydrated() {
				usedRLock = false
				break
			}
			ls.mu.Unlock()
		}
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			return nil, err
		}
	}
	resolveMemberCursor := func() (*MemberRecord, bool, uint64) {
		var mem *MemberRecord
		if opts.CallerConvID != "" {
			for _, cand := range ls.aggregate.Members() {
				if cand.ConversationID == opts.CallerConvID {
					mem = cand
					break
				}
			}
		}
		unread := false
		if opts.UnreadOnly != nil {
			unread = *opts.UnreadOnly
		} else if !opts.SinceSeqExplicit && opts.SinceSeq == 0 && opts.Tail == nil && mem != nil && mem.LastReadSeq > 0 {
			unread = true
		}
		since := opts.SinceSeq
		if unread && mem != nil && mem.LastReadSeq > since {
			since = mem.LastReadSeq
		}
		return mem, unread, since
	}
	headSeq := ls.aggregate.BoardSeq()
	callerMem, unreadOnly, sinceSeq := resolveMemberCursor()
	if filterMention == "me" && callerMem != nil {
		filterMention = callerMem.Name
	}

	if usedRLock && unfiltered && callerMem != nil {
		mightAdvanceCursor := headSeq > callerMem.LastReadSeq ||
			headSeq > callerMem.LastSeenPromptSeq ||
			callerMem.PendingWakeSeq != 0
		if mightAdvanceCursor {
			ls.mu.RUnlock()
			ls.mu.Lock()
			usedRLock = false
			if err := m.ensureStateLocked(ls); err != nil {
				ls.mu.Unlock()
				return nil, err
			}
			headSeq = ls.aggregate.BoardSeq()
			callerMem, unreadOnly, sinceSeq = resolveMemberCursor()
		}
	}
	unlockBoard := func() {
		if usedRLock {
			ls.mu.RUnlock()
		} else {
			ls.mu.Unlock()
		}
	}

	tailRequested := false
	if opts.Tail != nil {
		tailRequested = *opts.Tail
	} else if !unreadOnly && sinceSeq == 0 && !opts.SinceSeqExplicit {
		tailRequested = true
	}

	mode := "forward"
	if tailRequested && sinceSeq == 0 && !unreadOnly {
		mode = "tail"
	}

	if !usedRLock && !ls.boardLoaded && ls.sqlState == nil {
		if _, err := ls.readBoardLocked(); err != nil {
			unlockBoard()
			return &BoardWindowResult{HeadSeq: headSeq}, err
		}
	}

	boardFilter := views.BoardFilter{SinceSeq: sinceSeq, Author: filterAuthor, Task: filterTask, Accord: filterAccord, Channel: filterChannel, Thread: filterThread, Intent: filterIntent, Mention: filterMention, Kinds: filterKinds, Actions: filterActions}

	cacheLen := len(ls.boardCache)
	cacheComplete := ls.boardLoaded && uint64(cacheLen) >= headSeq
	var cacheMinSeq uint64
	if cacheLen > 0 {
		cacheMinSeq = ls.boardCache[0].Seq
	}
	canServeFromCache := cacheComplete
	if !canServeFromCache && ls.boardLoaded && unfiltered && format != "digest" {
		if mode == "tail" && limit <= cacheLen {
			canServeFromCache = true
		} else if mode == "forward" && (sinceSeq >= headSeq || (cacheLen > 0 && cacheMinSeq > 0 && sinceSeq >= cacheMinSeq-1)) {
			canServeFromCache = true
		}
	}

	var out []BoardEntry
	var digest *BoardDigest
	totalMatching := 0
	var lastMatchedSeq uint64

	if canServeFromCache && !cacheComplete {
		// Unfiltered tail/recent-forward fast path directly from the authoritative 512-entry LRU boardCache.
		if mode == "tail" {
			totalMatching = int(headSeq)
			start := cacheLen - limit
			if start < 0 {
				start = 0
			}
			out = make([]BoardEntry, 0, cacheLen-start)
			for i := start; i < cacheLen; i++ {
				out = append(out, cloneBoardEntry(ls.boardCache[i]))
			}
		} else if sinceSeq < headSeq {
			startIdx := sort.Search(cacheLen, func(i int) bool { return ls.boardCache[i].Seq > sinceSeq })
			totalMatching = cacheLen - startIdx
			endIdx := startIdx + limit
			if endIdx > cacheLen {
				endIdx = cacheLen
			}
			out = make([]BoardEntry, 0, endIdx-startIdx)
			for i := startIdx; i < endIdx; i++ {
				out = append(out, cloneBoardEntry(ls.boardCache[i]))
			}
		}
	} else {
		var all []BoardEntry
		if canServeFromCache {
			all = ls.boardCache
		} else if ls.sqlState != nil {
			pageQ := BoardPageQuery{
				SinceSeq:     sinceSeq,
				TaskName:     filterTask,
				Kinds:        filterKinds,
				Actions:      filterActions,
				Channel:      filterChannel,
				ThreadID:     filterThread,
				Intent:       filterIntent,
				AccordGateID: filterAccord,
				Author:       filterAuthor,
				Tail:         mode == "tail",
			}
			lease, lErr := ls.sqlState.acquireLease()
			if lErr != nil {
				unlockBoard()
				return &BoardWindowResult{HeadSeq: headSeq}, lErr
			}
			releaseSQLBoardLease := func() {
				_ = lease.Release()
				m.closeColdSwarmDBIfUnpinned(ls)
			}
			if filterMention == "" && format == "digest" {
				dc, dErr := ls.sqlState.DigestBoardWithLease(lease, pageQ)
				var mentionCands []BoardEntry
				var mErr error
				if dErr == nil && callerMem != nil {
					mentionCands, mErr = ls.sqlState.QueryBoardMentionsWithLease(lease, pageQ, callerMem.Name)
				}
				releaseSQLBoardLease()
				if dErr != nil {
					unlockBoard()
					return &BoardWindowResult{HeadSeq: headSeq}, dErr
				}
				if mErr != nil {
					unlockBoard()
					return &BoardWindowResult{HeadSeq: headSeq}, mErr
				}
				digest = &BoardDigest{
					KindCounts:   dc.ByKind,
					ActionCounts: dc.ByKindAction,
				}
				totalMatching = dc.Total
				lastMatchedSeq = dc.LatestSeq
				if callerMem != nil {
					for _, e := range mentionCands {
						if !boardFilter.Matches(e) {
							continue
						}
						if e.Author != callerMem.Name && (slices.Contains(e.Mentions, callerMem.Name) || slices.Contains(e.Mentions, "all")) {
							cp := cloneBoardEntry(e)
							cp.Text = truncateText(cp.Text, defaultCompactBoardCap)
							digest.MentionsForMe = append(digest.MentionsForMe, cp)
						}
					}
					if len(digest.MentionsForMe) > limit {
						digest.MentionsForMe = digest.MentionsForMe[len(digest.MentionsForMe)-limit:]
					}
					digest.PendingActions = ls.describePendingActionsLocked(callerMem)
				}
				out = []BoardEntry{}
				goto afterBoardQuery
			}
			if filterMention == "" && format != "digest" {
				pageQ.Limit = limit
				entries, qErr := ls.sqlState.QueryBoardWithLease(lease, pageQ)
				var cnt int
				var cErr error
				if qErr == nil {
					cnt, cErr = ls.sqlState.CountBoardWithLease(lease, pageQ)
				}
				releaseSQLBoardLease()
				if qErr != nil {
					unlockBoard()
					return &BoardWindowResult{HeadSeq: headSeq}, qErr
				}
				if cErr != nil {
					unlockBoard()
					return &BoardWindowResult{HeadSeq: headSeq}, cErr
				}
				out = make([]BoardEntry, len(entries))
				for i := range entries {
					out[i] = cloneBoardEntry(entries[i])
				}
				totalMatching = cnt
				goto afterBoardQuery
			}
			entries, qErr := ls.sqlState.QueryBoardWithLease(lease, pageQ)
			releaseSQLBoardLease()
			if qErr != nil {
				unlockBoard()
				return &BoardWindowResult{HeadSeq: headSeq}, qErr
			}
			all = entries
		} else {
			stStore := ls.ensureStateStoreLocked()
			pageQ := BoardPageQuery{
				SinceSeq:     sinceSeq,
				TaskName:     filterTask,
				Kinds:        filterKinds,
				Actions:      filterActions,
				Channel:      filterChannel,
				ThreadID:     filterThread,
				Intent:       filterIntent,
				AccordGateID: filterAccord,
				Author:       filterAuthor,
			}
			entries, qErr := stStore.QueryBoard(pageQ)
			if qErr != nil {
				unlockBoard()
				return &BoardWindowResult{HeadSeq: headSeq}, qErr
			}
			all = entries
		}

		callerName := ""
		if callerMem != nil {
			callerName = callerMem.Name
		}
		out, digest, totalMatching, lastMatchedSeq = views.QueryBoard(all, boardFilter, mode, format, limit, callerName, defaultCompactBoardCap)
		if digest != nil && callerMem != nil {
			digest.PendingActions = ls.describePendingActionsLocked(callerMem)
		}

	}

afterBoardQuery:
	if out == nil {
		out = []BoardEntry{}
	}
	if format == "compact" {
		for i := range out {
			out[i].Text = truncateText(out[i].Text, defaultCompactBoardCap)
		}
	}

	omittedCount := totalMatching - len(out)
	if format == "digest" {
		omittedCount = 0
	}
	if omittedCount < 0 {
		omittedCount = 0
	}
	truncated := omittedCount > 0
	hasMore := mode == "forward" && truncated

	var omittedBeforeSeq uint64
	if mode == "tail" && truncated && len(out) > 0 {
		omittedBeforeSeq = out[0].Seq
	}

	nextSinceSeq := sinceSeq
	if format == "digest" && lastMatchedSeq > nextSinceSeq {
		nextSinceSeq = lastMatchedSeq
	} else if len(out) > 0 {
		nextSinceSeq = out[len(out)-1].Seq
	}

	cursorAdvanced := false
	if !usedRLock && unfiltered && callerMem != nil {
		var targetSeq uint64
		switch {
		case mode == "tail":
			targetSeq = headSeq
		case format == "digest":
			if lastMatchedSeq > 0 {
				targetSeq = lastMatchedSeq
			} else if sinceSeq >= headSeq {
				targetSeq = headSeq
			}
		case len(out) > 0:
			targetSeq = out[len(out)-1].Seq
		case sinceSeq >= headSeq:
			targetSeq = headSeq
		}
		if targetSeq > 0 {
			changed, pendingCleared := ls.aggregate.AdvanceReadCursor(lifecycle.ObserveEnrollment(callerMem), targetSeq)
			if changed {
				cursorAdvanced = true
				// Coalesced async dirty flush (cursor-only SQLite UPDATE when only read/seen seqs changed).
				if pendingCleared {
					m.markDirtyMemberLocked(ls, callerMem.Name)
				} else {
					m.markDirtyCursorLocked(ls, callerMem.Name)
				}
			}
		}
	}
	unlockBoard()

	// Optional verified artifact preview on work_reported cards (lock-free disk read).
	if opts.IncludePreview > 0 && len(out) > 0 {
		if arts, aErr := m.ensureArtifacts(ls); aErr == nil && arts != nil {
			for i := range out {
				if out[i].Action == "work_reported" && out[i].Digest != "" {
					if raw, rErr := arts.GetByDigest(out[i].Digest); rErr == nil {
						preview := utf8Prefix(string(raw), opts.IncludePreview)
						if out[i].Meta == nil {
							out[i].Meta = make(map[string]string)
						}
						out[i].Meta["artifact_preview"] = preview
					}
				}
			}
		}
	}

	m.RecordMCPActivity(opts.CallerConvID)
	return &BoardWindowResult{
		Entries:          out,
		HeadSeq:          headSeq,
		Mode:             mode,
		Format:           format,
		UnreadOnly:       unreadOnly,
		AppliedSinceSeq:  sinceSeq,
		TailRequested:    tailRequested,
		TotalMatching:    totalMatching,
		Truncated:        truncated,
		HasMore:          hasMore,
		OmittedCount:     omittedCount,
		OmittedBeforeSeq: omittedBeforeSeq,
		NextSinceSeq:     nextSinceSeq,
		CursorAdvanced:   cursorAdvanced,
		Digest:           digest,
	}, nil
}

func (ls *liveSwarm) describePendingActionsLocked(mem *MemberRecord) []string {
	var actions []string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if t.Status == TaskStatusActive && t.Assignee == mem.Name {
			actions = append(actions, fmt.Sprintf("active_lease:%s(g%d)", t.Name, t.Generation))
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
				actions = append(actions, fmt.Sprintf("pending_review:%s", t.Name))
			}
		}
		if mem.Name == RoleCoordinator && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
			actions = append(actions, fmt.Sprintf("pending_resolve:%s", t.Name))
		}
	}
	for _, gid := range ls.aggregate.Accords().Order() {
		ac := ls.aggregate.Accords().Record(gid)
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
			if checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), ac) != nil {
				continue
			}
			if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
				actions = append(actions, fmt.Sprintf("open_accord:%s", ac.GateID))
			}
		}
	}
	return actions
}

// collectPendingWorkLocked inspects all pending actionable work for mem under ls.mu.Lock().
func (ls *liveSwarm) collectPendingWorkLocked(mem *MemberRecord) (*PendingWork, uint64) {
	pw := &PendingWork{}
	// A swarm-wide hold (paused) defers reviews and resolutions, so they must not block
	// members (including @coordinator) from parking via nex_wait.
	paused := ls.aggregate.Paused()
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if t.Status == TaskStatusActive && t.Assignee == mem.Name {
			pw.ActiveTasks = append(pw.ActiveTasks, t.Name)
		}
		if paused {
			continue
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
				dig, slot, _ := primaryTaskArtifact(t)
				var sz uint64
				if ref, ok := t.Artifacts[slot]; ok {
					sz = ref.Size
				}
				pw.PendingReviews = append(pw.PendingReviews, PendingReviewItem{
					TaskName:           t.Name,
					Assignee:           t.Assignee,
					Digest:             dig,
					Size:               sz,
					Summary:            truncateText(t.ReportSummary, 160),
					AcceptanceCriteria: formatWakeAcceptanceCriteria(ls, t.Name, t.AcceptanceCriteria, maxWakeTaskTextLen),
				})
			}
		}
		if mem.Name == RoleCoordinator && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
			pw.PendingResolves = append(pw.PendingResolves, t.Name)
		}
	}
	for _, gid := range ls.aggregate.Accords().Order() {
		ac := ls.aggregate.Accords().Record(gid)
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
			if checkProposalWindowBeforeVoteLocked(ls.aggregate.SwarmID(), ac) != nil {
				continue
			}
			if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
				optIDs := make([]string, 0, len(ac.Options))
				for _, o := range ac.Options {
					optIDs = append(optIDs, o.ID)
				}
				pw.OpenAccords = append(pw.OpenAccords, PendingAccordItem{
					GateID:  ac.GateID,
					Privacy: string(ac.Privacy),
					Purpose: truncateText(ac.Purpose, 160),
					Options: optIDs,
				})
			}
		}
	}

	var maxMentionSeq uint64
	if ls.aggregate.BoardSeq() > mem.LastReadSeq {
		if entries, err := ls.readBoardLocked(); err == nil {
			startIdx := 0
			if mem.LastReadSeq > 0 && len(entries) > 0 {
				startIdx = sort.Search(len(entries), func(i int) bool { return entries[i].Seq > mem.LastReadSeq })
			}
			for i := startIdx; i < len(entries); i++ {
				e := entries[i]
				if e.Seq <= mem.LastReadSeq || e.Author == mem.Name {
					continue
				}
				if e.Meta != nil && e.Meta["silent"] == "true" {
					continue
				}
				// Check actionable direct @caller chat mentions, system dispatch/restart hazards,
				// unread task_claimed assignments/re-leases still active on mem, and unread
				// rejected task_finalized entries targeting mem (ignoring member_spawned/accepts).
				isMention := slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all")
				isActionable := ((e.Kind == BoardKindChat && e.Action == "post") || (e.Kind == BoardKindSystem && isActionableSystemHazardAction(e.Action))) && isMention
				if !isActionable && !paused && e.Kind == BoardKindCommitment {
					isActionable = ls.isActionableClaimedEntryLocked(mem, e) || ls.isActionableRejectedFinalizedEntryLocked(mem, e)
				}
				if isActionable {
					pw.UnreadMentions = append(pw.UnreadMentions, PendingMentionItem{
						Seq:      e.Seq,
						Kind:     e.Kind,
						Action:   e.Action,
						Author:   e.Author,
						TaskName: e.TaskName,
						Text:     truncateText(e.Text, 240),
					})
					if e.Seq > maxMentionSeq {
						maxMentionSeq = e.Seq
					}
				}
			}
		}
	}
	return pw, maxMentionSeq
}

func (ls *liveSwarm) isActionableClaimedEntryLocked(mem *MemberRecord, e BoardEntry) bool {
	if mem == nil || e.Action != "task_claimed" || e.Author == mem.Name || !slices.Contains(e.Mentions, mem.Name) {
		return false
	}
	t := ls.aggregate.Task(e.TaskName)
	if t == nil || t.Status != TaskStatusActive || t.Assignee != mem.Name || ls.hasActiveChildSwarmLocked(t) {
		return false
	}
	if genStr := strings.TrimSpace(e.Meta["generation"]); genStr != "" && genStr != strconv.FormatUint(t.Generation, 10) {
		return false
	}
	return true
}

func isRejectedTaskFinalizedEntry(e BoardEntry) bool {
	if e.Action != "task_finalized" {
		return false
	}
	if e.Meta != nil {
		out := strings.ToLower(strings.TrimSpace(e.Meta["outcome"]))
		st := strings.ToLower(strings.TrimSpace(e.Meta["status"]))
		if out != "" || st != "" {
			return out == "rejected" || out == "reject" || st == "rejected"
		}
	}
	return strings.Contains(strings.ToUpper(e.Text), "-> REJECTED")
}

func (ls *liveSwarm) isActionableRejectedFinalizedEntryLocked(mem *MemberRecord, e BoardEntry) bool {
	if mem == nil || e.Author == mem.Name || !slices.Contains(e.Mentions, mem.Name) || !isRejectedTaskFinalizedEntry(e) {
		return false
	}
	t := ls.aggregate.Task(e.TaskName)
	if t == nil {
		return true
	}
	switch t.Status {
	case TaskStatusRejected, TaskStatusUnclaimed, TaskStatusWaitingPaths:
		return true
	case TaskStatusActive:
		return t.Assignee == mem.Name
	default:
		return false
	}
}

func (ls *liveSwarm) nonDelegatedActiveTasksLocked(activeTasks []string) []string {
	var out []string
	for _, tn := range activeTasks {
		t := ls.aggregate.Task(tn)
		if t != nil && t.Status == TaskStatusActive && !ls.hasActiveChildSwarmLocked(t) {
			out = append(out, tn)
		}
	}
	return out
}

func memberWakeMode(requested, caller string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(requested))
	switch mode {
	case "":
		if caller == RoleCoordinator {
			return WakeModeEvents, nil
		}
		return WakeModeMentions, nil
	case WakeModeMentions, WakeModeEvents, WakeModeAny:
		return mode, nil
	default:
		return "", fmt.Errorf("invalid wake_mode %q (want mentions, events, or any)", requested)
	}
}

func (ls *liveSwarm) memberHasBoundWorkLocked(mem *MemberRecord, taskName string) bool {
	if ls == nil || mem == nil || !ls.aggregate.Hydrated() {
		return true
	}
	if len(ls.aggregate.ActiveAssignments(mem.Name)) > 0 {
		return true
	}
	if inf := ls.inFlightClaimByAssignee[mem.Name]; inf != "" {
		if t := ls.aggregate.Task(inf); t != nil && !IsTaskTerminalStatus(t.Status) {
			return true
		}
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
			continue
		}
		if slices.Contains(t.RequiredWitnesses, mem.Name) && !hasMemberReviewedTask(t, mem.Name) {
			return true
		}
	}
	if tn := sanitizeName(taskName); tn != "" {
		if t := ls.aggregate.Task(tn); t != nil && !IsTaskTerminalStatus(t.Status) {
			return true
		}
	}
	return false
}

// cursorGuardLocked wraps memberCursorGuardLocked for wait/post cursor
// transitions. When a non-verifier member has no bound tasks or reviews inside
// a child swarm whose inherited lineage scope is strictly read-only, evaluate
// the unbound read-only variant so wait/post transitions do not trip a spurious
// write-vs-read-only scope violation.
func (ls *liveSwarm) cursorGuardLocked(mem *MemberRecord, taskName string, isReview bool) lifecycle.MemberCursorGuard {
	guard := ls.memberCursorGuardLocked(mem, taskName, isReview)
	if guard.Allowed || mem == nil || mem.State == MemberStateKilled || isReview || mem.Role == RoleVerifier {
		return guard
	}
	if guard.Code != modelguide.OutcomeDenyExistingPolicy || EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassZeroToken {
		return guard
	}
	if ls.memberHasBoundWorkLocked(mem, taskName) {
		return guard
	}
	opt := ls.eligibilityOptionsForTaskLocked(mem, nil)
	if !inheritedScopeIsReadOnly(opt) {
		return guard
	}
	wantSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	dec := eligibilityForUnboundMember(mem, true, opt)
	return lifecycle.MemberCursorGuard{
		PolicySHA:         dec.PolicySHA,
		ExpectedPolicySHA: wantSHA,
		Code:              dec.Code,
		Reason:            nonEmpty(strings.TrimSpace(dec.Error), dec.Reason),
		Allowed:           dec.Allowed && wantSHA != "" && strings.TrimSpace(dec.PolicySHA) == wantSHA,
	}
}

func checkMemberCursorGuard(memberName, op string, guard lifecycle.MemberCursorGuard) error {
	gotSHA := strings.TrimSpace(guard.PolicySHA)
	wantSHA := strings.TrimSpace(guard.ExpectedPolicySHA)
	if wantSHA == "" || gotSHA == "" || gotSHA != wantSHA {
		return fmt.Errorf("cannot %s @%s: stale or missing eligibility policy digest (got=%q want=%q)", op, memberName, gotSHA, wantSHA)
	}
	if !guard.Allowed {
		detail := nonEmpty(strings.TrimSpace(guard.Reason), nonEmpty(strings.TrimSpace(guard.Code), "eligibility denied"))
		return fmt.Errorf("cannot %s @%s: %s", op, memberName, detail)
	}
	return nil
}

// CoordinatorWaitStatus inspects work and the board head together without parking
// the coordinator or advancing its board cursor. Codex uses this to keep the
// user-owned chat in the foreground while workers run.
func (m *Manager) CoordinatorWaitStatus(swarmID, callerConvID, wakeMode string) (*WaitResult, uint64, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, 0, err
	}
	mode, err := memberWakeMode(wakeMode, caller)
	if err != nil {
		return nil, 0, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(caller)
	if ls.depth != 0 || mem == nil || mem.Role != RoleCoordinator || mem.ConversationID != callerConvID {
		return nil, 0, errors.New("caller is not the root swarm coordinator")
	}
	if mem.WaitingExplicit {
		// A coordinator resuming from an earlier parked turn has the same
		// foreground ownership. Preserve unread board entries for its review.
		guard := ls.cursorGuardLocked(mem, "", mem.Role == RoleVerifier)
		mem, err = ls.aggregate.ApplyMemberWaitGuarded(lifecycle.MemberWaitCommand{
			Expected: lifecycle.ObserveEnrollment(mem), Decision: lifecycle.WaitBlocked,
			WakeMode: mode, Now: m.nowForLineage().UTC(),
		}, guard)
		if err != nil {
			return nil, 0, err
		}
		m.markDirtyLocked(ls)
	}
	pending, _ := ls.collectPendingWorkLocked(mem)
	return &WaitResult{MemberRecord: cloneMember(mem), PendingWork: pending}, ls.aggregate.BoardSeq(), nil
}

// MarkWait atomically checks for blocking pending actionable work (non-delegated active task
// leases when the swarm is not paused, reported/partially-reviewed witness tasks, settleable
// coordinator resolves, uncast open Accord ballots, or unread direct @caller mentions including
// active task_claimed assignments and rejected task_finalized notices). Delegated active leases
// awaiting an active child swarm park cleanly at zero tokens. Pass
// WaitOptions{AllowParkWithActiveLease: true} via MarkWaitWithOptions to park intentionally
// while holding a non-delegated active lease.
func (m *Manager) MarkWait(swarmID, callerConvID, wakeMode string) (*WaitResult, error) {
	return m.MarkWaitWithOptions(swarmID, callerConvID, wakeMode, WaitOptions{})
}

func normalizeWaitOptions(opts WaitOptions) (WaitOptions, error) {
	out := opts
	out.BlockedOnPkg = strings.TrimSpace(opts.BlockedOnPkg)
	out.BlockedOnTask = sanitizeName(opts.BlockedOnTask)
	out.BlockedOnMember = strings.TrimPrefix(strings.TrimSpace(opts.BlockedOnMember), "@")
	if out.MaxWaitSec < 0 {
		return WaitOptions{}, fmt.Errorf("max_wait_sec must be non-negative (got %d)", out.MaxWaitSec)
	}
	if out.BlockedOnPkg != "" {
		if _, err := swarmruntime.NormalizeGoPkgTarget(out.BlockedOnPkg); err != nil {
			return WaitOptions{}, err
		}
	}
	if out.AllowParkWithActiveLease && out.MaxWaitSec == 0 {
		out.MaxWaitSec = model.DefaultMaxWaitActiveLeaseSec
	}
	return out, nil
}

func formatWaitBarrierReason(opts WaitOptions) string {
	var parts []string
	if opts.BlockedOnPkg != "" {
		parts = append(parts, "pkg="+opts.BlockedOnPkg)
	}
	if opts.BlockedOnTask != "" {
		parts = append(parts, "task="+opts.BlockedOnTask)
	}
	if opts.BlockedOnMember != "" {
		parts = append(parts, "member=@"+opts.BlockedOnMember)
	}
	if opts.MaxWaitSec > 0 {
		parts = append(parts, fmt.Sprintf("max_wait_sec=%d", opts.MaxWaitSec))
	}
	return strings.Join(parts, " ")
}

func (m *Manager) MarkWaitWithOptions(swarmID, callerConvID, wakeMode string, opts WaitOptions) (*WaitResult, error) {
	normOpts, err := normalizeWaitOptions(opts)
	if err != nil {
		return nil, err
	}
	opts = normOpts
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	mode, err := memberWakeMode(wakeMode, caller)
	if err != nil {
		return nil, err
	}

	if caller != RoleCoordinator {
		m.refreshCodexRouting()
	}
	refuseBlockingLocked := func(mem *MemberRecord, pending *PendingWork, maxMentionSeq uint64, now time.Time) (*WaitResult, error) {
		// Refuse to park! Never set WaitingExplicit=true and never swallow unread entries beyond what we return.
		guard := ls.cursorGuardLocked(mem, "", mem.Role == RoleVerifier)
		updated, err := ls.aggregate.ApplyMemberWaitGuarded(lifecycle.MemberWaitCommand{Expected: lifecycle.ObserveEnrollment(mem), Decision: lifecycle.WaitBlocked, WakeMode: mode, MentionSeq: maxMentionSeq, Now: now}, guard)
		if err != nil {
			eff := ls.takePostUnlockEffectsLocked()
			ls.mu.Unlock()
			m.runPostUnlockEffects(eff)
			return nil, err
		}
		m.markDirtyLocked(ls)
		cp := cloneMember(updated)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)

		var parts []string
		if len(pending.BlockingActiveTasks) > 0 {
			parts = append(parts, fmt.Sprintf("%d non-delegated active lease(s): %s (submit via nex_work_report or pass allow_park_with_active_lease=true)", len(pending.BlockingActiveTasks), strings.Join(pending.BlockingActiveTasks, ", ")))
		}
		if len(pending.PendingReviews) > 0 {
			names := make([]string, len(pending.PendingReviews))
			for i, pr := range pending.PendingReviews {
				names[i] = pr.TaskName
			}
			parts = append(parts, fmt.Sprintf("%d pending witness review(s): %s", len(names), strings.Join(names, ", ")))
		}
		if len(pending.PendingResolves) > 0 {
			parts = append(parts, fmt.Sprintf("%d reviewed task(s) ready to resolve: %s", len(pending.PendingResolves), strings.Join(pending.PendingResolves, ", ")))
		}
		if len(pending.OpenAccords) > 0 {
			gids := make([]string, len(pending.OpenAccords))
			for i, oa := range pending.OpenAccords {
				gids[i] = oa.GateID
			}
			parts = append(parts, fmt.Sprintf("%d open Accord ballot(s): %s", len(gids), strings.Join(gids, ", ")))
		}
		if len(pending.UnreadMentions) > 0 {
			parts = append(parts, fmt.Sprintf("%d unread @%s mention(s)", len(pending.UnreadMentions), caller))
		}
		m.RecordMCPActivity(callerConvID)
		return &WaitResult{
			MemberRecord: cp,
			Parked:       false,
			Reason:       "refused to park — pending actionable work exists: " + strings.Join(parts, "; "),
			PendingWork:  pending,
		}, nil
	}
	collectPendingForWaitLocked := func(mem *MemberRecord) (*PendingWork, uint64) {
		pw, maxSeq := ls.collectPendingWorkLocked(mem)
		if !opts.AllowParkWithActiveLease && !ls.aggregate.Paused() {
			pw.BlockingActiveTasks = ls.nonDelegatedActiveTasksLocked(pw.ActiveTasks)
		}
		return pw, maxSeq
	}

	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	mem := ls.aggregate.Member(caller)
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("member @%s is killed", caller)
	}
	pending, maxMentionSeq := collectPendingForWaitLocked(mem)
	now := m.nowForLineage().UTC()
	if pending.HasBlocking() {
		return refuseBlockingLocked(mem, pending, maxMentionSeq, now)
	}

	// Prevent @coordinator from parking forever if all tasks already reached terminal state under AutoSettle
	// (or only rejected tasks remain with no active/pending work to advance them), unless open Accords remain (bb-22b).
	if caller == RoleCoordinator && ls.aggregate.AutoSettle() && !ls.hasOpenAccordsLocked() {
		var reason string
		if ls.allTasksTerminalLocked() {
			eff := ls.aggregate.EffectiveTaskStats()
			reason = fmt.Sprintf("SWARM COMPLETE: all %d/%d tasks are already terminal -- inspect outputs and close via nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)", eff.EffectiveTotal, eff.EffectiveTotal)
		} else if rejected, _ := ls.unresolvedRejectedOnlyLocked(); len(rejected) > 0 {
			reason = fmt.Sprintf("SWARM NEEDS ATTENTION: no active or pending tasks remain; %d rejected task(s) await action (%s) -- revise/reclaim via nex_task_mutate(action=\"update\") + nex_task_claim, supersede/cancel via nex_task_resolve, or close via nex_worker_manage(action=\"finish\", status=\"completed\"|\"cancelled\", kill_members=true)", len(rejected), strings.Join(rejected, ", "))
		}
		if reason != "" {
			guard := ls.cursorGuardLocked(mem, "", mem.Role == RoleVerifier)
			mem, err = ls.aggregate.ApplyMemberWaitGuarded(lifecycle.MemberWaitCommand{Expected: lifecycle.ObserveEnrollment(mem), Decision: lifecycle.WaitWorkReady, WakeMode: mode, Now: now}, guard)
			if err != nil {
				ls.mu.Unlock()
				return nil, err
			}
			m.markDirtyLocked(ls)
			cp := cloneMember(mem)
			ls.mu.Unlock()
			m.RecordMCPActivity(callerConvID)
			return &WaitResult{
				MemberRecord: cp,
				Parked:       false,
				Reason:       reason,
				PendingWork:  pending,
			}, nil
		}
	}

	// Under AutoDispatch, a free worker attempting to park immediately steals any ready,
	// non-conflicting task matching its pool in the same tool call (zero park/wake latency).
	var autoPauseWakes []wakeRequest
	if !ls.aggregate.Paused() && ls.aggregate.AutoDispatch() && IsDispatchableWorkerRole(mem.Role) && len(pending.ActiveTasks) == 0 {
		if pw, pausedNow := m.maybeTriggerAutoPauseLocked(ls, false); pausedNow {
			autoPauseWakes = pw
		} else if cand := m.findAutoDispatchTaskForWorkerLocked(ls, mem); cand != nil {
			const maxStartEvalAttempts = 3
			var tried1, tried2 string
			unlockedForStartEval := false
			for attempt := 0; m.dynamicModel != nil && attempt < maxStartEvalAttempts; attempt++ {
				if cand.Name == tried1 || cand.Name == tried2 {
					break
				}
				if !m.dynamicModel.needsStartEvalLocked(ls, cand, mem) {
					break
				}
				if m.dynamicModel.hasPreparedStartLocked(ls.aggregate.SwarmID(), cand.Name, mem.Name, cand.Generation) {
					break
				}
				if tried1 == "" {
					tried1 = cand.Name
				} else {
					tried2 = cand.Name
				}
				evalSwarmID := ls.aggregate.SwarmID()
				candName := cand.Name
				unlockedForStartEval = true
				ls.mu.Unlock()
				_, _ = m.dynamicModel.EvaluateTaskStart(context.Background(), evalSwarmID, candName, caller)
				m.refreshChildEligibilitySnapshot(ls)
				ls.mu.Lock()
				if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
					eff := ls.takePostUnlockEffectsLocked()
					ls.mu.Unlock()
					m.runPostUnlockEffects(eff)
					return nil, fmt.Errorf("swarm %q is no longer active", ls.swarmID)
				}
				mem = ls.aggregate.Member(caller)
				if mem == nil || mem.State == MemberStateKilled {
					eff := ls.takePostUnlockEffectsLocked()
					ls.mu.Unlock()
					m.runPostUnlockEffects(eff)
					return nil, fmt.Errorf("member @%s is no longer active", caller)
				}
				if ls.aggregate.Paused() || ls.memberHasActiveTaskLeaseLocked(mem.Name, "") {
					cand = nil
					break
				}
				cand = m.findAutoDispatchTaskForWorkerLocked(ls, mem)
				if cand == nil {
					break
				}
			}
			if unlockedForStartEval {
				now = m.nowForLineage().UTC()
				pending, maxMentionSeq = collectPendingForWaitLocked(mem)
				if pending.HasBlocking() {
					return refuseBlockingLocked(mem, pending, maxMentionSeq, now)
				}
				if len(pending.ActiveTasks) > 0 {
					cand = nil
				}
			}
			var (
				claimed  *TaskRecord
				claimErr error
			)
			if cand != nil {
				claimed, _, claimErr = m.claimTaskLocked(ls, RoleCoordinator, ClaimTaskRequest{
					SwarmID:      ls.aggregate.SwarmID(),
					TaskName:     cand.Name,
					Assignee:     mem.Name,
					SuppressWake: true,
				}, false, "", 0, false)
			}
			if errors.Is(claimErr, ErrClaimOutcomeUnknown) {
				eff := ls.takePostUnlockEffectsLocked()
				ls.mu.Unlock()
				m.runPostUnlockEffects(eff)
				return nil, claimErr
			}
			if claimErr == nil && claimed != nil {
				if curMem := ls.aggregate.Member(caller); curMem != nil {
					mem = curMem
				}
				guard := ls.cursorGuardLocked(mem, claimed.Name, false)
				mem, err = ls.aggregate.ApplyMemberWaitGuarded(lifecycle.MemberWaitCommand{Expected: lifecycle.ObserveEnrollment(mem), Decision: lifecycle.WaitWorkReady, WakeMode: mode, Now: now}, guard)
				if err != nil {
					eff := ls.takePostUnlockEffectsLocked()
					ls.mu.Unlock()
					m.runPostUnlockEffects(eff)
					return nil, err
				}
				ls.dirtySet.MarkMeta()
				m.markDirtyMemberLocked(ls, mem.Name)
				ctxSnippet := ls.formatContextRefsSnippetLocked(claimed)
				claimedCriteria := formatWakeAcceptanceCriteria(ls, claimed.Name, claimed.AcceptanceCriteria, maxWakeTaskTextLen)
				cp := cloneMember(mem)
				eff := ls.takePostUnlockEffectsLocked()
				ls.mu.Unlock()
				m.runPostUnlockEffects(eff)
				m.scheduleActiveConvsSync()
				reason := fmt.Sprintf("auto-dispatched next ready task %q (gen=%d, witness=@%s) -- Purpose: %s | Criteria: %s",
					claimed.Name, claimed.Generation, strings.Join(claimed.RequiredWitnesses, ",@"),
					truncateWakeTaskText(claimed.Purpose, maxWakeTaskTextLen), claimedCriteria)
				if len(claimed.OwnedPaths) > 0 {
					reason += fmt.Sprintf(" | Owned paths: %s", strings.Join(claimed.OwnedPaths, ", "))
				}
				if ctxSnippet != "" {
					reason += " | " + ctxSnippet
				}
				m.RecordMCPActivity(callerConvID)
				return &WaitResult{
					MemberRecord: cp,
					Parked:       false,
					Reason:       reason,
					PendingWork:  &PendingWork{ActiveTasks: []string{claimed.Name}},
				}, nil
			}
			if claimErr != nil {
				// claimTaskLocked unlocks ls.mu during commitment I/O; re-check before parking.
				if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
					eff := ls.takePostUnlockEffectsLocked()
					ls.mu.Unlock()
					m.runPostUnlockEffects(eff)
					return nil, fmt.Errorf("swarm %q is no longer active", ls.swarmID)
				}
				mem = ls.aggregate.Member(caller)
				if mem == nil || mem.State == MemberStateKilled {
					eff := ls.takePostUnlockEffectsLocked()
					ls.mu.Unlock()
					m.runPostUnlockEffects(eff)
					return nil, fmt.Errorf("member @%s is no longer active", caller)
				}
				now = m.nowForLineage().UTC()
				pending, maxMentionSeq = collectPendingForWaitLocked(mem)
				if pending.HasBlocking() {
					return refuseBlockingLocked(mem, pending, maxMentionSeq, now)
				}
			}
		}
	}

	prevPendingSeq := mem.PendingWakeSeq
	prevReadSeq := mem.LastReadSeq
	convIDForWake := mem.ConversationID
	var flushSeq uint64
	if prevPendingSeq > prevReadSeq && convIDForWake != "" {
		flushSeq = prevPendingSeq
	}
	guard := ls.cursorGuardLocked(mem, "", mem.Role == RoleVerifier)
	mem, err = ls.aggregate.ApplyMemberWaitGuarded(lifecycle.MemberWaitCommand{
		Expected:        lifecycle.ObserveEnrollment(mem),
		Decision:        lifecycle.WaitPark,
		WakeMode:        mode,
		FlushSeq:        flushSeq,
		BlockedOnPkg:    opts.BlockedOnPkg,
		BlockedOnTask:   opts.BlockedOnTask,
		BlockedOnMember: opts.BlockedOnMember,
		MaxWaitSec:      opts.MaxWaitSec,
		Now:             now,
	}, guard)
	if err != nil {
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, err
	}
	m.markDirtyLocked(ls)
	cp := cloneMember(mem)
	parkedSwarmID := ls.aggregate.SwarmID()
	parkedSeq := mem.LastReadSeq
	convIDForWake = mem.ConversationID
	modelForWake := mem.ModelEnum
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if flushSeq > 0 && convIDForWake != "" {
		if prevReadSeq > 0 && prevReadSeq < flushSeq {
			m.waker.CancelStale(parkedSwarmID, caller, prevReadSeq)
		}
		if !m.waker.FlushDeferredForMember(parkedSwarmID, caller) {
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:     parkedSwarmID,
				memberName:  caller,
				convID:      convIDForWake,
				modelEnum:   modelForWake,
				seq:         flushSeq,
				reason:      fmt.Sprintf("flushed deferred wake #%d on park (prev_read=#%d)", flushSeq, prevReadSeq),
				urgent:      true,
				commitment:  true,
				freshStatus: true,
			})
		}
	} else {
		m.waker.CancelStale(parkedSwarmID, caller, parkedSeq)
	}
	for _, wk := range autoPauseWakes {
		m.waker.ScheduleEvent(wk)
	}
	m.scheduleActiveConvsSync()
	m.RecordMCPActivity(callerConvID)
	m.onTurnLoopMemberParked(parkedSwarmID, caller, cp, len(pending.ActiveTasks) > 0)
	res := &WaitResult{
		MemberRecord: cp,
		Parked:       true,
	}
	if len(pending.ActiveTasks) > 0 {
		barrierNote := formatWaitBarrierReason(opts)
		if barrierNote != "" {
			res.Reason = fmt.Sprintf("parked while holding active lease(s) (%s) [%s]; resume and submit via nex_work_report once unblocked", strings.Join(pending.ActiveTasks, ", "), barrierNote)
		} else {
			res.Reason = fmt.Sprintf("parked while holding active lease(s) (%s); resume and submit via nex_work_report once unblocked", strings.Join(pending.ActiveTasks, ", "))
		}
		res.PendingWork = pending
	}
	return res, nil
}

// GetArtifact reads and cryptographically verifies a stored task artifact by full 64-char SHA-256 digest
// or unique 12+ char hex prefix.
func (m *Manager) GetArtifact(swarmID, digest string) ([]byte, error) {
	_, raw, err := m.GetArtifactResolved(swarmID, digest)
	return raw, err
}

// GetArtifactResolved resolves a full digest or unique 12+ char hex prefix and returns (fullDigest, raw, nil).
func (m *Manager) GetArtifactResolved(swarmID, digestOrPrefix string) (string, []byte, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", nil, err
	}
	arts, err := m.ensureArtifacts(ls)
	if err != nil {
		return "", nil, err
	}
	return arts.GetByDigestResolved(digestOrPrefix)
}

// ArchiveRemoteReviewOverflow stores the complete text of an oversized remote witness
// assessment in the swarm's content-addressed ArtifactStore and returns its SHA-256
// hex digest. Nexum caps a review assessment at 4096 bytes, so the federation layer
// keeps only a truncated prefix in the review record; this gives that prefix a durable
// copy to reference, readable with nex_artifact_read(digests=[...]).
func (m *Manager) ArchiveRemoteReviewOverflow(swarmID, fullAssessment string) (string, error) {
	if m == nil {
		return "", errors.New("swarm manager unavailable")
	}
	if strings.TrimSpace(fullAssessment) == "" {
		return "", errors.New("empty review assessment")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", err
	}
	arts, err := m.ensureArtifacts(ls)
	if err != nil {
		return "", err
	}
	ref, err := arts.Put([]byte(fullAssessment), "text/markdown")
	if err != nil {
		return "", fmt.Errorf("archive oversized review: %w", err)
	}
	return ref.Digest, nil
}
