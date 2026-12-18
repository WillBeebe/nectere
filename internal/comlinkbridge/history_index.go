package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

const (
	historyWalkTTL      = 30 * time.Second
	historyMaxWalks     = 16
	historyWalkBytes    = 64 << 20
	historySyncAttempts = 3
)

var errHistoryIndexChanged = errors.New("comlinkbridge: history index changed or expired")

// A fresh first page always samples the provider and registry, even when no
// change notification arrived. Only continuations can read a frozen view.
// This lock is independent of the service lock used by NotifyLocalChange.
type historyIndex struct {
	mu     sync.Mutex
	signed map[signedHistoryRunPayload][]byte
	walks  map[string]*historyWalk

	pullMu  sync.Mutex
	pulling map[string]chan struct{}
}

type historyWalk struct {
	runs                           []HistoryRunRecord
	digest                         string
	truncated                      bool
	peerPubID                      string
	signer                         string
	includeArchived, relay, detail bool
	expires                        time.Time
	bytes                          int
}

func hideHistorySnapshot(r *HistoryRunRecord) {
	r.SnapshotCached = false
	r.RemoteSnapshotAvailable = false
	r.SnapshotSHA256 = ""
	r.SnapshotUpdatedAt = time.Time{}
	r.SnapshotBoardSeq = 0
}

// Digest order follows the wire order. The origin signature commits to the
// signed summary and identity. Availability is specific to the receiving peer.
func computeRunsDigest(runs []HistoryRunRecord) string {
	h := sha256.New()
	for i := range runs {
		r := &runs[i]
		h.Write(r.OriginSig)
		fmt.Fprintf(h, "|%d|%s|%s|%t|%t\n", r.SnapshotBoardSeq, r.SnapshotSHA256, formatHistoryTime(r.SnapshotUpdatedAt), r.SnapshotCached, r.RemoteSnapshotAvailable)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Read only the newest authorized records, in one SQLite view. Filter before
// applying the cap so a denied origin cannot displace another origin's runs.
func (s *RunHistoryStore) listRelayedRuns(peer string, accept func(HistoryRunRecord) bool) ([]HistoryRunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil, errors.New("comlinkbridge: run history store closed")
	}
	rows, err := s.db.Query(`SELECT `+selectHistoryRunCols+` FROM history_runs r WHERE r.origin_peer != ? ORDER BY r.updated_at DESC, r.swarm_id DESC`, peer)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HistoryRunRecord
	for rows.Next() {
		rec, err := scanHistoryRun(rows.Scan)
		if err != nil {
			return nil, err
		}
		if accept(rec) {
			rec.RemoteSnapshotAvailable = rec.SnapshotCached || rec.RemoteSnapshotAvailable
			out = append(out, rec)
			if len(out) > defaultHistorySyncMaxRuns {
				break
			}
		}
	}
	return out, rows.Err()
}

func (s *RunHistoryService) buildHistoryWalk(ps *PeerSessions, peer string, w *historyWalk) error {
	var runs []HistoryRunRecord
	local := make(map[string]bool)
	if s.local != nil {
		for _, r := range s.local.ListLocal() {
			if r.SwarmID == "" || len(r.SummaryJSON) == 0 || local[r.SwarmID] {
				continue
			}
			local[r.SwarmID] = true
			if w.includeArchived || !r.Archived {
				runs = append(runs, r)
			}
		}
	}
	if w.relay && s.cfg.Role == HistoryRoleRegistry && s.store != nil {
		stored, err := s.store.listRelayedRuns(peer, func(r HistoryRunRecord) bool {
			return !local[r.SwarmID] && (w.includeArchived || !r.Archived) && s.cfg.Export.RelayOrigin(peer, r.OriginPeer)
		})
		if err != nil {
			return err
		}
		runs = append(runs, stored...)
	}
	sort.Slice(runs, func(i, j int) bool {
		if !runs[i].UpdatedAt.Equal(runs[j].UpdatedAt) {
			return runs[i].UpdatedAt.After(runs[j].UpdatedAt)
		}
		return runs[i].SwarmID > runs[j].SwarmID
	})
	w.truncated = len(runs) > defaultHistorySyncMaxRuns
	w.runs = make([]HistoryRunRecord, min(len(runs), defaultHistorySyncMaxRuns))
	copy(w.runs, runs)
	id, number, label := ps.daemonHistoryIdentity()
	pub, err := id.Public()
	if err != nil || pub.Validate() != nil {
		return errors.New("comlinkbridge: invalid history signer")
	}
	w.signer = pub.ID()
	// Keep one bounded generation. Changed rows never evict signatures for
	// unchanged rows merely because earlier generations filled a cache.
	next := make(map[signedHistoryRunPayload][]byte, min(len(local), len(w.runs)))
	for i := range w.runs {
		r := &w.runs[i]
		if local[r.SwarmID] {
			if len(r.SummaryJSON) > DefaultHistoryMaxSummaryBytes {
				return ErrHistoryPayloadTooLarge
			}
			r.SummaryJSON = bytes.Clone(r.SummaryJSON)
			s.setLocalRunOrigin(r, number, label)
			signHistoryRunAs(id, &pub, w.signer, r, s.index.signed, next)
		}
		if !w.detail {
			hideHistorySnapshot(r)
		}
		w.bytes += len(r.SummaryJSON)
	}
	s.index.signed = next
	w.digest = computeRunsDigest(w.runs)
	w.expires = time.Now().Add(historyWalkTTL)
	return nil
}

func (idx *historyIndex) retain(peer string, w *historyWalk) {
	if idx.walks == nil {
		idx.walks = make(map[string]*historyWalk)
	}
	delete(idx.walks, peer)
	total := w.bytes
	for _, walk := range idx.walks {
		total += walk.bytes
	}
	for len(idx.walks) >= historyMaxWalks || total > historyWalkBytes && len(idx.walks) != 0 {
		var oldest string
		for p, walk := range idx.walks {
			if idx.walks[oldest] == nil || walk.expires.Before(idx.walks[oldest].expires) {
				oldest = p
			}
		}
		total -= idx.walks[oldest].bytes
		delete(idx.walks, oldest)
	}
	idx.walks[peer] = w
}

func (s *RunHistoryService) historyPage(ps *PeerSessions, meta InboundMessageContext, req historySyncReqWire) historySyncRespWire {
	peer := meta.PeerNumber
	resp := historySyncRespWire{RequestID: req.RequestID, Role: s.cfg.Role, Offset: req.Offset}
	limit := req.Limit
	if limit <= 0 || limit > defaultHistorySyncPageSize {
		limit = defaultHistorySyncPageSize
	}
	idx := &s.index
	idx.mu.Lock()
	defer idx.mu.Unlock()
	now := time.Now()
	for p, walk := range idx.walks {
		if !walk.expires.After(now) {
			delete(idx.walks, p)
		}
	}
	relay, detail := s.mayRelayHistory(peer), s.mayShareHistorySnapshots(peer)
	w := idx.walks[peer]
	if req.Offset == 0 {
		w = &historyWalk{peerPubID: meta.PeerPubID, includeArchived: req.IncludeArchived, relay: relay, detail: detail}
		if err := s.buildHistoryWalk(ps, peer, w); err != nil {
			resp.Error = "history index unavailable"
			return resp
		}
	} else {
		// Older v1 peers omit page_digest. Serve their continuation from
		// the same short-lived peer view, never re-slice current state.
		if w == nil || req.Offset < 0 || req.Offset >= len(w.runs) || w.peerPubID != meta.PeerPubID ||
			w.includeArchived != req.IncludeArchived || w.relay != relay || w.detail != detail ||
			(req.PageDigest != "" && w.digest != req.PageDigest) {
			resp.Error = errHistoryIndexChanged.Error()
			return resp
		}
		id, _, _ := ps.daemonHistoryIdentity()
		if pub, err := id.Public(); err != nil || pub.ID() != w.signer {
			resp.Error = errHistoryIndexChanged.Error()
			return resp
		}
	}
	resp.Digest, resp.Total, resp.Truncated = w.digest, len(w.runs), w.truncated
	if req.Offset == 0 && req.KnownDigest == w.digest {
		resp.NotModified = true
		return resp
	}
	end := min(req.Offset+limit, len(w.runs))
	resp.Runs = w.runs[req.Offset:end]
	resp.HasMore = end < len(w.runs)
	if req.Offset == 0 && resp.HasMore {
		idx.retain(peer, w)
	}
	return resp
}

func (ps *PeerSessions) fetchHistoryPage(ctx context.Context, peer string, req historySyncReqWire) (historySyncRespWire, error) {
	var resp historySyncRespWire
	raw, err := json.Marshal(req)
	if err != nil {
		return resp, err
	}
	op, err := ps.callHistoryRPC(ctx, peer, req.RequestID, OpHistorySyncResp, remoteOpMessage{
		NectereOp: OpHistorySyncReq, ProtoVersion: ComlinkProtoV2, MsgID: req.RequestID, Payload: raw,
	})
	if err != nil {
		return resp, err
	}
	if err := json.Unmarshal(op.Payload, &resp); err != nil {
		return resp, err
	}
	if resp.Error == errHistoryIndexChanged.Error() {
		return resp, errHistoryIndexChanged
	}
	if resp.Error != "" {
		return resp, errors.New(resp.Error)
	}
	if resp.Spill != nil {
		if resp.NotModified || len(resp.Runs) != 0 {
			return resp, errors.New("comlinkbridge: invalid history spill")
		}
		body, _, err := ps.reassembleSpilledPayload(ctx, peer, "run_history", nil, resp.Spill)
		if err != nil {
			return resp, err
		}
		if err := json.Unmarshal(body, &resp.Runs); err != nil {
			return resp, err
		}
	}
	return resp, nil
}

func (s *RunHistoryService) syncFromPeer(ctx context.Context, ps *PeerSessions, peer string) (bool, error) {
	ps.mu.Lock()
	meta := InboundMessageContext{PeerNumber: peer}
	if c := ps.circuits[peer]; c != nil {
		meta.PeerPubID = c.peerPubID
	}
	ps.mu.Unlock()
	return s.pullHistory(ctx, ps, meta, ps.fetchHistoryPage)
}

type historyPageReader func(context.Context, string, historySyncReqWire) (historySyncRespWire, error)

// Old servers regenerate their digest on every offset. Discard the whole
// attempt if it changes, or if a newer server expired the frozen cursor.
func (s *RunHistoryService) pullHistory(ctx context.Context, ps *PeerSessions, meta InboundMessageContext, read historyPageReader) (bool, error) {
	// Initial sync and explicit refresh can overlap. Serialize the same peer
	// through commit so an older equal-version response cannot win a race.
	// Other peers and inbound history requests remain independent.
	idx, peer := &s.index, meta.PeerNumber
	for {
		idx.pullMu.Lock()
		if done := idx.pulling[peer]; done != nil {
			idx.pullMu.Unlock()
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-done:
				continue
			}
		}
		if idx.pulling == nil {
			idx.pulling = make(map[string]chan struct{})
		}
		idx.pulling[peer] = make(chan struct{})
		idx.pullMu.Unlock()
		break
	}
	defer func() {
		idx.pullMu.Lock()
		close(idx.pulling[peer])
		delete(idx.pulling, peer)
		idx.pullMu.Unlock()
	}()
	for attempt := 0; attempt < historySyncAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(time.Duration(attempt) * 25 * time.Millisecond):
			}
		}
		changed, err := s.pullHistoryWindow(ctx, ps, meta, read)
		if !errors.Is(err, errHistoryIndexChanged) {
			return changed, err
		}
	}
	return false, errHistoryIndexChanged
}

func (s *RunHistoryService) pullHistoryWindow(ctx context.Context, ps *PeerSessions, meta InboundMessageContext, read historyPageReader) (bool, error) {
	peer := meta.PeerNumber
	s.mu.Lock()
	known := s.peerDigests[peer]
	s.mu.Unlock()
	_, self, _ := ps.daemonHistoryIdentity()
	window := defaultHistorySyncMaxRuns
	if s.store != nil && s.store.maxRuns > 0 {
		window = min(window, s.store.maxRuns)
	}
	req := historySyncReqWire{KnownDigest: known, Limit: min(window, defaultHistorySyncPageSize), IncludeArchived: true}
	var runs []HistoryRunRecord
	var first historySyncRespWire
	seen := make(map[string]bool)
	for {
		req.RequestID = "hist-sync-" + generateRandomHex(12)
		resp, err := read(ctx, peer, req)
		if err != nil {
			return false, err
		}
		if resp.RequestID != req.RequestID || resp.Offset != req.Offset || resp.Total < 0 || resp.Digest == "" {
			return false, errors.New("comlinkbridge: invalid history page")
		}
		if req.Offset == 0 {
			first = resp
		} else if resp.Digest != first.Digest || resp.Total != first.Total || resp.Role != first.Role || resp.Truncated != first.Truncated {
			return false, errHistoryIndexChanged
		}
		if resp.NotModified {
			if req.Offset != 0 || resp.Digest != known || len(resp.Runs) != 0 || resp.HasMore {
				return false, errors.New("comlinkbridge: invalid unchanged history response")
			}
			break
		}
		end := req.Offset + len(resp.Runs)
		if len(resp.Runs) > req.Limit || end > resp.Total || resp.HasMore != (end < resp.Total) || (resp.HasMore && end == req.Offset) {
			return false, errors.New("comlinkbridge: incomplete history page")
		}
		for _, r := range resp.Runs {
			if seen[r.SwarmID] {
				return false, errHistoryIndexChanged
			}
			seen[r.SwarmID] = true
			if r.OriginPeer == "" {
				r.OriginPeer = peer
			}
			if (self != "" && r.OriginPeer == self) || (s.local != nil && s.local.IsLocal(r.SwarmID)) {
				continue
			}
			if err := s.verifyInboundRun(ps, meta, r); err != nil {
				return false, fmt.Errorf("verifying history from %.16s: %w", peer, err)
			}
			r.SyncedAt = time.Now().UTC()
			r.HistorySource = "peer"
			if resp.Role == HistoryRoleRegistry {
				r.HistorySource = "registry"
			}
			runs = append(runs, r)
		}
		if !resp.HasMore || end == window {
			break
		}
		req.KnownDigest, req.PageDigest = "", first.Digest
		req.Offset = end
		req.Limit = min(defaultHistorySyncPageSize, window-end)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	changed := false
	if !first.NotModified {
		var err error
		changed, err = s.store.upsertRuns(runs, peer)
		if err != nil {
			return false, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if first.Role == HistoryRoleRegistry {
		s.peerKnownRegistry[peer] = true
	}
	if first.Truncated || first.Total > window {
		s.peerTruncated[peer] = true
	} else {
		delete(s.peerTruncated, peer)
	}
	if first.Total > window {
		// The sender digested more rows than this cache could consume.
		// Never attest to the unseen tail.
		delete(s.peerDigests, peer)
	} else {
		s.peerDigests[peer] = first.Digest
	}
	s.lastSyncedAt = time.Now().UTC()
	s.lastErr = ""
	return changed, nil
}
