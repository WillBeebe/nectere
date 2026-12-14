package comlinkbridge

import (
	"encoding/base64"
	"sync"
	"time"
)

type outboundTransfer struct {
	transferID, totalSHA256                         string
	peerNumber, swarmID, memberName, taskName, kind string
	totalBytes                                      int64
	acctBytes                                       int64
	chunkCount                                      int
	payload                                         []byte       // raw payload bytes (1.0x RAM; frames built on demand on retransmit)
	frames                                          []ChunkFrame // legacy/test direct frame storage
	createdAt                                       time.Time
	sendDone, resumed, resumedAfterRedial           bool
	lastSent, lastRetx                              []time.Time
	retransmitCount                                 int
	ackCh                                           chan struct{}
	ackOnce                                         sync.Once
}

func (it *outboundTransfer) closeAck() {
	if it == nil || it.ackCh == nil {
		return
	}
	it.ackOnce.Do(func() {
		close(it.ackCh)
	})
}

func (it *outboundTransfer) numChunks() int {
	if it == nil {
		return 0
	}
	if len(it.frames) > 0 {
		return len(it.frames)
	}
	if it.chunkCount > 0 {
		return it.chunkCount
	}
	if len(it.payload) == 0 {
		return 1
	}
	return (len(it.payload) + ChunkRawBytes - 1) / ChunkRawBytes
}

func (it *outboundTransfer) frameAt(transferID string, idx int) ChunkFrame {
	if idx >= 0 && idx < len(it.frames) {
		return it.frames[idx]
	}
	tid := it.transferID
	if tid == "" {
		tid = transferID
	}
	total := it.numChunks()
	start := idx * ChunkRawBytes
	var dataB64 string
	if start >= 0 && start < len(it.payload) {
		dataB64 = base64.StdEncoding.EncodeToString(it.payload[start:min(start+ChunkRawBytes, len(it.payload))])
	}
	return ChunkFrame{
		TransferID:  tid,
		Kind:        it.kind,
		TotalSHA256: it.totalSHA256,
		Index:       idx,
		Total:       total,
		DataB64:     dataB64,
	}
}

func (it *outboundTransfer) retainedBytes() int64 {
	if it == nil {
		return 0
	}
	var n int64
	if len(it.payload) > 0 {
		n += int64(len(it.payload))
	}
	for i := range it.frames {
		n += int64(len(it.frames[i].DataB64)) + 128
	}
	if n == 0 && it.totalBytes > 0 {
		n = it.totalBytes
	}
	return n
}

type outboundTransferSummary struct {
	kind                        string
	totalBytes                  int64
	chunkCount, retransmitCount int
	resumed                     bool
	duration                    time.Duration
}

type outboundTransferCache struct {
	mu                      sync.Mutex
	ttl, retransmitCooldown time.Duration
	nowFunc                 func() time.Time
	maxHeld                 int
	maxBytes                int64
	heldBytes               int64
	items                   map[string]*outboundTransfer
}

func newOutboundTransferCache(ttl time.Duration) *outboundTransferCache {
	if ttl <= 0 {
		ttl = DefaultTransferTTL
	}
	return &outboundTransferCache{
		ttl:                ttl,
		retransmitCooldown: DefaultChunkRetransmitCooldown,
		nowFunc:            time.Now,
		maxHeld:            64,
		maxBytes:           DefaultOutboundCacheMaxBytes,
		items:              make(map[string]*outboundTransfer),
	}
}

func (c *outboundTransferCache) now() time.Time {
	if c != nil && c.nowFunc != nil {
		return c.nowFunc()
	}
	return time.Now()
}

func (c *outboundTransferCache) deleteLocked(transferID string) *outboundTransfer {
	it, ok := c.items[transferID]
	if !ok {
		return nil
	}
	delete(c.items, transferID)
	c.heldBytes = max(c.heldBytes-it.acctBytes, 0)
	it.acctBytes = 0
	it.closeAck()
	return it
}

// EvictExpired removes all expired outbound transfers and releases their backing payloads.
func (c *outboundTransferCache) EvictExpired() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	evicted := 0
	for id, it := range c.items {
		if now.Sub(it.createdAt) > c.ttl {
			c.deleteLocked(id)
			evicted++
		}
	}
	return evicted
}

func (c *outboundTransferCache) HeldBytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.heldBytes
}

func (it *outboundTransfer) ensureTimestamps() {
	n := it.numChunks()
	if len(it.lastSent) != n {
		it.lastSent = make([]time.Time, n)
	}
	if len(it.lastRetx) != n {
		it.lastRetx = make([]time.Time, n)
	}
}

func (c *outboundTransferCache) Put(transferID string, item *outboundTransfer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	for id, it := range c.items {
		if now.Sub(it.createdAt) > c.ttl {
			c.deleteLocked(id)
		}
	}
	c.deleteLocked(transferID)

	if item.transferID == "" {
		item.transferID = transferID
	}
	if item.ackCh == nil {
		item.ackCh = make(chan struct{})
	}
	// Deduplicate identical immutable payload slices by SHA-256 across concurrent transfers
	// (e.g. unupgraded peers receiving identical git bundles) to eliminate N× RAM duplication.
	if item.totalSHA256 != "" && len(item.payload) > 0 {
		for _, existing := range c.items {
			if existing != nil && existing.totalSHA256 == item.totalSHA256 && len(existing.payload) == len(item.payload) {
				item.payload = existing.payload
				break
			}
		}
	}
	itemBytes := item.retainedBytes()
	if c.maxBytes > 0 && itemBytes > c.maxBytes {
		// Single payload exceeds entire cache byte cap; never violate hard byte cap.
		item.closeAck()
		return
	}
	for len(c.items) > 0 && (len(c.items) >= c.maxHeld || (c.maxBytes > 0 && c.heldBytes+itemBytes > c.maxBytes)) {
		var oldestID string
		var oldestTime time.Time
		for id, it := range c.items {
			if oldestID == "" || it.createdAt.Before(oldestTime) || (it.createdAt.Equal(oldestTime) && id < oldestID) {
				oldestID, oldestTime = id, it.createdAt
			}
		}
		if oldestID == "" {
			break
		}
		c.deleteLocked(oldestID)
	}
	item.createdAt = now
	item.acctBytes = itemBytes
	item.ensureTimestamps()
	c.items[transferID] = item
	c.heldBytes += itemBytes
}

func (c *outboundTransferCache) updateTransfers(transferID, peerNumber string, all, setDone, setResumed bool) {
	if c == nil || (!all && transferID == "" && peerNumber == "") {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	apply := func(it *outboundTransfer) {
		if setDone && !it.sendDone {
			it.sendDone = true
			it.ensureTimestamps()
			for i := range it.lastSent {
				if it.lastSent[i].IsZero() {
					it.lastSent[i] = now
				}
			}
		}
		if setResumed {
			it.resumed, it.resumedAfterRedial = true, true
		}
	}
	if transferID != "" {
		if it, ok := c.items[transferID]; ok {
			apply(it)
		}
		return
	}
	for _, it := range c.items {
		if all || it.peerNumber == peerNumber {
			apply(it)
		}
	}
}

func (c *outboundTransferCache) MarkSendDone(transferID string) {
	c.updateTransfers(transferID, "", false, true, false)
}
func (c *outboundTransferCache) MarkPeerSendDone(peerNumber string) {
	if peerNumber != "" {
		c.updateTransfers("", peerNumber, false, true, false)
	}
}
func (c *outboundTransferCache) MarkPeerResumed(peerNumber string) {
	if peerNumber != "" {
		c.updateTransfers("", peerNumber, false, false, true)
	}
}
func (c *outboundTransferCache) MarkAllResumed() { c.updateTransfers("", "", true, false, true) }

func (c *outboundTransferCache) Get(transferID string) (*outboundTransfer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[transferID]
	if !ok || c.now().Sub(it.createdAt) > c.ttl {
		c.deleteLocked(transferID)
		return nil, false
	}
	return it, true
}

func (c *outboundTransferCache) TakeRetransmitFrames(transferID, peerNumber string, receivedUpTo int, missing []int) (frames []ChunkFrame, swarmID, memberName, taskName string, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, exists := c.items[transferID]
	now := c.now()
	if !exists || it.peerNumber != peerNumber || now.Sub(it.createdAt) > c.ttl {
		if exists && it.peerNumber == peerNumber {
			c.deleteLocked(transferID)
		}
		return nil, "", "", "", false
	}
	total := it.numChunks()
	if total == 0 || len(missing) == 0 {
		return nil, it.swarmID, it.memberName, it.taskName, true
	}
	cooldown := c.retransmitCooldown
	if cooldown <= 0 {
		cooldown = DefaultChunkRetransmitCooldown
	}
	missingSet, uniqueMissing := make(map[int]struct{}, len(missing)), make([]int, 0, len(missing))
	for _, idx := range missing {
		if idx >= 0 && idx < total {
			if _, dup := missingSet[idx]; !dup {
				missingSet[idx] = struct{}{}
				uniqueMissing = append(uniqueMissing, idx)
			}
		}
	}
	if len(uniqueMissing) == 0 {
		return nil, it.swarmID, it.memberName, it.taskName, true
	}
	highestReceived := -1
	for i := total - 1; i >= 0; i-- {
		if _, isMissing := missingSet[i]; !isMissing {
			highestReceived = i
			break
		}
	}
	highestReceived = max(highestReceived, min(receivedUpTo-1, total-1))
	it.ensureTimestamps()
	for _, idx := range uniqueMissing {
		if !it.resumedAfterRedial {
			if !it.sendDone || (!it.lastRetx[idx].IsZero() && now.Sub(it.lastRetx[idx]) < cooldown) {
				continue
			}
			if idx > highestReceived {
				sentAt := it.lastSent[idx]
				if sentAt.IsZero() {
					sentAt = it.createdAt
				}
				if now.Sub(sentAt) < cooldown {
					continue
				}
			}
		}
		it.lastRetx[idx], it.lastSent[idx] = now, now
		frames = append(frames, it.frameAt(transferID, idx))
	}
	if len(frames) > 0 {
		it.retransmitCount += len(frames)
		it.resumed, it.resumedAfterRedial = true, false
	}
	return frames, it.swarmID, it.memberName, it.taskName, true
}

func (c *outboundTransferCache) Complete(transferID, peerNumber string) (outboundTransferSummary, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[transferID]
	if !ok || (peerNumber != "" && it.peerNumber != peerNumber) {
		return outboundTransferSummary{}, false
	}
	c.deleteLocked(transferID)
	kind := it.kind
	if kind == "" && len(it.frames) > 0 {
		kind = it.frames[0].Kind
	}
	return outboundTransferSummary{kind, it.totalBytes, it.numChunks(), it.retransmitCount, it.resumed, c.now().Sub(it.createdAt)}, true
}

func (c *outboundTransferCache) Delete(transferID string) {
	c.mu.Lock()
	c.deleteLocked(transferID)
	c.mu.Unlock()
}
