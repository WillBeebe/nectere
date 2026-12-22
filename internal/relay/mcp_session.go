package relay

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultSessionReplayLimit = 256

var toolsListChangedPayload = []byte(`{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}`)

type sseEvent struct {
	ID   uint64
	Data []byte
}

type mcpSession struct {
	ID              string
	UserID          string
	ClientID        string
	Resource        string
	Peer            string
	ProtocolVersion string
	CreatedAt       time.Time
	LastSeenAt      time.Time
	ExpiresAt       time.Time

	streamMu    sync.Mutex
	closed      bool
	cancels     map[uint64]context.CancelFunc
	eventChs    map[uint64]chan sseEvent
	nextSub     uint64
	replay      []sseEvent
	maxReplay   int
	pumpRunning bool
	pumpCancel  context.CancelFunc
	pumpUnsub   func()
}

func (s *mcpSession) publishEvent(ev sseEvent) {
	s.streamMu.Lock()
	limit := s.maxReplay
	if limit <= 0 {
		limit = defaultSessionReplayLimit
	}
	s.replay = append(s.replay, ev)
	if len(s.replay) > limit {
		copy(s.replay, s.replay[len(s.replay)-limit:])
		s.replay = s.replay[:limit]
	}
	for _, ch := range s.eventChs {
		select {
		case ch <- ev:
		default:
		}
	}
	s.streamMu.Unlock()
}

func (s *mcpSession) attachStream(cancel context.CancelFunc, lastEventID uint64, wantReplay bool) (uint64, <-chan sseEvent, []sseEvent, bool) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if s.closed {
		return 0, nil, nil, false
	}
	if s.cancels == nil {
		s.cancels = make(map[uint64]context.CancelFunc)
	}
	if s.eventChs == nil {
		s.eventChs = make(map[uint64]chan sseEvent)
	}
	s.nextSub++
	id := s.nextSub
	ch := make(chan sseEvent, 64)
	s.cancels[id] = cancel
	s.eventChs[id] = ch
	var replay []sseEvent
	if wantReplay && len(s.replay) > 0 {
		for _, ev := range s.replay {
			if ev.ID > lastEventID {
				replay = append(replay, ev)
			}
		}
	}
	return id, ch, replay, true
}

func (s *mcpSession) detachStream(id uint64) {
	s.streamMu.Lock()
	delete(s.cancels, id)
	delete(s.eventChs, id)
	s.streamMu.Unlock()
}

func (s *mcpSession) notifyToolsChanged(seq uint64) {
	s.publishEvent(sseEvent{
		ID:   seq,
		Data: toolsListChangedPayload,
	})
}

func (s *mcpSession) ensureWakePump(h *MCPHandler, callCtx CallContext, auth AuthContext, canonicalResource, peer, clientIP string) error {
	s.streamMu.Lock()
	if s.closed || s.pumpRunning {
		s.streamMu.Unlock()
		return nil
	}
	s.streamMu.Unlock()

	pumpCtx, pumpCancel := context.WithCancel(context.Background())
	wakeCh, unsub, err := h.upstream.SubscribeWakes(pumpCtx, callCtx)
	if err != nil {
		pumpCancel()
		return err
	}

	s.streamMu.Lock()
	if s.closed || s.pumpRunning {
		s.streamMu.Unlock()
		pumpCancel()
		unsub()
		return nil
	}
	s.pumpRunning = true
	s.pumpCancel = pumpCancel
	s.pumpUnsub = unsub
	s.streamMu.Unlock()

	go func() {
		defer func() {
			s.streamMu.Lock()
			if s.pumpRunning {
				s.pumpRunning = false
				s.pumpCancel = nil
				s.pumpUnsub = nil
			}
			s.streamMu.Unlock()
			pumpCancel()
			unsub()
		}()
		for {
			select {
			case <-pumpCtx.Done():
				return
			case ev, open := <-wakeCh:
				if !open {
					return
				}
				payload, err := encodeWakeNotificationJSON(ev)
				if err != nil {
					continue
				}
				seq := h.eventSeq.Add(1)
				s.publishEvent(sseEvent{ID: seq, Data: payload})
				h.logger.Log(AuditEvent{
					Event:     "sse_wake",
					Status:    "ok",
					UserID:    auth.UserID,
					ClientID:  auth.ClientID,
					SessionID: s.ID,
					ConvID:    callCtx.ConvID,
					Peer:      firstNonEmpty(ev.Peer, peer),
					SwarmID:   ev.SwarmID,
					Resource:  canonicalResource,
					ClientIP:  clientIP,
				})
			}
		}
	}()
	return nil
}

func (s *mcpSession) closeStreams() {
	s.streamMu.Lock()
	s.closed = true
	pumpCancel := s.pumpCancel
	pumpUnsub := s.pumpUnsub
	s.pumpRunning = false
	s.pumpCancel = nil
	s.pumpUnsub = nil
	cancels := make([]context.CancelFunc, 0, len(s.cancels))
	for id, fn := range s.cancels {
		cancels = append(cancels, fn)
		delete(s.cancels, id)
		delete(s.eventChs, id)
	}
	s.streamMu.Unlock()
	if pumpCancel != nil {
		pumpCancel()
	}
	if pumpUnsub != nil {
		pumpUnsub()
	}
	for _, fn := range cancels {
		fn()
	}
}

func parseLastEventID(raw string) (uint64, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	id, err := strconv.ParseUint(trimmed, 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}
