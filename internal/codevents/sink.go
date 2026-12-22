package codevents

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const defaultSinkQueueCap = 1024

type sinkItem struct {
	rec     Record
	barrier chan struct{}
}

// Sink adapts telemetry.Sink (plus structured Record emissions) into a
// non-blocking bounded async writer backed by Store. It drops newest when full
// so telemetry never stalls a daemon or scheduler hot path.
type Sink struct {
	store   *Store
	ch      chan sinkItem
	wg      sync.WaitGroup
	dropped atomic.Uint64
	written atomic.Uint64
	closed  atomic.Bool
	closeMu sync.Mutex
}

// NewSink starts a bounded background writer feeding store.
func NewSink(store *Store, queueCap int) *Sink {
	if queueCap <= 0 {
		queueCap = defaultSinkQueueCap
	}
	s := &Sink{
		store: store,
		ch:    make(chan sinkItem, queueCap),
	}
	s.wg.Add(1)
	go s.loop()
	return s
}

func (s *Sink) loop() {
	defer s.wg.Done()
	for item := range s.ch {
		if item.barrier != nil {
			close(item.barrier)
			continue
		}
		if s.store != nil {
			if _, err := s.store.Append(item.rec); err == nil {
				s.written.Add(1)
			} else {
				s.dropped.Add(1)
			}
		}
	}
}

// Emit implements telemetry.Sink.
func (s *Sink) Emit(ev telemetry.Event) {
	if s == nil || s.closed.Load() {
		return
	}
	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	var metrics map[string]int64
	if ev.DurationMs > 0 || ev.Bytes > 0 {
		metrics = make(map[string]int64, 2)
		if ev.DurationMs > 0 {
			metrics["duration_ms"] = ev.DurationMs
		}
		if ev.Bytes > 0 {
			metrics["bytes"] = ev.Bytes
		}
	}
	s.Enqueue(Record{
		Attrs:            ev.Extra,
		Metrics:          metrics,
		Component:        ev.Component,
		Kind:             "telemetry",
		Action:           ev.Action,
		Outcome:          ev.Outcome,
		CodifyTarget:     InferCodifyTarget(ev.Component, ev.Action),
		Origin:           "local",
		ObservedAtUnixMs: ts.UnixMilli(),
		Count:            1,
	})
}

// Enqueue submits a structured Record asynchronously without blocking callers.
func (s *Sink) Enqueue(r Record) bool {
	if s == nil || s.closed.Load() {
		return false
	}
	s.closeMu.Lock()
	if s.closed.Load() {
		s.closeMu.Unlock()
		return false
	}
	select {
	case s.ch <- sinkItem{rec: r}:
		s.closeMu.Unlock()
		return true
	default:
		s.closeMu.Unlock()
		s.dropped.Add(1)
		return false
	}
}

// Flush waits until all previously enqueued records have been processed.
func (s *Sink) Flush(ctx context.Context) error {
	if s == nil || s.closed.Load() {
		return nil
	}
	bar := make(chan struct{})
	s.closeMu.Lock()
	if s.closed.Load() {
		s.closeMu.Unlock()
		return nil
	}
	select {
	case s.ch <- sinkItem{barrier: bar}:
		s.closeMu.Unlock()
	case <-ctx.Done():
		s.closeMu.Unlock()
		return ctx.Err()
	}
	select {
	case <-bar:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close drains pending records and stops the background goroutine.
func (s *Sink) Close() {
	if s == nil {
		return
	}
	s.closeMu.Lock()
	if s.closed.Swap(true) {
		s.closeMu.Unlock()
		return
	}
	close(s.ch)
	s.closeMu.Unlock()
	s.wg.Wait()
}

// Dropped returns the total count of dropped or failed events.
func (s *Sink) Dropped() uint64 {
	if s == nil {
		return 0
	}
	return s.dropped.Load()
}

// Written returns the total count of persisted signed events.
func (s *Sink) Written() uint64 {
	if s == nil {
		return 0
	}
	return s.written.Load()
}

// Store returns the backing Store.
func (s *Sink) Store() *Store {
	if s == nil {
		return nil
	}
	return s.store
}
