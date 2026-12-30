package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestWakeRouterPreSendGuardBlocksWithoutRetry(t *testing.T) {
	t.Run("direct_send_hostDelivery_nil", func(t *testing.T) {
		c := newFakeClock()
		h := &wakeHostFake{status: "IDLE"}
		var obsMu sync.Mutex
		var observed []WakeObservation
		var guardCalls atomic.Int32

		w := NewWakeRouter(h, 20*time.Millisecond, nil, 8, c)
		defer w.Stop()
		w.SetRetryBackoffs([]time.Duration{50 * time.Millisecond, 100 * time.Millisecond})
		w.SetObserver(func(o WakeObservation) {
			obsMu.Lock()
			observed = append(observed, o)
			obsMu.Unlock()
		})
		w.SetPreSendGuard(func(_ context.Context, o WakeObservation, p lsclient.SendMessageParams) error {
			guardCalls.Add(1)
			if o.MemberName != "w1" || p.PlanModel != "prohibited-model" {
				t.Errorf("unexpected guard args: obs=%+v params=%+v", o, p)
			}
			return errors.New("deny:domain_exclusion")
		})

		w.ScheduleEvent(WakeRequest{
			SwarmID: "s1", MemberName: "w1", ConvID: "conv",
			ModelEnum: "prohibited-model", Seq: 1, Reason: "leased task", Commitment: true,
		})
		c.advance(500 * time.Millisecond)

		h.mu.Lock()
		sent := len(h.sent)
		h.mu.Unlock()
		if sent != 0 {
			t.Fatalf("expected 0 SendUserCascadeMessage calls when preSendGuard blocks, got %d", sent)
		}
		if got := guardCalls.Load(); got != 1 {
			t.Fatalf("expected preSendGuard called once without retry, got %d", got)
		}
		obsMu.Lock()
		defer obsMu.Unlock()
		if len(observed) != 1 || observed[0].Kind != WakeDeferred {
			t.Fatalf("expected 1 WakeDeferred observation, got %+v", observed)
		}
	})

	t.Run("hostDelivery_installed", func(t *testing.T) {
		c := newFakeClock()
		h := &wakeHostFake{status: "IDLE"}
		var hostCalls atomic.Int32
		allow := atomic.Bool{}

		w := NewWakeRouter(h, 10*time.Millisecond, nil, 8, c)
		defer w.Stop()
		w.SetHostDelivery(func(ctx context.Context, _ WakeObservation, p lsclient.SendMessageParams) error {
			hostCalls.Add(1)
			return h.SendUserCascadeMessage(ctx, p)
		})
		w.SetPreSendGuard(func(context.Context, WakeObservation, lsclient.SendMessageParams) error {
			if !allow.Load() {
				return errors.New("blocked")
			}
			return nil
		})

		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv", ModelEnum: "bad", Seq: 1, Commitment: true})
		c.advance(100 * time.Millisecond)
		if hostCalls.Load() != 0 {
			t.Fatalf("expected 0 hostDelivery calls when blocked, got %d", hostCalls.Load())
		}

		allow.Store(true)
		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv", ModelEnum: "good", Seq: 2, Commitment: true})
		c.advance(100 * time.Millisecond)
		if hostCalls.Load() != 1 {
			t.Fatalf("expected 1 hostDelivery call when allowed, got %d", hostCalls.Load())
		}
	})
}

func TestWakeRouterPreservesCoalescedTaskIdentitiesAndOverflow(t *testing.T) {
	t.Run("coalesces_review_taskless_and_worker_without_clobbering_flags", func(t *testing.T) {
		c := newFakeClock()
		h := &wakeHostFake{status: "IDLE"}
		var mu sync.Mutex
		var guardObs, hostObs WakeObservation
		w := NewWakeRouter(h, 50*time.Millisecond, nil, 8, c)
		defer w.Stop()
		w.SetPreSendGuard(func(_ context.Context, o WakeObservation, _ lsclient.SendMessageParams) error {
			mu.Lock()
			guardObs = o
			mu.Unlock()
			return nil
		})
		w.SetHostDelivery(func(ctx context.Context, o WakeObservation, p lsclient.SendMessageParams) error {
			mu.Lock()
			hostObs = o
			mu.Unlock()
			return h.SendUserCascadeMessage(ctx, p)
		})

		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-1", ModelEnum: "m1", Seq: 1, TaskName: "t-rev", Generation: 1, Review: true, Reason: "review", Commitment: true})
		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-1", Seq: 2, Reason: "casual chat"})
		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-1", ModelEnum: "m1", Seq: 3, TaskName: "t-work", Generation: 2, Review: false, Reason: "leased", Commitment: true})
		c.advance(200 * time.Millisecond)

		want := []WakeTaskIdentity{
			{TaskName: "t-rev", Generation: 1, Review: true},
			{TaskName: "t-work", Generation: 2, Review: false},
		}
		mu.Lock()
		defer mu.Unlock()
		for label, o := range map[string]WakeObservation{"guard": guardObs, "host": hostObs} {
			if o.TaskName != "t-work" || o.Generation != 2 || !o.Review || o.TasksOverflow {
				t.Fatalf("%s: unexpected top-level fields: %+v", label, o)
			}
			if !slices.Equal(o.Tasks, want) || !slices.Equal(o.TaskIdentities(), want) {
				t.Fatalf("%s: tasks=%+v identities=%+v, want %+v", label, o.Tasks, o.TaskIdentities(), want)
			}
		}
	})

	t.Run("requeue_retry_merges_older_task_identities_and_keeps_newer_top_task", func(t *testing.T) {
		c := newFakeClock()
		h := &wakeHostFake{status: "IDLE"}
		var mu sync.Mutex
		var seen []WakeObservation
		w := NewWakeRouter(h, 20*time.Millisecond, nil, 8, c)
		defer w.Stop()
		w.SetRetryBackoffs([]time.Duration{40 * time.Millisecond})
		w.SetHostDelivery(func(ctx context.Context, o WakeObservation, p lsclient.SendMessageParams) error {
			mu.Lock()
			seen = append(seen, o)
			n := len(seen)
			mu.Unlock()
			if n == 1 {
				w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-1", ModelEnum: "m1", Seq: 2, TaskName: "t-new", Generation: 3, Review: false, Reason: "newer", Commitment: true, Debounce: 80 * time.Millisecond})
				return errors.New("transient transport failure")
			}
			return h.SendUserCascadeMessage(ctx, p)
		})

		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-1", ModelEnum: "m1", Seq: 1, TaskName: "t-old", Generation: 1, Review: true, Reason: "older", Commitment: true})
		c.advance(25 * time.Millisecond)
		c.advance(100 * time.Millisecond)

		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 2 {
			t.Fatalf("expected 2 delivery attempts, got %d", len(seen))
		}
		last := seen[1]
		if last.TaskName != "t-new" || last.Generation != 3 || !last.Review {
			t.Fatalf("expected newer top task with Review=true, got %+v", last)
		}
		ids := last.TaskIdentities()
		if !slices.Contains(ids, WakeTaskIdentity{TaskName: "t-new", Generation: 3, Review: false}) ||
			!slices.Contains(ids, WakeTaskIdentity{TaskName: "t-old", Generation: 1, Review: true}) || len(ids) != 2 {
			t.Fatalf("expected merged task identities, got %+v", ids)
		}
	})

	t.Run("conversation_replacement_drops_old_task_identities", func(t *testing.T) {
		c := newFakeClock()
		h := &wakeHostFake{status: "IDLE"}
		var mu sync.Mutex
		var got WakeObservation
		w := NewWakeRouter(h, 50*time.Millisecond, nil, 8, c)
		defer w.Stop()
		w.SetPreSendGuard(func(_ context.Context, o WakeObservation, _ lsclient.SendMessageParams) error {
			mu.Lock()
			got = o
			mu.Unlock()
			return nil
		})
		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-old", Seq: 1, TaskName: "t-old", Generation: 1, Review: true, Commitment: true})
		w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-new", Seq: 2, TaskName: "t-new", Generation: 1, Commitment: true})
		c.advance(100 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		want := []WakeTaskIdentity{{TaskName: "t-new", Generation: 1, Review: false}}
		if got.ConversationID != "conv-new" || !slices.Equal(got.TaskIdentities(), want) {
			t.Fatalf("expected only replacement conv task, got %+v", got)
		}
	})

	t.Run("overflow_sets_tasks_overflow_flag", func(t *testing.T) {
		c := newFakeClock()
		h := &wakeHostFake{status: "IDLE"}
		var mu sync.Mutex
		var got WakeObservation
		w := NewWakeRouter(h, 50*time.Millisecond, nil, 8, c)
		defer w.Stop()
		w.SetPreSendGuard(func(_ context.Context, o WakeObservation, _ lsclient.SendMessageParams) error {
			mu.Lock()
			got = o
			mu.Unlock()
			return errors.New("stop")
		})
		for i := 0; i < maxWakeTargetTasks+2; i++ {
			w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv-1", Seq: uint64(i + 1), TaskName: fmt.Sprintf("t-%d", i), Generation: 1, Debounce: 50 * time.Millisecond})
		}
		c.advance(100 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if !got.TasksOverflow || len(got.Tasks) != maxWakeTargetTasks {
			t.Fatalf("expected TasksOverflow=true and len=%d, got overflow=%v len=%d", maxWakeTargetTasks, got.TasksOverflow, len(got.Tasks))
		}
	})
}
