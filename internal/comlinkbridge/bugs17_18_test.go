package comlinkbridge

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestBug17_StartWatcherCloseRaceAndStatePath(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer mgr.Close()
	fed := NewFederationBridge(nil, mgr)
	if err := fed.SetStateDir(dir); err != nil {
		t.Fatalf("SetStateDir: %v", err)
	}
	defer fed.Close()

	// Exercise concurrent StatePath reads vs rapid StartWatcher/Close cycling.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if fed.StatePath() == "" {
					t.Errorf("expected non-empty StatePath")
					return
				}
			}
		}
	}()

	for i := 0; i < 8; i++ {
		h, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
			DataDir:                dir,
			CompletionPollInterval: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewInboundDaemonHandler: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		var raceWG sync.WaitGroup
		raceWG.Add(2)
		go func() {
			defer raceWG.Done()
			h.StartWatcher(ctx)
		}()
		go func() {
			defer raceWG.Done()
			h.Close()
		}()
		raceWG.Wait()
		cancel()
	}
	close(stop)
	wg.Wait()
}

func TestBug18_UnwrapWireCardBoundedBeforeUnmarshal(t *testing.T) {
	// 1. Oversized non-card JSON (>256 KiB) must return matched=false, err=nil in O(1) without unmarshaling.
	oversizedNonCard := `{"type":"large_blob","data":"` + strings.Repeat("A", 256*1024) + `"}`
	var card ActionCard
	matched, err := unwrapWireCard(oversizedNonCard, ActionCardWirePrefix, ActionCardSchema, MaxActionCardBytes, &card)
	if matched || err != nil {
		t.Fatalf("oversized non-card: got matched=%v err=%v, want false, nil", matched, err)
	}

	// 2. Oversized genuine action card must still return matched=true with invalid payload size error.
	oversizedCard := `{"schema":"` + ActionCardSchema + `","id":"c-big","kind":"approval","title":"big","summary":"` + strings.Repeat("B", MaxActionCardBytes+1024) + `"}`
	matched, err = unwrapWireCard(oversizedCard, ActionCardWirePrefix, ActionCardSchema, MaxActionCardBytes, &card)
	if !matched || err == nil || !strings.Contains(err.Error(), "invalid payload size") {
		t.Fatalf("oversized card: got matched=%v err=%v, want true, invalid payload size", matched, err)
	}

	// 3. Valid normal action card still parses cleanly.
	validCard := ActionCard{
		Schema:  ActionCardSchema,
		ID:      "card-1",
		Kind:    "approval",
		Title:   "ok",
		Summary: "hello",
		Nonce:   "nonce-12345678",
		Actions: []ActionOption{
			{ID: "approve", Label: "Approve"},
		},
	}
	wire, err := validCard.MarshalWire()
	if err != nil {
		t.Fatalf("MarshalWire: %v", err)
	}
	var parsed ActionCard
	matched, err = unwrapWireCard(wire, ActionCardWirePrefix, ActionCardSchema, MaxActionCardBytes, &parsed)
	if !matched || err != nil || parsed.ID != "card-1" {
		t.Fatalf("valid card: matched=%v err=%v parsed=%+v", matched, err, parsed)
	}
}
