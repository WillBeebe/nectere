package comlinkbridge

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestJitterDurationCappedBounds(t *testing.T) {
	if DefaultRedialMaxDelay != 45*time.Second {
		t.Fatalf("DefaultRedialMaxDelay = %v, want 45s", DefaultRedialMaxDelay)
	}
	if DefaultAuthBreakerMaxDelay != 5*time.Minute {
		t.Fatalf("DefaultAuthBreakerMaxDelay = %v, want 5m", DefaultAuthBreakerMaxDelay)
	}

	const samples = 500
	sawBelowCap := false
	for range samples {
		got := JitterDurationCapped(45*time.Second, 45*time.Second)
		if got < 36*time.Second || got > 45*time.Second {
			t.Fatalf("JitterDurationCapped(45s, 45s) = %v, want [36s, 45s]", got)
		}
		if got < 45*time.Second {
			sawBelowCap = true
		}
	}
	if !sawBelowCap {
		t.Fatal("expected jittered samples below 45s cap")
	}

	for range samples {
		got := JitterDurationCapped(10*time.Second, 45*time.Second)
		if got < 8*time.Second || got > 12*time.Second {
			t.Fatalf("JitterDurationCapped(10s, 45s) = %v, want [8s, 12s]", got)
		}
	}

	for range samples {
		got := JitterDurationCapped(60*time.Second, 45*time.Second)
		if got != 45*time.Second {
			t.Fatalf("JitterDurationCapped(60s, 45s) = %v, want 45s", got)
		}
	}

	for _, d := range []time.Duration{0, -5 * time.Second} {
		if got := JitterDurationCapped(d, 45*time.Second); got != time.Millisecond {
			t.Fatalf("JitterDurationCapped(%v, 45s) = %v, want 1ms", d, got)
		}
	}
	if got := JitterDurationCapped(0, 200*time.Microsecond); got != 200*time.Microsecond {
		t.Fatalf("JitterDurationCapped(0, 200us) = %v, want 200us", got)
	}

	for _, maxDelay := range []time.Duration{0, -1 * time.Second} {
		sawAboveBase := false
		for range samples {
			got := JitterDurationCapped(10*time.Second, maxDelay)
			if got < 8*time.Second || got > 12*time.Second {
				t.Fatalf("JitterDurationCapped(10s, %v) = %v, want [8s, 12s]", maxDelay, got)
			}
			if got > 10*time.Second {
				sawAboveBase = true
			}
		}
		if !sawAboveBase {
			t.Fatalf("expected uncapped jitter sample > 10s for maxDelay=%v", maxDelay)
		}
	}
}

func TestWakeRedialAll_ImmediateForNonRedialingAndGuards(t *testing.T) {
	var nilBridge *FederationBridge
	var nilSessions *PeerSessions
	nilBridge.WakeRedialAll()
	nilSessions.WakeRedialAll()

	selfNum := testPeerNum("self", "1")
	wsPeer := testPeerNum("ws", "2")
	workerPeer := testPeerNum("wk", "3")
	inboundPeer := testPeerNum("in", "4")

	nilClientFed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: wsPeer,
		RedialBaseDelay:   10 * time.Second,
		RedialMaxDelay:    45 * time.Second,
	})
	nilClientFed.WakeRedialAll()
	nilClientFed.mu.Lock()
	if len(nilClientFed.circuits) != 0 {
		nilClientFed.mu.Unlock()
		t.Fatal("expected WakeRedialAll with nil client to be a no-op")
	}
	nilClientFed.mu.Unlock()

	dialed := make(chan string, 8)
	var callSeq atomic.Int32
	cl, _, _, _ := startControllableGlareHandset(t, selfNum, nil, func(to string, _ func(Event)) string {
		dialed <- to
		return fmt.Sprintf("%064x", 0xA100+callSeq.Add(1))
	})
	fed := newTestFedBridge(t, cl, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: selfNum + "," + wsPeer,
		AllowedWorkersRaw: workerPeer,
		RedialBaseDelay:   10 * time.Second,
		RedialMaxDelay:    45 * time.Second,
	})
	fed.mu.Lock()
	fed.circuits[inboundPeer] = &hostCircuit{
		peerNumber: inboundPeer,
		state:      CircuitReconnecting,
		inbound:    true,
		streams:    map[streamKey]*virtualStream{},
		protocols:  map[string]string{},
	}
	fed.mu.Unlock()

	start := time.Now()
	fed.WakeRedialAll()

	seen := map[string]int{}
	for range 2 {
		peer := mustRecv(t, dialed, 2*time.Second, "immediate redial")
		seen[peer]++
	}
	if elapsed := time.Since(start); elapsed >= 4*time.Second {
		t.Fatalf("expected immediate redial skipping initial sleep, took %v", elapsed)
	}
	if seen[wsPeer] != 1 || seen[workerPeer] != 1 {
		t.Fatalf("unexpected dialed peers: %+v", seen)
	}
	assertNoRecv(t, dialed, 150*time.Millisecond, "unexpected extra dial")

	fed.mu.Lock()
	_, hasSelf := fed.circuits[selfNum]
	fed.mu.Unlock()
	if hasSelf {
		t.Fatal("WakeRedialAll must not create a circuit for selfNumber")
	}
	for _, peer := range []string{wsPeer, workerPeer} {
		waitCondition(t, 2*time.Second, "circuit dialing for "+peer, func() bool {
			info, ok := fed.CircuitInfo(peer)
			return ok && info.State == CircuitDialing && info.CallID != ""
		})
	}

	// Closed bridge must remain a no-op.
	fed.Close()
	fed.WakeRedialAll()
	assertNoRecv(t, dialed, 100*time.Millisecond, "dial after Close")
}

func TestWakeRedialAll_AlreadyRedialingNoDuplicateOrRace(t *testing.T) {
	selfNum := testPeerNum("self", "5")
	peerNum := testPeerNum("peer", "6")
	wantCall := fmt.Sprintf("%064x", 0xB202)

	var (
		dialCount atomic.Int32
		active    atomic.Int32
		maxActive atomic.Int32
	)
	dial1Entered := make(chan struct{})
	dial1Release := make(chan struct{})
	dial2Entered := make(chan struct{})
	dial2Release := make(chan struct{})
	var rel1Once, rel2Once sync.Once
	release1 := func() { rel1Once.Do(func() { close(dial1Release) }) }
	release2 := func() { rel2Once.Do(func() { close(dial2Release) }) }
	t.Cleanup(func() {
		release1()
		release2()
	})

	cl, _, _, _ := startControllableGlareHandset(t, selfNum, nil, func(_ string, _ func(Event)) string {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer active.Add(-1)

		switch dialCount.Add(1) {
		case 1:
			close(dial1Entered)
			<-dial1Release
			return ""
		case 2:
			close(dial2Entered)
			<-dial2Release
			return wantCall
		default:
			return ""
		}
	})

	fed := newTestFedBridge(t, cl, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   5 * time.Second,
		RedialMaxDelay:    30 * time.Second,
	})

	fed.TriggerRedialAll()
	var origWake chan struct{}
	fed.mu.Lock()
	c := fed.circuits[peerNum]
	if c == nil || !c.redialing || c.redialWake == nil {
		var msg string
		if c != nil {
			msg = fmt.Sprintf("redialing=%v wake=%v state=%s", c.redialing, c.redialWake != nil, c.state)
		} else {
			msg = "<nil>"
		}
		fed.mu.Unlock()
		t.Fatalf("expected active redial loop with wake channel, got %s", msg)
	}
	if cap(c.redialWake) != 1 {
		capVal := cap(c.redialWake)
		fed.mu.Unlock()
		t.Fatalf("cap(redialWake) = %d, want 1", capVal)
	}
	origWake = c.redialWake
	fed.mu.Unlock()

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fed.WakeRedialAll()
		}()
	}
	wg.Wait()

	mustRecv(t, dial1Entered, 2*time.Second, "first woken dial")

	// Waking while Dial is in flight must not cancel/respawn the loop, and must
	// coalesce into a single immediate retry once the failed attempt returns.
	fed.mu.Lock()
	if cur := fed.circuits[peerNum]; cur == nil || !cur.redialing || cur.redialWake != origWake {
		fed.mu.Unlock()
		t.Fatal("WakeRedialAll replaced active redial attempt instead of signaling it")
	}
	fed.mu.Unlock()

	for range 8 {
		fed.WakeRedialAll()
	}
	release1()

	mustRecv(t, dial2Entered, 2*time.Second, "second dial from coalesced wake")
	fed.mu.Lock()
	if cur := fed.circuits[peerNum]; cur == nil || !cur.redialing || cur.redialWake != origWake {
		fed.mu.Unlock()
		t.Fatal("redial attempt changed between retries")
	}
	fed.mu.Unlock()

	release2()
	waitCondition(t, 2*time.Second, "redial completed", func() bool {
		fed.mu.Lock()
		defer fed.mu.Unlock()
		cur := fed.circuits[peerNum]
		return cur != nil && cur.state == CircuitDialing && cur.callID == wantCall &&
			!cur.redialing && cur.redialCancel == nil && cur.redialWake == nil
	})
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("max concurrent redial dials = %d, want 1", got)
	}
	if got := dialCount.Load(); got != 2 {
		t.Fatalf("total dial attempts = %d, want 2", got)
	}
}

func TestWakeRedialAll_ResetsBackoffDelay(t *testing.T) {
	selfNum := testPeerNum("self", "7")
	peerNum := testPeerNum("peer", "8")
	finalCall := fmt.Sprintf("%064x", 0xC303)

	attempts := make(chan int32, 16)
	var seq atomic.Int32
	cl, _, _, _ := startControllableGlareHandset(t, selfNum, nil, func(_ string, _ func(Event)) string {
		n := seq.Add(1)
		attempts <- n
		if n >= 8 {
			return finalCall
		}
		return ""
	})

	fed := newTestFedBridge(t, cl, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    10 * time.Second,
	})
	fed.TriggerRedialAll()

	// After 6 failed attempts starting at 20ms, delay reaches 1280ms
	// (minimum jittered sleep 1024ms).
	for want := int32(1); want <= 6; want++ {
		if got := mustRecv(t, attempts, 5*time.Second, fmt.Sprintf("attempt %d", want)); got != want {
			t.Fatalf("attempt = %d, want %d", got, want)
		}
	}
	time.Sleep(30 * time.Millisecond)

	fed.WakeRedialAll()
	if got := mustRecv(t, attempts, 800*time.Millisecond, "woken attempt 7"); got != 7 {
		t.Fatalf("attempt = %d, want 7", got)
	}
	// Reset delay to 20ms means after attempt 7 fails, delay is 40ms ([32, 48]ms)
	// rather than 2560ms (minimum jittered sleep 2048ms).
	if got := mustRecv(t, attempts, 1000*time.Millisecond, "post-reset attempt 8"); got != 8 {
		t.Fatalf("attempt = %d, want 8", got)
	}
	waitCondition(t, 2*time.Second, "final call established", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitDialing && info.CallID == finalCall
	})
}

func TestWakeRedialAll_StaleExitDoesNotClobberNewAttempt(t *testing.T) {
	selfNum := testPeerNum("self", "9")
	peerNum := testPeerNum("peer", "a")
	staleCall := fmt.Sprintf("%064x", 0xD401)
	freshCall := fmt.Sprintf("%064x", 0xD402)

	staleEntered, staleRelease := make(chan struct{}), make(chan struct{})
	freshEntered, freshRelease := make(chan struct{}), make(chan struct{})
	var sOnce, fOnce, seOnce, feOnce sync.Once
	releaseStale := func() { sOnce.Do(func() { close(staleRelease) }) }
	releaseFresh := func() { fOnce.Do(func() { close(freshRelease) }) }
	t.Cleanup(func() {
		releaseStale()
		releaseFresh()
	})

	cl1, hangupCh1, _, _ := startControllableGlareHandset(t, selfNum, nil, func(_ string, _ func(Event)) string {
		seOnce.Do(func() { close(staleEntered) })
		<-staleRelease
		return staleCall
	})
	cl2, _, _, _ := startControllableGlareHandset(t, selfNum, nil, func(_ string, _ func(Event)) string {
		feOnce.Do(func() { close(freshEntered) })
		<-freshRelease
		return freshCall
	})

	fed := newTestFedBridge(t, cl1, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   5 * time.Second,
		RedialMaxDelay:    30 * time.Second,
	})
	fed.WakeRedialAll()
	mustRecv(t, staleEntered, 2*time.Second, "stale dial entered")

	fed.mu.Lock()
	wake1 := fed.circuits[peerNum].redialWake
	fed.mu.Unlock()

	// Replace client and start a fresh attempt while stale dial goroutine is still finishing.
	fed.SwapClient(cl2)
	fed.WakeRedialAll()
	mustRecv(t, freshEntered, 2*time.Second, "fresh dial entered")

	fed.mu.Lock()
	wake2 := fed.circuits[peerNum].redialWake
	fed.mu.Unlock()
	if wake2 == nil || wake2 == wake1 {
		t.Fatal("expected distinct redialWake channel for replacement attempt")
	}

	releaseStale()
	// Give stale attempt time to finish exit path; cl1's Dial context was canceled
	// on SwapClient, so either hangupCh1 is hit (if RPC beat cancel) or Dial returned
	// canceled and exited via clearRedialIfOwner.
	select {
	case <-hangupCh1:
	case <-time.After(100 * time.Millisecond):
	}

	fed.mu.Lock()
	cur := fed.circuits[peerNum]
	okOwner := cur != nil && cur.redialing && cur.redialWake == wake2 && cur.redialCancel != nil && cur.state == CircuitReconnecting && cur.callID == ""
	var diag string
	if !okOwner {
		if cur == nil {
			diag = "<nil>"
		} else {
			diag = fmt.Sprintf("redialing=%v sameWake=%v hasCancel=%v state=%s callID=%q",
				cur.redialing, cur.redialWake == wake2, cur.redialCancel != nil, cur.state, cur.callID)
		}
	}
	fed.mu.Unlock()
	if !okOwner {
		t.Fatalf("stale redial exit clobbered active attempt: %s", diag)
	}

	releaseFresh()
	waitCondition(t, 2*time.Second, "fresh call established", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitDialing && info.CallID == freshCall
	})

	// Also verify the dErr==nil Dial-return branch when ownership changed before
	// Dial observed cancellation: stale call must be hung up without clearing the
	// replacement wake channel.
	raceEntered, raceRelease := make(chan struct{}), make(chan struct{})
	var reOnce, rrOnce sync.Once
	releaseRace := func() { rrOnce.Do(func() { close(raceRelease) }) }
	t.Cleanup(releaseRace)
	raceCall := fmt.Sprintf("%064x", 0xD403)
	cl3, hangupCh3, _, _ := startControllableGlareHandset(t, selfNum, nil, func(_ string, _ func(Event)) string {
		reOnce.Do(func() { close(raceEntered) })
		<-raceRelease
		return raceCall
	})
	fed3 := newTestFedBridge(t, cl3, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   5 * time.Second,
		RedialMaxDelay:    30 * time.Second,
	})
	fed3.WakeRedialAll()
	mustRecv(t, raceEntered, 2*time.Second, "race dial entered")

	replacementWake := make(chan struct{}, 1)
	fed3.mu.Lock()
	fed3.circuits[peerNum].redialWake = replacementWake
	fed3.mu.Unlock()

	releaseRace()
	if got := mustRecv(t, hangupCh3, 2*time.Second, "stale dial hangup"); got != raceCall {
		t.Fatalf("hung up call = %q, want %q", got, raceCall)
	}
	fed3.mu.Lock()
	cur3 := fed3.circuits[peerNum]
	preserved := cur3 != nil && cur3.redialing && cur3.redialWake == replacementWake && cur3.callID == "" && cur3.state == CircuitReconnecting
	fed3.mu.Unlock()
	if !preserved {
		t.Fatal("stale successful Dial cleared replacement redialWake or modified circuit state")
	}
}

func TestWakeRedialAll_ConcurrentCloseNoWaitGroupRace(t *testing.T) {
	selfNum := testPeerNum("self", "b")
	peerNum := testPeerNum("peer", "c")

	for range 20 {
		cl, _, _, _ := startControllableGlareHandset(t, selfNum, nil, func(_ string, _ func(Event)) string {
			return ""
		})
		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
			SelfNumber:        selfNum,
			WorkspacePeersRaw: peerNum,
			RedialBaseDelay:   10 * time.Millisecond,
			RedialMaxDelay:    100 * time.Millisecond,
		})
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				fed.WakeRedialAll()
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			fed.Close()
		}()
		close(start)
		wg.Wait()
	}
}
