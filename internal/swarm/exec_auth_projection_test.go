package swarm

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
)

func TestRotateExecTokenSerializesMintAndMemberProjection(t *testing.T) {
	h := newTestHarness(t, withStoppedWatchdog(), withStoppedWaker())
	f := h.initSwarm("coord-exec-rotation", "token rotation", "preserve member identity")
	f.spawn("exec-worker", RoleWorker, "", func(r *SpawnMemberRequest) { r.Transport = TransportExec; r.StartParked = true })
	stopSurgeryFixtureBackground(t, h.mgr)
	live := f.live()
	live.mu.Lock()
	// A fresh issuer must honor the generation saved by an earlier process.
	live.state.Members["exec-worker"].ExecTokenGeneration = 40
	live.mu.Unlock()

	entered, resume := make(chan struct{}), make(chan struct{})
	var paused, release sync.Once
	iss, err := execauth.NewIssuerWithClock(strings.Repeat("r", execauth.MinKeyBytes), func() time.Time {
		paused.Do(func() { close(entered); <-resume })
		return time.Now().UTC()
	})
	noErr(t, err, "new paused issuer")
	h.mgr.SetExecAuthIssuer(iss)
	unblock := func() { release.Do(func() { close(resume) }) }
	t.Cleanup(unblock)
	type result struct {
		env activeconv.ExecAuthEnvelope
		err error
	}
	first, second := make(chan result, 1), make(chan result, 1)
	go func() {
		env, err := h.mgr.RotateExecToken(f.id, "exec-worker", time.Hour)
		first <- result{env, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("rotation never reached the paused issuer")
	}
	if live.mu.TryLock() {
		live.mu.Unlock()
		unblock()
		<-first
		t.Fatal("member replacement could acquire the aggregate while old-identity mint was in progress")
	}
	go func() {
		env, err := h.mgr.RotateExecToken(f.id, "exec-worker", time.Hour)
		second <- result{env, err}
	}()
	unblock()
	wait := func(ch <-chan result) result {
		t.Helper()
		select {
		case r := <-ch:
			noErr(t, r.err, "rotate executable token")
			return r
		case <-time.After(5 * time.Second):
			t.Fatal("token rotation did not finish")
			return result{}
		}
	}
	old, successor := wait(first), wait(second)
	if _, err := iss.Verify(old.env.ExecToken); !errors.Is(err, execauth.ErrTokenRevoked) {
		t.Fatalf("first rotation should be superseded: %v", err)
	}
	claims, err := iss.Verify(successor.env.ExecToken)
	noErr(t, err, "verify successor token")
	if claims.Generation != 42 {
		t.Fatalf("rotations did not honor persisted generation 40: got %d", claims.Generation)
	}
	mem, err := h.mgr.VerifyExecMemberBinding(claims)
	noErr(t, err, "verify live successor binding")
	if mem.ExecTokenGeneration != claims.Generation || mem.ExecTokenID != claims.TokenID {
		t.Fatal("live token projection differs from issuer authority")
	}
	cached, ok := h.mgr.ExecAuthEnvelope(f.id, "exec-worker")
	if !ok || cached.ExecToken != successor.env.ExecToken {
		t.Fatal("older rotation overwrote successor cache")
	}

	// Replacement is allowed after the operation boundary. Its new rotation
	// must bind only the new identity, and no late cleanup may revoke it.
	live.mu.Lock()
	replacement := cloneMember(live.state.Members["exec-worker"])
	replacement.PublicID = "replacement-public-id"
	live.state.Members["exec-worker"] = replacement
	live.mu.Unlock()
	newIdentity, err := h.mgr.RotateExecToken(f.id, "exec-worker", time.Hour)
	noErr(t, err, "rotate replacement identity")
	newClaims, err := iss.Verify(newIdentity.ExecToken)
	noErr(t, err, "verify replacement token remains valid")
	_, err = h.mgr.VerifyExecMemberBinding(newClaims)
	noErr(t, err, "verify replacement scope")
	if newClaims.PublicID != replacement.PublicID || newClaims.Generation != 43 {
		t.Fatal("replacement received stale identity or generation")
	}
}
