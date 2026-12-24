package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	"github.com/WillBeebe/speculum"
	"golang.org/x/sys/unix"
)

type testFixture struct {
	t           *testing.T
	root        string
	configPath  string
	requester   exchange.Config
	provider    exchange.Config
	reqParty    pactum.Keypair
	provParty   pactum.Keypair
	provGrant   ed25519.PrivateKey
	provGrantPk ed25519.PublicKey
	builderID   nex.Identity
	builderPub  nex.Public
	ledger      *compute.Ledger
	nowMu       sync.Mutex
	nowTime     time.Time
}

func newTestFixture(t *testing.T) *testFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	reqDir := filepath.Join(root, "req-state")
	reqWS := filepath.Join(root, "req-work")
	provDir := filepath.Join(root, "prov-state")
	provWS := filepath.Join(root, "prov-work")
	for _, d := range []string{reqDir, filepath.Join(reqWS, "out"), provDir, filepath.Join(provWS, "out")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(provWS, "out", "result.txt"), []byte("verified-output\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	reqParty, err := pactum.GenerateKeypair("requester")
	if err != nil {
		t.Fatal(err)
	}
	provParty, err := pactum.GenerateKeypair("provider")
	if err != nil {
		t.Fatal(err)
	}
	reqGrantPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	provGrantPub, provGrantPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	reqBuilderID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	reqBuilderPub, err := reqBuilderID.Public()
	if err != nil {
		t.Fatal(err)
	}
	provBuilderID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	provBuilderPub, err := provBuilderID.Public()
	if err != nil {
		t.Fatal(err)
	}

	reqSpec := leaseworker.Spec{
		Workspace:      reqWS,
		Command:        []string{"/bin/echo", "ok"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 60,
	}
	provSpec := leaseworker.Spec{
		Workspace:      provWS,
		Command:        []string{"/bin/echo", "ok"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 60,
	}

	reqCfg := exchange.Config{
		Dir:        reqDir,
		Credential: "keychain:" + strings.Repeat("a", 32),
		Machine:    fabrica.Machine{ID: "requester", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: compute.Profile{
			Name:      "local-profile",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/result.txt"},
			Spec:      reqSpec,
			MaxCharge: 0,
		},
		Peer:     strings.Repeat("b", 128),
		DaemonID: strings.Repeat("c", 64),
		Pins: exchange.Pins{
			Party:   provParty.PublicDoc(),
			Grant:   provGrantPub,
			Builder: provBuilderPub,
		},
		Enabled: true,
	}
	provCfg := exchange.Config{
		Dir:        provDir,
		Credential: "keychain:" + strings.Repeat("d", 32),
		Machine:    fabrica.Machine{ID: "provider", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: compute.Profile{
			Name:      "remote-profile",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/result.txt"},
			Spec:      provSpec,
			MaxCharge: 0,
		},
		Peer:     strings.Repeat("e", 128),
		DaemonID: strings.Repeat("f", 64),
		Pins: exchange.Pins{
			Party:   reqParty.PublicDoc(),
			Grant:   reqGrantPub,
			Builder: reqBuilderPub,
		},
		Enabled: true,
	}

	cfgPath := filepath.Join(root, "requester.json")
	rawCfg, err := json.Marshal(reqCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, rawCfg, 0o600); err != nil {
		t.Fatal(err)
	}

	f := &testFixture{
		t:           t,
		root:        root,
		configPath:  cfgPath,
		requester:   reqCfg,
		provider:    provCfg,
		reqParty:    reqParty,
		provParty:   provParty,
		provGrant:   provGrantPriv,
		provGrantPk: provGrantPub,
		builderID:   provBuilderID,
		builderPub:  provBuilderPub,
		nowTime:     time.Now().UTC().Truncate(time.Second),
	}

	l, err := compute.OpenLedger(compute.LedgerConfig{
		Path:    filepath.Join(provDir, "provider.sqlite"),
		Machine: provCfg.Machine,
		Key:     provGrantPriv,
		Now:     f.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Ready(t.Context()); err != nil {
		l.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	f.ledger = l
	return f
}

func (f *testFixture) now() time.Time {
	f.nowMu.Lock()
	defer f.nowMu.Unlock()
	return f.nowTime
}

func (f *testFixture) advance(d time.Duration) {
	f.nowMu.Lock()
	defer f.nowMu.Unlock()
	f.nowTime = f.nowTime.Add(d)
}

func (f *testFixture) fakeSleep(_ context.Context, d time.Duration) error {
	f.advance(d)
	return nil
}

func (f *testFixture) makeJob(mutate func(*compute.Job)) compute.Job {
	f.t.Helper()
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		f.t.Fatal(err)
	}
	id := hex.EncodeToString(nonce[:])
	s := f.provider.Profile.Spec
	j := compute.Job{
		Request: fabrica.ReserveRequest{
			RequestID:       id,
			Owner:           f.requester.Machine.ID,
			AllowedMachines: []string{f.provider.Machine.ID},
			CPUMilli:        f.provider.Machine.CPUMilli,
			MemoryMiB:       f.provider.Machine.MemoryMiB,
			DurationSeconds: int64(s.TimeoutSeconds),
			MaxBudget:       0,
		},
		TaskID:        nex.Hash("compute/" + id),
		Generation:    1,
		Provider:      f.provider.Machine.ID,
		Profile:       f.provider.Profile.Name,
		Isolation:     f.provider.Profile.Isolation,
		ProfileDigest: s.Digest(s.Workspace),
		Outputs:       append([]string(nil), f.provider.Profile.Outputs...),
		MaxCharge:     0,
		Deadline:      f.now().Add(time.Duration(s.TimeoutSeconds) * time.Second),
	}
	if mutate != nil {
		mutate(&j)
	}
	return j
}

func (f *testFixture) bindRequest(j compute.Job) compute.Request {
	f.t.Helper()
	aReq, err := compute.Approve(j, f.reqParty)
	if err != nil {
		f.t.Fatal(err)
	}
	aProv, err := compute.Approve(j, f.provParty)
	if err != nil {
		f.t.Fatal(err)
	}
	pins := map[string]string{
		f.reqParty.PartyID:  f.reqParty.PublicKey,
		f.provParty.PartyID: f.provParty.PublicKey,
	}
	ag, err := compute.Bind(j, []pactum.Approval{aReq, aProv}, pins)
	if err != nil {
		f.t.Fatal(err)
	}
	return compute.Request{
		Job:        j,
		Agreement:  ag,
		ProtocolID: nex.Hash("proto/" + j.Request.RequestID),
	}
}

func (f *testFixture) buildEvidence(j compute.Job) []byte {
	f.t.Helper()
	ev, err := compute.BuildEvidence(j, f.provider.Profile.Spec.Workspace, &f.builderID)
	if err != nil {
		f.t.Fatal(err)
	}
	return ev
}

func (f *testFixture) opts(call callFunc) runOptions {
	return runOptions{
		Call:         call,
		Now:          f.now,
		Sleep:        f.fakeSleep,
		RPCTimeout:   5 * time.Second,
		PollInterval: 100 * time.Millisecond,
		SettleGrace:  500 * time.Millisecond,
	}
}

func assertAgentReport(t *testing.T, raw []byte, wantJob compute.Job) {
	t.Helper()
	var rep struct {
		Schema  string `json:"schema"`
		Project string `json:"project"`
		Status  string `json:"status"`
		Result  struct {
			RequestID string `json:"request_id"`
			JobDigest string `json:"job_digest"`
			Provider  string `json:"provider"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("decode agent report: %v\nraw: %s", err, raw)
	}
	if rep.Schema != speculum.AgentReportSchema {
		t.Fatalf("schema = %q, want %q", rep.Schema, speculum.AgentReportSchema)
	}
	if rep.Status != string(speculum.StatusOK) {
		t.Fatalf("status = %q, want %q", rep.Status, speculum.StatusOK)
	}
	if rep.Result.RequestID != wantJob.Request.RequestID {
		t.Fatalf("request_id = %q, want %q", rep.Result.RequestID, wantJob.Request.RequestID)
	}
	if rep.Result.JobDigest != compute.JobDigest(wantJob) {
		t.Fatalf("job_digest = %q, want %q", rep.Result.JobDigest, compute.JobDigest(wantJob))
	}
	if rep.Result.Provider != wantJob.Provider {
		t.Fatalf("provider = %q, want %q", rep.Result.Provider, wantJob.Provider)
	}
}

func TestRunSuccessAndNoSecondSideEffect(t *testing.T) {
	f := newTestFixture(t)
	checkpoint := filepath.Join(f.root, "job.checkpoint.json")

	var mu sync.Mutex
	counts := map[string]int{}
	var offered compute.Job
	statusPolls := 0

	call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		counts[cmd.Op]++
		switch cmd.Op {
		case "offer":
			offered = f.makeJob(nil)
			j := offered
			return exchange.Response{Offer: &j}, nil
		case "reserve":
			// Checkpoint MUST already be durably written with private perms before reserve.
			st, err := os.Lstat(checkpoint)
			if err != nil {
				t.Fatalf("checkpoint missing before reserve: %v", err)
			}
			if !st.Mode().IsRegular() || st.Mode().Perm() != 0o600 {
				t.Fatalf("checkpoint mode = %v, want regular 0600", st.Mode())
			}
			req := f.bindRequest(*cmd.Job)
			d, err := f.ledger.Reserve(ctx, req)
			if err != nil {
				return exchange.Response{}, err
			}
			return exchange.Response{Decision: &d}, nil
		case "start":
			d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
			if err != nil {
				return exchange.Response{}, err
			}
			return exchange.Response{Decision: &d}, nil
		case "status":
			statusPolls++
			d, err := f.ledger.Status(ctx, cmd.ID)
			if err != nil {
				return exchange.Response{}, err
			}
			if d.State == compute.Running && statusPolls >= 2 {
				ev := f.buildEvidence(d.Request.Job)
				d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, ev, "")
				if err != nil {
					return exchange.Response{}, err
				}
			}
			return exchange.Response{Decision: &d}, nil
		default:
			t.Fatalf("unexpected op %q", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	var out1 bytes.Buffer
	if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out1); err != nil {
		t.Fatalf("first run failed: %v", err)
	}
	assertAgentReport(t, out1.Bytes(), offered)
	if counts["offer"] != 1 || counts["reserve"] != 1 || counts["start"] != 1 || counts["status"] != 2 {
		t.Fatalf("unexpected RPC counts after first run: %v", counts)
	}

	// Capture exact bytes and inode of checkpoint before replay.
	origBytes, err := os.ReadFile(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	var st1 unix.Stat_t
	if err := unix.Lstat(checkpoint, &st1); err != nil {
		t.Fatal(err)
	}

	// Second run on the same checkpoint must NOT fetch a new offer, overwrite
	// the file, or start a second execution.
	var out2 bytes.Buffer
	if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out2); err != nil {
		t.Fatalf("second run replay failed: %v", err)
	}
	assertAgentReport(t, out2.Bytes(), offered)
	if counts["offer"] != 1 || counts["reserve"] != 2 || counts["start"] != 1 || counts["status"] != 2 {
		t.Fatalf("replay triggered unexpected side effects: %v", counts)
	}
	afterBytes, err := os.ReadFile(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(origBytes, afterBytes) {
		t.Fatal("checkpoint file contents changed on replay")
	}
	var st2 unix.Stat_t
	if err := unix.Lstat(checkpoint, &st2); err != nil {
		t.Fatal(err)
	}
	if st1.Ino != st2.Ino || st1.Dev != st2.Dev {
		t.Fatal("checkpoint file was replaced on replay")
	}
}

func TestRunDeniedFailsClosed(t *testing.T) {
	f := newTestFixture(t)
	// Occupy the single provider slot with an unrelated reservation so the
	// new job is genuinely denied by the Fabrica ledger.
	blocker := f.makeJob(nil)
	if _, err := f.ledger.Reserve(t.Context(), f.bindRequest(blocker)); err != nil {
		t.Fatal(err)
	}

	checkpoint := filepath.Join(f.root, "denied.json")
	counts := map[string]int{}
	call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		counts[cmd.Op]++
		switch cmd.Op {
		case "offer":
			j := f.makeJob(nil)
			return exchange.Response{Offer: &j}, nil
		case "reserve":
			d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
			if err != nil {
				return exchange.Response{}, err
			}
			return exchange.Response{Decision: &d}, nil
		default:
			t.Fatalf("unexpected op %q after denial", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	var out bytes.Buffer
	err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out)
	if err == nil || !strings.Contains(err.Error(), "denied") {
		t.Fatalf("expected denied error, got %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected empty stdout on denial, got %q", out.String())
	}
	if counts["offer"] != 1 || counts["reserve"] != 1 || counts["start"] != 0 || counts["status"] != 0 {
		t.Fatalf("unexpected counts on denial: %v", counts)
	}
}

func TestRunReleasedWithReasonFailsClosed(t *testing.T) {
	f := newTestFixture(t)
	checkpoint := filepath.Join(f.root, "failed-release.json")
	call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		switch cmd.Op {
		case "offer":
			j := f.makeJob(nil)
			return exchange.Response{Offer: &j}, nil
		case "reserve":
			d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
			return exchange.Response{Decision: &d}, err
		case "start":
			d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
			return exchange.Response{Decision: &d}, err
		case "status":
			d, err := f.ledger.Status(ctx, cmd.ID)
			if err != nil {
				return exchange.Response{}, err
			}
			d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, nil, "worker failed or canceled")
			return exchange.Response{Decision: &d}, err
		default:
			t.Fatalf("unexpected op %q", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	var out bytes.Buffer
	err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out)
	if err == nil || !strings.Contains(err.Error(), "worker failed or canceled") {
		t.Fatalf("expected release failure reason, got %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected empty stdout, got %q", out.String())
	}
}

func TestRunBoundedTimeoutAndCancel(t *testing.T) {
	f := newTestFixture(t)
	checkpoint := filepath.Join(f.root, "timeout.json")

	statusCalls := 0
	call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		switch cmd.Op {
		case "offer":
			j := f.makeJob(nil)
			return exchange.Response{Offer: &j}, nil
		case "reserve":
			d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
			return exchange.Response{Decision: &d}, err
		case "start":
			d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
			return exchange.Response{Decision: &d}, err
		case "status":
			statusCalls++
			d, err := f.ledger.Status(ctx, cmd.ID)
			return exchange.Response{Decision: &d}, err
		default:
			t.Fatalf("unexpected op %q", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	opts := f.opts(call)
	opts.PollInterval = 100 * time.Millisecond
	opts.MaxWait = 350 * time.Millisecond

	var out bytes.Buffer
	err := runRecoverable(t.Context(), f.requester, checkpoint, opts, &out)
	if err == nil || !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), checkpoint) {
		t.Fatalf("expected bounded timeout with resume path, got %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected empty stdout on timeout, got %q", out.String())
	}
	if statusCalls < 1 || statusCalls > 5 {
		t.Fatalf("expected bounded status polls, got %d", statusCalls)
	}

	// Now test context cancellation on resume of the same still-running checkpoint.
	cancelCtx, cancel := context.WithCancel(t.Context())
	optsCancel := f.opts(call)
	optsCancel.Sleep = func(ctx context.Context, d time.Duration) error {
		cancel()
		return ctx.Err()
	}
	err = runRecoverable(cancelCtx, f.requester, checkpoint, optsCancel, &out)
	if err == nil || !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), checkpoint) {
		t.Fatalf("expected canceled error with resume path, got %v", err)
	}
}

func TestRunExpiredGrantRefusesStart(t *testing.T) {
	f := newTestFixture(t)
	checkpoint := filepath.Join(f.root, "expired-grant.json")
	j := f.makeJob(nil)
	d, err := f.ledger.Reserve(t.Context(), f.bindRequest(j))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(checkpoint, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Advance clock past the grant expiry before running.
	f.advance(2 * time.Minute)

	call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		switch cmd.Op {
		case "reserve":
			return exchange.Response{Decision: &d}, nil
		case "start":
			t.Fatal("must not call start on expired grant")
			return exchange.Response{}, nil
		default:
			t.Fatalf("unexpected op %q", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	var out bytes.Buffer
	err = runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out)
	if err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected expired error, got %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected empty stdout, got %q", out.String())
	}
}

func TestRunAmbiguousStartRecovery(t *testing.T) {
	t.Run("start committed on provider before transport error", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "ambiguous-committed.json")

		counts := map[string]int{}
		var offered compute.Job
		failStartOnce := true

		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			counts[cmd.Op]++
			switch cmd.Op {
			case "offer":
				offered = f.makeJob(nil)
				j := offered
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
				return exchange.Response{Decision: &d}, err
			case "start":
				// Provider commits Begin, then the reply is lost over the wire!
				if _, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence); err != nil {
					return exchange.Response{}, err
				}
				if failStartOnce {
					failStartOnce = false
					return exchange.Response{}, errors.New("connection reset while awaiting start reply")
				}
				t.Fatal("start must never be called a second time when already committed")
				return exchange.Response{}, nil
			case "status":
				d, err := f.ledger.Status(ctx, cmd.ID)
				if err != nil {
					return exchange.Response{}, err
				}
				if d.State == compute.Running {
					ev := f.buildEvidence(d.Request.Job)
					d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, ev, "")
					return exchange.Response{Decision: &d}, err
				}
				return exchange.Response{Decision: &d}, nil
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}

		var out1 bytes.Buffer
		err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out1)
		if err == nil || !strings.Contains(err.Error(), "outcome unknown") || !strings.Contains(err.Error(), "nectere-compute run "+checkpoint) {
			t.Fatalf("expected unknown start error with resume instruction, got %v", err)
		}
		if out1.Len() != 0 {
			t.Fatalf("expected empty stdout on ambiguous start, got %q", out1.String())
		}
		if counts["start"] != 1 {
			t.Fatalf("start called %d times, want 1 (must never blindly retry)", counts["start"])
		}

		// Resuming the exact same FILE queries reserve -> sees Running -> skips
		// start -> polls status -> verifies evidence and emits agent-report/v1.
		var out2 bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out2); err != nil {
			t.Fatalf("ambiguous recovery failed: %v", err)
		}
		assertAgentReport(t, out2.Bytes(), offered)
		if counts["offer"] != 1 || counts["reserve"] != 2 || counts["start"] != 1 || counts["status"] != 1 {
			t.Fatalf("unexpected counts after ambiguous recovery: %v", counts)
		}
	})

	t.Run("start never reached provider before transport error", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "ambiguous-unstarted.json")

		counts := map[string]int{}
		var offered compute.Job
		dropFirstStart := true

		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			counts[cmd.Op]++
			switch cmd.Op {
			case "offer":
				offered = f.makeJob(nil)
				j := offered
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
				return exchange.Response{Decision: &d}, err
			case "start":
				if dropFirstStart {
					dropFirstStart = false
					return exchange.Response{}, errors.New("socket EOF before delivery")
				}
				d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
				return exchange.Response{Decision: &d}, err
			case "status":
				d, err := f.ledger.Status(ctx, cmd.ID)
				if err != nil {
					return exchange.Response{}, err
				}
				ev := f.buildEvidence(d.Request.Job)
				d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, ev, "")
				return exchange.Response{Decision: &d}, err
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}

		var out1 bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out1); err == nil {
			t.Fatal("expected first run to fail closed on start error")
		}
		if counts["start"] != 1 {
			t.Fatalf("first run called start %d times, want 1", counts["start"])
		}

		var out2 bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out2); err != nil {
			t.Fatalf("second run recovery failed: %v", err)
		}
		assertAgentReport(t, out2.Bytes(), offered)
		if counts["offer"] != 1 || counts["reserve"] != 2 || counts["start"] != 2 || counts["status"] != 1 {
			t.Fatalf("unexpected counts after unstarted recovery: %v", counts)
		}
	})
}

func TestRunRejectsCorruptRedirectedUnsafeAndMismatchedFiles(t *testing.T) {
	f := newTestFixture(t)
	noCall := func(t *testing.T) callFunc {
		t.Helper()
		return func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			t.Fatalf("must not issue RPC %q for invalid checkpoint", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	validJob := f.makeJob(nil)
	validRaw, err := json.Marshal(validJob)
	if err != nil {
		t.Fatal(err)
	}

	// Build strict JSON edge-case payloads from a valid job object.
	var validMap map[string]any
	if err := json.Unmarshal(validRaw, &validMap); err != nil {
		t.Fatal(err)
	}
	unknownMap := make(map[string]any, len(validMap)+1)
	for k, v := range validMap {
		unknownMap[k] = v
	}
	unknownMap["unexpected_extra"] = true
	unknownRaw, _ := json.Marshal(unknownMap)

	wrongProviderJob := f.makeJob(func(j *compute.Job) {
		j.Provider = "other-provider"
		j.Request.AllowedMachines = []string{"other-provider"}
	})
	wrongProviderRaw, _ := json.Marshal(wrongProviderJob)

	wrongOwnerJob := f.makeJob(func(j *compute.Job) {
		j.Request.Owner = "other-requester"
	})
	wrongOwnerRaw, _ := json.Marshal(wrongOwnerJob)

	duplicateKeyRaw := strings.Replace(string(validRaw), `"max_charge":0`, `"max_charge":0,"MAX_CHARGE":0`, 1)
	nullPaidRaw := strings.Replace(string(validRaw), `"max_charge":0`, `"max_charge":0,"paid":null`, 1)
	trailingRaw := append(append([]byte(nil), validRaw...), []byte(" {}")...)

	contentCases := []struct {
		name string
		data []byte
		perm os.FileMode
	}{
		{name: "empty", data: nil, perm: 0o600},
		{name: "truncated-json", data: []byte(`{"provider":`), perm: 0o600},
		{name: "null-root", data: []byte(`null`), perm: 0o600},
		{name: "array-root", data: []byte(`[]`), perm: 0o600},
		{name: "unknown-field", data: unknownRaw, perm: 0o600},
		{name: "duplicate-key", data: []byte(duplicateKeyRaw), perm: 0o600},
		{name: "null-paid", data: []byte(nullPaidRaw), perm: 0o600},
		{name: "trailing-json", data: trailingRaw, perm: 0o600},
		{name: "invalid-utf8", data: []byte{0xff, 0xfe, '{', '}'}, perm: 0o600},
		{name: "world-readable", data: validRaw, perm: 0o644},
		{name: "group-readable", data: validRaw, perm: 0o640},
		{name: "mismatched-provider", data: wrongProviderRaw, perm: 0o600},
		{name: "mismatched-owner", data: wrongOwnerRaw, perm: 0o600},
	}

	for _, tc := range contentCases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(f.root, "case-"+tc.name+".json")
			if err := os.WriteFile(p, tc.data, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(p, tc.perm); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := runRecoverable(t.Context(), f.requester, p, f.opts(noCall(t)), &out); err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
			// Must never overwrite or delete the rejected file.
			got, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("case %s: file disappeared: %v", tc.name, err)
			}
			if !bytes.Equal(got, tc.data) {
				t.Fatalf("case %s: file was modified", tc.name)
			}
		})
	}

	// Symlink to existing valid file.
	t.Run("symlink-file", func(t *testing.T) {
		target := filepath.Join(f.root, "real-target.json")
		if err := os.WriteFile(target, validRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(f.root, "link-checkpoint.json")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, link, f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected symlink checkpoint to be rejected")
		}
	})

	// Dangling symlink must NOT be treated as missing and must NOT create target.
	t.Run("dangling-symlink", func(t *testing.T) {
		target := filepath.Join(f.root, "never-create.json")
		link := filepath.Join(f.root, "dangling.json")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, link, f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected dangling symlink checkpoint to be rejected")
		}
		if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dangling symlink target was created or unexpected stat: %v", err)
		}
	})

	// Symlinked parent directory.
	t.Run("symlink-parent-dir", func(t *testing.T) {
		realDir := filepath.Join(f.root, "real-sub")
		if err := os.Mkdir(realDir, 0o700); err != nil {
			t.Fatal(err)
		}
		linkDir := filepath.Join(f.root, "link-sub")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, filepath.Join(linkDir, "job.json"), f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected symlinked parent directory to be rejected")
		}
	})

	// Hardlinked file (Nlink == 2).
	t.Run("hardlink-file", func(t *testing.T) {
		a := filepath.Join(f.root, "hard-a.json")
		b := filepath.Join(f.root, "hard-b.json")
		if err := os.WriteFile(a, validRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(a, b); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, b, f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected hardlinked checkpoint to be rejected")
		}
	})

	// Directory at checkpoint path.
	t.Run("directory-path", func(t *testing.T) {
		d := filepath.Join(f.root, "a-dir")
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, d, f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected directory checkpoint path to be rejected")
		}
	})

	// FIFO (named pipe) at checkpoint path must fail immediately without blocking.
	t.Run("fifo-path", func(t *testing.T) {
		fifo := filepath.Join(f.root, "pipe.json")
		if err := unix.Mkfifo(fifo, 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, fifo, f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected FIFO checkpoint path to be rejected")
		}
	})

	// Explicit parent traversal segment (avoid filepath.Join which cleans "..").
	t.Run("dotdot-path", func(t *testing.T) {
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, f.root+"/sub/../job.json", f.opts(noCall(t)), &out); err == nil {
			t.Fatal("expected '..' path to be rejected")
		}
	})
}

func TestRunRefusesPaidJobs(t *testing.T) {
	f := newTestFixture(t)
	paidReset := f.now().Add(time.Hour)

	cases := []struct {
		name   string
		mutate func(*compute.Job)
	}{
		{
			name: "nonzero-max-charge",
			mutate: func(j *compute.Job) {
				j.MaxCharge = 5
			},
		},
		{
			name: "nonzero-max-budget",
			mutate: func(j *compute.Job) {
				j.MaxCharge = 5
				j.Request.MaxBudget = 5
			},
		},
		{
			name: "paid-allowance-with-zero-charge",
			mutate: func(j *compute.Job) {
				j.Paid = &compute.Allowance{
					Account: "acct",
					Bucket:  "tokens",
					Reset:   paidReset,
					Units:   10,
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run("offer-"+tc.name, func(t *testing.T) {
			checkpoint := filepath.Join(f.root, "paid-offer-"+tc.name+".json")
			call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
				if cmd.Op != "offer" {
					t.Fatalf("must not call %q for paid offer", cmd.Op)
				}
				j := f.makeJob(tc.mutate)
				return exchange.Response{Offer: &j}, nil
			}
			var out bytes.Buffer
			err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out)
			if err == nil || !strings.Contains(err.Error(), "paid") {
				t.Fatalf("expected paid refusal error, got %v", err)
			}
			if _, statErr := os.Lstat(checkpoint); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("checkpoint must not be created for refused paid offer: %v", statErr)
			}
		})

		t.Run("checkpoint-"+tc.name, func(t *testing.T) {
			checkpoint := filepath.Join(f.root, "paid-file-"+tc.name+".json")
			j := f.makeJob(tc.mutate)
			raw, err := json.Marshal(j)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(checkpoint, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
				t.Fatalf("must not issue RPC %q for paid checkpoint", cmd.Op)
				return exchange.Response{}, nil
			}
			var out bytes.Buffer
			err = runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out)
			if err == nil || !strings.Contains(err.Error(), "paid") {
				t.Fatalf("expected paid refusal error, got %v", err)
			}
		})
	}
}

func TestRunRejectsBadSignatureDigestFenceAndEvidence(t *testing.T) {
	t.Run("bad-grant-signature", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "bad-sig.json")
		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			switch cmd.Op {
			case "offer":
				j := f.makeJob(nil)
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
				if err != nil {
					return exchange.Response{}, err
				}
				d.Signature = append([]byte(nil), d.Signature...)
				d.Signature[0] ^= 0xff
				return exchange.Response{Decision: &d}, nil
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out); err == nil {
			t.Fatal("expected invalid signature error")
		}
	})

	t.Run("mismatched-job-digest", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "bad-digest.json")
		other := f.makeJob(nil)
		otherDecision, err := f.ledger.Reserve(t.Context(), f.bindRequest(other))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ledger.Finish(t.Context(), other.Request.RequestID, otherDecision.Fence, nil, "cleanup"); err != nil {
			t.Fatal(err)
		}
		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			switch cmd.Op {
			case "offer":
				j := f.makeJob(nil)
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				return exchange.Response{Decision: &otherDecision}, nil
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out); err == nil {
			t.Fatal("expected mismatched decision error")
		}
	})

	t.Run("mismatched-fence-on-start", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "bad-fence.json")
		var reserved compute.Decision
		var offered compute.Job
		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			switch cmd.Op {
			case "offer":
				offered = f.makeJob(nil)
				j := offered
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
				reserved = d
				return exchange.Response{Decision: &d}, err
			case "start":
				d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
				if err != nil {
					return exchange.Response{}, err
				}
				d.Fence++
				return exchange.Response{Decision: &d}, nil
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out); err == nil {
			t.Fatal("expected fence/signature mismatch error on start")
		}
		// Also verify fence mismatch directly against a validly-signed decision.
		if err := verifyDecision(f.requester, offered, compute.JobDigest(offered), &reserved, reserved.Fence+1); err == nil || !strings.Contains(err.Error(), "fence") {
			t.Fatalf("expected fence mismatch error on validly-signed decision, got %v", err)
		}
	})

	t.Run("tampered-evidence", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "bad-evidence.json")
		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			switch cmd.Op {
			case "offer":
				j := f.makeJob(nil)
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
				return exchange.Response{Decision: &d}, err
			case "start":
				d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
				return exchange.Response{Decision: &d}, err
			case "status":
				d, err := f.ledger.Status(ctx, cmd.ID)
				if err != nil {
					return exchange.Response{}, err
				}
				d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, []byte(`{"corrupt":true}`), "")
				return exchange.Response{Decision: &d}, err
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}
		var out bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out); err == nil {
			t.Fatal("expected evidence verification error")
		}
		if out.Len() != 0 {
			t.Fatalf("expected empty stdout on evidence failure, got %q", out.String())
		}
	})

	t.Run("expired-offer-not-saved", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "expired-offer.json")
		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			if cmd.Op != "offer" {
				t.Fatalf("must not call %q for expired offer", cmd.Op)
			}
			j := f.makeJob(func(j *compute.Job) {
				j.Deadline = f.now().Add(-time.Second)
			})
			return exchange.Response{Offer: &j}, nil
		}
		var out bytes.Buffer
		err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out)
		if err == nil || !strings.Contains(err.Error(), "expired") {
			t.Fatalf("expected expired offer error, got %v", err)
		}
		if _, statErr := os.Lstat(checkpoint); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("checkpoint must not be created for expired offer: %v", statErr)
		}
	})

	t.Run("reserve-error-resumes-saved-checkpoint", func(t *testing.T) {
		f := newTestFixture(t)
		checkpoint := filepath.Join(f.root, "reserve-retry.json")
		counts := map[string]int{}
		var offered compute.Job
		failReserveOnce := true
		call := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
			counts[cmd.Op]++
			switch cmd.Op {
			case "offer":
				offered = f.makeJob(nil)
				j := offered
				return exchange.Response{Offer: &j}, nil
			case "reserve":
				if failReserveOnce {
					failReserveOnce = false
					return exchange.Response{}, errors.New("temporary peer disconnect")
				}
				d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
				return exchange.Response{Decision: &d}, err
			case "start":
				d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
				return exchange.Response{Decision: &d}, err
			case "status":
				d, err := f.ledger.Status(ctx, cmd.ID)
				if err != nil {
					return exchange.Response{}, err
				}
				ev := f.buildEvidence(d.Request.Job)
				d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, ev, "")
				return exchange.Response{Decision: &d}, err
			default:
				t.Fatalf("unexpected op %q", cmd.Op)
				return exchange.Response{}, nil
			}
		}

		var out1 bytes.Buffer
		err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out1)
		if err == nil || !strings.Contains(err.Error(), "nectere-compute run "+checkpoint) {
			t.Fatalf("expected reserve failure with resume hint, got %v", err)
		}
		if _, statErr := os.Lstat(checkpoint); statErr != nil {
			t.Fatalf("checkpoint must exist after failed reserve: %v", statErr)
		}

		var out2 bytes.Buffer
		if err := runRecoverable(t.Context(), f.requester, checkpoint, f.opts(call), &out2); err != nil {
			t.Fatalf("resume after failed reserve failed: %v", err)
		}
		assertAgentReport(t, out2.Bytes(), offered)
		if counts["offer"] != 1 || counts["reserve"] != 2 || counts["start"] != 1 || counts["status"] != 1 {
			t.Fatalf("unexpected counts after reserve recovery: %v", counts)
		}
	})
}

func TestCLIOfferJobAndLegacyCommands(t *testing.T) {
	f := newTestFixture(t)

	// 1. "job" uses exchange.NewJob(c) and produces a valid provider job.
	provCfgPath := filepath.Join(f.root, "provider.json")
	rawProv, err := json.Marshal(f.provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(provCfgPath, rawProv, 0o600); err != nil {
		t.Fatal(err)
	}
	var jobOut, errOut bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", provCfgPath, "job"}, strings.NewReader(""), &jobOut, &errOut, f.opts(nil)); err != nil {
		t.Fatalf("cli job failed: %v", err)
	}
	var gotJob compute.Job
	if err := json.Unmarshal(jobOut.Bytes(), &gotJob); err != nil {
		t.Fatalf("decode cli job output: %v", err)
	}
	if err := compute.ValidateJob(gotJob); err != nil {
		t.Fatalf("cli job invalid: %v", err)
	}
	if gotJob.Provider != f.provider.Machine.ID || gotJob.Request.Owner != f.requester.Machine.ID {
		t.Fatalf("unexpected cli job parties: owner=%q provider=%q", gotJob.Request.Owner, gotJob.Provider)
	}

	// 2. "offer" prints the verified offer for review (including a paid offer for inspection).
	paidOffer := f.makeJob(func(j *compute.Job) {
		j.MaxCharge = 7
		j.Request.MaxBudget = 7
	})
	var offerOut bytes.Buffer
	offerCall := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		if cmd.Op != "offer" {
			t.Fatalf("expected op offer, got %q", cmd.Op)
		}
		j := paidOffer
		return exchange.Response{Offer: &j}, nil
	}
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "offer"}, strings.NewReader(""), &offerOut, &errOut, f.opts(offerCall)); err != nil {
		t.Fatalf("cli offer failed: %v", err)
	}
	var reviewed compute.Job
	if err := json.Unmarshal(offerOut.Bytes(), &reviewed); err != nil {
		t.Fatalf("decode cli offer output: %v", err)
	}
	if compute.JobDigest(reviewed) != compute.JobDigest(paidOffer) {
		t.Fatal("cli offer output digest mismatch")
	}

	// 3. Existing manual commands: paired, reserve, start, status, report.
	manualJob := f.makeJob(nil)
	manualCall := func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		switch cmd.Op {
		case "paired":
			return exchange.Response{Available: true}, nil
		case "reserve":
			d, err := f.ledger.Reserve(ctx, f.bindRequest(*cmd.Job))
			return exchange.Response{Decision: &d}, err
		case "start":
			d, err := f.ledger.Begin(ctx, cmd.ID, cmd.Fence)
			return exchange.Response{Decision: &d}, err
		case "status":
			d, err := f.ledger.Status(ctx, cmd.ID)
			if err != nil {
				return exchange.Response{}, err
			}
			if d.State == compute.Running {
				ev := f.buildEvidence(d.Request.Job)
				d, err = f.ledger.Finish(ctx, cmd.ID, d.Fence, ev, "")
				return exchange.Response{Decision: &d}, err
			}
			return exchange.Response{Decision: &d}, nil
		default:
			t.Fatalf("unexpected manual op %q", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	var pairedOut bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "paired"}, strings.NewReader(""), &pairedOut, &errOut, f.opts(manualCall)); err != nil {
		t.Fatalf("cli paired failed: %v", err)
	}
	var pairedResp exchange.Response
	if err := json.Unmarshal(pairedOut.Bytes(), &pairedResp); err != nil || !pairedResp.Available {
		t.Fatalf("unexpected paired response: %v %s", err, pairedOut.String())
	}

	manualJobJSON, err := json.Marshal(manualJob)
	if err != nil {
		t.Fatal(err)
	}
	var reserveOut bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "reserve"}, bytes.NewReader(manualJobJSON), &reserveOut, &errOut, f.opts(manualCall)); err != nil {
		t.Fatalf("cli reserve failed: %v", err)
	}
	var reserveResp exchange.Response
	if err := json.Unmarshal(reserveOut.Bytes(), &reserveResp); err != nil || reserveResp.Decision == nil || reserveResp.Decision.State != compute.Granted {
		t.Fatalf("unexpected reserve response: %v %s", err, reserveOut.String())
	}

	var startOut bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "start", manualJob.Request.RequestID, "1"}, strings.NewReader(""), &startOut, &errOut, f.opts(manualCall)); err != nil {
		t.Fatalf("cli start failed: %v", err)
	}

	var reportOut bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "report", manualJob.Request.RequestID}, strings.NewReader(""), &reportOut, &errOut, f.opts(manualCall)); err != nil {
		t.Fatalf("cli report failed: %v", err)
	}
	assertAgentReport(t, reportOut.Bytes(), manualJob)
}
