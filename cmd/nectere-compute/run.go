package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/speculum"
	"golang.org/x/sys/unix"
)

const (
	maxCheckpointBytes = 64 << 10
	maxJSONDepth       = 32

	defaultRPCTimeout   = 45 * time.Second
	defaultPollInterval = 250 * time.Millisecond
	defaultSettleGrace  = 15 * time.Second
	defaultHardMaxWait  = 15 * time.Minute
)

type callFunc func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error)
type fetchFunc func(ctx context.Context, c exchange.Config, peer, requestID, destDir string) ([]string, error)
type initFunc func(opts exchange.InitOptions) (exchange.InitResult, error)
type pubPinsFunc func(credential string) (exchange.Pins, error)

type runOptions struct {
	Call           callFunc
	FetchArtifacts fetchFunc
	InitConfig     initFunc
	PublicPins     pubPinsFunc
	Now            func() time.Time
	Sleep          func(ctx context.Context, d time.Duration) error
	RPCTimeout     time.Duration
	PollInterval   time.Duration
	SettleGrace    time.Duration
	MaxWait        time.Duration
}

func defaultRunOptions() runOptions {
	return runOptions{
		Call:           exchange.Call,
		FetchArtifacts: exchange.FetchJobArtifacts,
		InitConfig:     exchange.InitConfig,
		PublicPins:     exchange.PublicPins,
		Now:            time.Now,
		Sleep:          sleepWithContext,
		RPCTimeout:     defaultRPCTimeout,
		PollInterval:   defaultPollInterval,
		SettleGrace:    defaultSettleGrace,
	}
}

func (o runOptions) callFn() callFunc {
	if o.Call != nil {
		return o.Call
	}
	return exchange.Call
}

func (o runOptions) fetchFn() fetchFunc {
	if o.FetchArtifacts != nil {
		return o.FetchArtifacts
	}
	return exchange.FetchJobArtifacts
}

func (o runOptions) initFn() initFunc {
	if o.InitConfig != nil {
		return o.InitConfig
	}
	return exchange.InitConfig
}

func (o runOptions) pinsFn() pubPinsFunc {
	if o.PublicPins != nil {
		return o.PublicPins
	}
	return exchange.PublicPins
}

func (o runOptions) nowFn() func() time.Time {
	if o.Now != nil {
		return o.Now
	}
	return time.Now
}

func (o runOptions) sleepFn() func(context.Context, time.Duration) error {
	if o.Sleep != nil {
		return o.Sleep
	}
	return sleepWithContext
}

func (o runOptions) rpcTimeout() time.Duration {
	if o.RPCTimeout > 0 {
		return o.RPCTimeout
	}
	return defaultRPCTimeout
}

func (o runOptions) pollInterval() time.Duration {
	if o.PollInterval > 0 {
		return o.PollInterval
	}
	return defaultPollInterval
}

func (o runOptions) settleGrace() time.Duration {
	if o.SettleGrace > 0 {
		return o.SettleGrace
	}
	return defaultSettleGrace
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func callRPC(ctx context.Context, opts runOptions, dir string, cmd exchange.Command) (exchange.Response, error) {
	if err := ctx.Err(); err != nil {
		return exchange.Response{}, err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, opts.rpcTimeout())
	defer cancel()
	return opts.callFn()(rpcCtx, dir, cmd)
}

func commandPeer(c exchange.Config, pc exchange.PeerConfig, explicit string) string {
	if strings.TrimSpace(explicit) != "" {
		return pc.Pins.Party.PartyID
	}
	if len(c.AllPeers()) > 1 {
		return pc.Pins.Party.PartyID
	}
	return ""
}

func runOffer(ctx context.Context, c exchange.Config, opts runOptions, out io.Writer) error {
	return runOfferForPeer(ctx, c, "", opts, out)
}

func runOfferForPeer(ctx context.Context, c exchange.Config, peer string, opts runOptions, out io.Writer) error {
	return runOfferForPeerProfile(ctx, c, peer, "", opts, out)
}

func runOfferForPeerProfile(ctx context.Context, c exchange.Config, peer, profile string, opts runOptions, out io.Writer) error {
	peer = strings.TrimSpace(peer)
	profile = strings.TrimSpace(profile)

	var pc exchange.PeerConfig
	var cmdPeer string
	if peer == "auto" {
		cmdPeer = "auto"
	} else {
		var err error
		pc, err = c.ResolvePeer(peer)
		if err != nil {
			return err
		}
		cmdPeer = commandPeer(c, pc, peer)
	}

	resp, err := callRPC(ctx, opts, c.Dir, exchange.Command{Op: "offer", Peer: cmdPeer, Profile: profile})
	if err != nil {
		return err
	}
	if resp.Offer == nil {
		return errors.New("missing provider offer")
	}
	if resp.Decision != nil {
		return errors.New("unexpected decision in offer response")
	}
	job := *resp.Offer
	if peer == "auto" {
		if resp.SelectedPeer != "" && resp.SelectedPeer != job.Provider {
			return fmt.Errorf("selected_peer %q does not match offer provider %q", resp.SelectedPeer, job.Provider)
		}
		pc, err = c.ResolvePeer(job.Provider)
		if err != nil {
			return err
		}
	}
	if err := validateOfferJob(c, pc, job); err != nil {
		return err
	}
	if profile != "" && job.Profile != profile {
		return fmt.Errorf("provider offer profile %q does not match requested %q", job.Profile, profile)
	}
	return json.NewEncoder(out).Encode(job)
}

func runRecoverable(ctx context.Context, c exchange.Config, filePath string, opts runOptions, out io.Writer) error {
	return runRecoverableForPeer(ctx, c, "", filePath, opts, out)
}

func runRecoverableForPeer(ctx context.Context, c exchange.Config, peer, filePath string, opts runOptions, out io.Writer) error {
	return runRecoverableForPeerProfile(ctx, c, peer, "", filePath, "", opts, out)
}

func runRecoverableForPeerProfile(ctx context.Context, c exchange.Config, peer, profile, filePath, outDir string, opts runOptions, out io.Writer) error {
	parentFD, leaf, err := openCheckpointParent(filePath)
	if err != nil {
		return err
	}
	defer unix.Close(parentFD)

	peer = strings.TrimSpace(peer)
	profile = strings.TrimSpace(profile)
	outDir = strings.TrimSpace(outDir)

	now := opts.nowFn()
	job, exists, err := loadExistingCheckpoint(parentFD, leaf)
	if err != nil {
		return err
	}
	var pc exchange.PeerConfig
	if exists {
		// Resume always pins the checkpoint's resolved provider, even if -peer auto is passed.
		target := peer
		if target == "" || target == "auto" {
			target = job.Provider
		}
		pc, err = c.ResolvePeer(target)
		if err != nil {
			return fmt.Errorf("checkpoint %q rejected: %w", filePath, err)
		}
		if err := validateRunJob(c, pc, job); err != nil {
			return fmt.Errorf("checkpoint %q rejected: %w", filePath, err)
		}
		if profile != "" && job.Profile != profile {
			return fmt.Errorf("checkpoint %q rejected: profile %q does not match requested %q", filePath, job.Profile, profile)
		}
	} else {
		var offerCmdPeer string
		if peer == "auto" {
			offerCmdPeer = "auto"
		} else {
			pc, err = c.ResolvePeer(peer)
			if err != nil {
				return err
			}
			offerCmdPeer = commandPeer(c, pc, peer)
		}
		resp, err := callRPC(ctx, opts, c.Dir, exchange.Command{Op: "offer", Peer: offerCmdPeer, Profile: profile})
		if err != nil {
			return fmt.Errorf("fetch offer: %w", err)
		}
		if resp.Offer == nil {
			return errors.New("missing provider offer")
		}
		if resp.Decision != nil {
			return errors.New("unexpected decision in offer response")
		}
		job = *resp.Offer
		if peer == "auto" {
			if resp.SelectedPeer != "" && resp.SelectedPeer != job.Provider {
				return fmt.Errorf("provider offer rejected: selected_peer %q does not match provider %q", resp.SelectedPeer, job.Provider)
			}
			pc, err = c.ResolvePeer(job.Provider)
			if err != nil {
				return fmt.Errorf("provider offer rejected: %w", err)
			}
		}
		if profile != "" && job.Profile != profile {
			return fmt.Errorf("provider offer rejected: profile %q does not match requested %q", job.Profile, profile)
		}
		if err := validateRunJob(c, pc, job); err != nil {
			return fmt.Errorf("provider offer rejected: %w", err)
		}
		if !now().Before(job.Deadline) {
			return fmt.Errorf("provider offer %s already expired at %s", job.Request.RequestID, job.Deadline.UTC().Format(time.RFC3339))
		}
		if err := saveCheckpointAtomic(parentFD, leaf, filePath, job); err != nil {
			return err
		}
	}

	cmdPeer := commandPeer(c, pc, peer)
	jobDigest := compute.JobDigest(job)
	reqID := job.Request.RequestID

	// Always reserve using the exact checkpointed job. The provider ledger
	// returns the current signed decision for retries without creating a
	// second reservation or second side effect.
	reserveJob := job
	resp, err := callRPC(ctx, opts, c.Dir, exchange.Command{Op: "reserve", Peer: cmdPeer, Job: &reserveJob})
	if err != nil {
		return fmt.Errorf("reserve %s failed: %w (checkpoint preserved; resume with: nectere-compute run %s)", reqID, err, filePath)
	}
	if err := verifyDecisionForPeer(c, pc, job, jobDigest, resp.Decision, 0); err != nil {
		return fmt.Errorf("reserve %s returned invalid decision: %w (checkpoint preserved; resume with: nectere-compute run %s)", reqID, err, filePath)
	}
	d := *resp.Decision

	switch d.State {
	case compute.Denied:
		return fmt.Errorf("reservation %s denied: %s", reqID, reasonOrUnknown(d.Reason))
	case compute.Released:
		return emitVerifiedReleaseWithFetch(ctx, c, pc, cmdPeer, job, d, outDir, opts, out)
	case compute.Granted:
		tNow := now()
		if !tNow.Before(d.Expires) {
			return fmt.Errorf("reservation %s grant expired at %s (fence %d)", reqID, d.Expires.UTC().Format(time.RFC3339), d.Fence)
		}
		if !tNow.Before(job.Deadline) {
			return fmt.Errorf("reservation %s job deadline passed at %s (fence %d)", reqID, job.Deadline.UTC().Format(time.RFC3339), d.Fence)
		}
		fence := d.Fence
		startResp, err := callRPC(ctx, opts, c.Dir, exchange.Command{Op: "start", Peer: cmdPeer, ID: reqID, Fence: fence})
		if err != nil {
			// Never blindly retry an unknown start: the provider may have
			// already launched the work. Resuming the same checkpoint file
			// queries reserve to recover the signed ledger state safely.
			return fmt.Errorf("start %s (fence %d) outcome unknown: %w; not retrying start — resume with the same checkpoint file: nectere-compute run %s", reqID, fence, err, filePath)
		}
		if err := verifyDecisionForPeer(c, pc, job, jobDigest, startResp.Decision, fence); err != nil {
			return fmt.Errorf("start %s (fence %d) returned invalid decision: %w; not retrying start — resume with the same checkpoint file: nectere-compute run %s", reqID, fence, err, filePath)
		}
		d = *startResp.Decision
		switch d.State {
		case compute.Running:
			// Proceed to bounded status polling below.
		case compute.Released:
			return emitVerifiedReleaseWithFetch(ctx, c, pc, cmdPeer, job, d, outDir, opts, out)
		case compute.Denied:
			return fmt.Errorf("reservation %s denied on start: %s", reqID, reasonOrUnknown(d.Reason))
		default:
			return fmt.Errorf("start %s (fence %d) returned unexpected state %q; not retrying start — resume with the same checkpoint file: nectere-compute run %s", reqID, fence, d.State, filePath)
		}
	case compute.Running:
		// Already started on an earlier attempt; skip start and poll status.
	default:
		return fmt.Errorf("reservation %s returned unexpected state %q", reqID, d.State)
	}

	return pollUntilReleasedWithFetch(ctx, c, pc, cmdPeer, job, jobDigest, d, filePath, outDir, opts, out)
}

func pollUntilReleased(ctx context.Context, c exchange.Config, pc exchange.PeerConfig, cmdPeer string, job compute.Job, jobDigest string, current compute.Decision, filePath string, opts runOptions, out io.Writer) error {
	return pollUntilReleasedWithFetch(ctx, c, pc, cmdPeer, job, jobDigest, current, filePath, "", opts, out)
}

func pollUntilReleasedWithFetch(ctx context.Context, c exchange.Config, pc exchange.PeerConfig, cmdPeer string, job compute.Job, jobDigest string, current compute.Decision, filePath, outDir string, opts runOptions, out io.Writer) error {
	now := opts.nowFn()
	sleep := opts.sleepFn()
	pollInterval := opts.pollInterval()
	settleGrace := opts.settleGrace()
	reqID := job.Request.RequestID
	fence := current.Fence

	pollStart := now()
	expiryDeadline := current.Expires.Add(settleGrace)
	capDuration := defaultHardMaxWait
	if opts.MaxWait > 0 {
		capDuration = opts.MaxWait
	}
	waitCap := pollStart.Add(capDuration)
	pollDeadline := expiryDeadline
	cappedByWait := false
	if waitCap.Before(pollDeadline) {
		pollDeadline = waitCap
		cappedByWait = true
	}

	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("waiting for %s canceled: %w (checkpoint preserved; resume with: nectere-compute run %s)", reqID, err, filePath)
		}
		tNow := now()
		if !tNow.Before(pollDeadline) {
			if !cappedByWait || !tNow.Before(current.Expires) {
				return fmt.Errorf("job %s expired while running (expired at %s); resume with: nectere-compute run %s", reqID, current.Expires.UTC().Format(time.RFC3339), filePath)
			}
			return fmt.Errorf("timed out waiting for job %s to finish; resume with: nectere-compute run %s", reqID, filePath)
		}

		wait := pollInterval
		if rem := pollDeadline.Sub(tNow); rem < wait {
			wait = rem
		}
		if err := sleep(ctx, wait); err != nil {
			return fmt.Errorf("waiting for %s canceled: %w (checkpoint preserved; resume with: nectere-compute run %s)", reqID, err, filePath)
		}

		resp, err := callRPC(ctx, opts, c.Dir, exchange.Command{Op: "status", Peer: cmdPeer, ID: reqID})
		if err != nil {
			return fmt.Errorf("status %s failed: %w (checkpoint preserved; resume with: nectere-compute run %s)", reqID, err, filePath)
		}
		if err := verifyDecisionForPeer(c, pc, job, jobDigest, resp.Decision, fence); err != nil {
			return fmt.Errorf("status %s returned invalid decision: %w (checkpoint preserved; resume with: nectere-compute run %s)", reqID, err, filePath)
		}
		current = *resp.Decision
		switch current.State {
		case compute.Running:
			continue
		case compute.Released:
			return emitVerifiedReleaseWithFetch(ctx, c, pc, cmdPeer, job, current, outDir, opts, out)
		case compute.Denied:
			return fmt.Errorf("job %s denied: %s", reqID, reasonOrUnknown(current.Reason))
		default:
			return fmt.Errorf("job %s transitioned to unexpected state %q (checkpoint preserved; resume with: nectere-compute run %s)", reqID, current.State, filePath)
		}
	}
}

func emitVerifiedRelease(pc exchange.PeerConfig, job compute.Job, d compute.Decision, out io.Writer) error {
	return emitVerifiedReleaseWithFetch(context.Background(), exchange.Config{}, pc, "", job, d, "", defaultRunOptions(), out)
}

func emitVerifiedReleaseWithFetch(ctx context.Context, c exchange.Config, pc exchange.PeerConfig, cmdPeer string, job compute.Job, d compute.Decision, outDir string, opts runOptions, out io.Writer) error {
	if d.State != compute.Released {
		return fmt.Errorf("job %s is in state %q, want released", job.Request.RequestID, d.State)
	}
	if d.Reason != "" {
		return fmt.Errorf("job %s failed or canceled (released: %s)", job.Request.RequestID, d.Reason)
	}
	refs, err := compute.ParseDetachedFiles(job, d.Result, pc.Pins.Builder)
	if err != nil {
		return fmt.Errorf("verify evidence for %s: %w", job.Request.RequestID, err)
	}
	var header struct {
		Schema       string               `json:"schema"`
		Receipt      compute.BuildReceipt `json:"receipt"`
		Dependencies json.RawMessage      `json:"dependencies"`
	}
	if err := json.Unmarshal(d.Result, &header); err != nil {
		return fmt.Errorf("decode evidence for %s: %w", job.Request.RequestID, err)
	}
	if header.Schema != compute.DetachedEvidenceSchema {
		report, err := compute.VerifyEvidence(job, d.Result, pc.Pins.Builder)
		if err != nil {
			return fmt.Errorf("verify evidence for %s: %w", job.Request.RequestID, err)
		}
		return json.NewEncoder(out).Encode(json.RawMessage(report))
	}

	var downloaded []string
	if strings.TrimSpace(outDir) != "" && len(refs) > 0 {
		downloaded, err = opts.fetchFn()(ctx, c, cmdPeer, job.Request.RequestID, outDir)
		if err != nil {
			return fmt.Errorf("fetch detached outputs for %s: %w", job.Request.RequestID, err)
		}
	}
	rep, err := buildDetachedAgentReport(job, pc, refs, downloaded, header.Receipt, len(d.Result))
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func buildDetachedAgentReport(job compute.Job, pc exchange.PeerConfig, refs []compute.DetachedFileRef, downloaded []string, receipt compute.BuildReceipt, wireBytes int) (map[string]any, error) {
	resultMap := map[string]any{
		"schema":               compute.DetachedEvidenceSchema,
		"job_digest":           compute.JobDigest(job),
		"task_id":              job.TaskID,
		"generation":           job.Generation,
		"request_id":           job.Request.RequestID,
		"provider":             job.Provider,
		"profile":              job.Profile,
		"isolation":            job.Isolation,
		"profile_digest":       job.ProfileDigest,
		"builder_id":           pc.Pins.Builder.ID(),
		"builder_ed25519_hash": speculum.Ed25519Fingerprint(pc.Pins.Builder.Signing),
		"dependencies_sha256":  receipt.DependenciesSHA256,
		"wire_bytes":           wireBytes,
		"files":                refs,
	}
	if len(downloaded) > 0 {
		resultMap["downloaded_files"] = downloaded
	}
	return map[string]any{
		"schema":  speculum.AgentReportSchema,
		"project": "nectere-compute-" + job.Provider,
		"status":  speculum.StatusOK,
		"summary": fmt.Sprintf("Verified detached compute evidence for task %q gen %d (%d output file(s), %d wire bytes) signed by %s.", job.TaskID, job.Generation, len(refs), wireBytes, pc.Pins.Builder.ID()),
		"result":  resultMap,
	}, nil
}

func validateOfferJob(c exchange.Config, pc exchange.PeerConfig, j compute.Job) error {
	if err := compute.ValidateJob(j); err != nil {
		return err
	}
	if j.Provider != pc.Pins.Party.PartyID || j.Request.Owner != c.Machine.ID {
		return fmt.Errorf("job parties (owner=%q provider=%q) do not match local config (owner=%q provider=%q)", j.Request.Owner, j.Provider, c.Machine.ID, pc.Pins.Party.PartyID)
	}
	if compute.JobDigest(j) == "" {
		return errors.New("job digest unavailable")
	}
	return nil
}

func validateRunJob(c exchange.Config, pc exchange.PeerConfig, j compute.Job) error {
	if err := validateOfferJob(c, pc, j); err != nil {
		return err
	}
	if j.MaxCharge != 0 {
		return fmt.Errorf("refusing paid compute job: max_charge=%d must be 0", j.MaxCharge)
	}
	if j.Request.MaxBudget != 0 {
		return fmt.Errorf("refusing paid compute job: max_budget=%d must be 0", j.Request.MaxBudget)
	}
	if j.Paid != nil {
		return errors.New("refusing paid compute job: paid allowance is not allowed in run")
	}
	return nil
}

func verifyDecision(c exchange.Config, job compute.Job, jobDigest string, d *compute.Decision, wantFence int64) error {
	pc, err := c.ResolvePeer("")
	if err != nil {
		return err
	}
	return verifyDecisionForPeer(c, pc, job, jobDigest, d, wantFence)
}

func verifyDecisionForPeer(c exchange.Config, pc exchange.PeerConfig, job compute.Job, jobDigest string, d *compute.Decision, wantFence int64) error {
	if d == nil {
		return errors.New("missing provider decision")
	}
	if err := compute.VerifyDecision(*d, pc.Pins.Grant); err != nil {
		return fmt.Errorf("verify decision signature: %w", err)
	}
	if d.Request.Job.Request.RequestID != job.Request.RequestID {
		return fmt.Errorf("decision request_id %q does not match checkpoint %q", d.Request.Job.Request.RequestID, job.Request.RequestID)
	}
	if gotDigest := compute.JobDigest(d.Request.Job); gotDigest == "" || gotDigest != jobDigest {
		return errors.New("decision job digest does not match checkpoint")
	}
	if d.Request.Job.Provider != pc.Pins.Party.PartyID || d.Request.Job.Request.Owner != c.Machine.ID {
		return errors.New("decision parties do not match local config")
	}
	if d.Request.Job.MaxCharge != 0 || d.Request.Job.Request.MaxBudget != 0 || d.Request.Job.Paid != nil || d.Cost != 0 {
		return errors.New("decision violates zero-cost policy")
	}
	if wantFence > 0 && d.Fence != wantFence {
		return fmt.Errorf("decision fence %d does not match expected fence %d", d.Fence, wantFence)
	}
	switch d.State {
	case compute.Denied:
		return nil
	case compute.Granted, compute.Running:
		if d.Fence <= 0 {
			return fmt.Errorf("decision state %q has invalid fence %d", d.State, d.Fence)
		}
		if d.Expires.IsZero() {
			return fmt.Errorf("decision state %q missing expiry", d.State)
		}
		return nil
	case compute.Released:
		if d.Reason == "" && d.Fence <= 0 {
			return fmt.Errorf("released success decision has invalid fence %d", d.Fence)
		}
		return nil
	default:
		return fmt.Errorf("unexpected decision state %q", d.State)
	}
}

func reasonOrUnknown(reason string) string {
	if strings.TrimSpace(reason) == "" {
		return "unknown reason"
	}
	return reason
}

func openCheckpointParent(raw string) (int, string, error) {
	if strings.TrimSpace(raw) == "" {
		return -1, "", errors.New("checkpoint path is required")
	}
	if !utf8.ValidString(raw) {
		return -1, "", errors.New("checkpoint path contains invalid UTF-8")
	}
	for _, r := range raw {
		if r == 0 || unicode.IsControl(r) {
			return -1, "", errors.New("checkpoint path contains control characters")
		}
	}
	if strings.ContainsRune(raw, '\\') {
		return -1, "", errors.New("checkpoint path must use forward slashes")
	}
	if strings.HasSuffix(raw, "/") {
		return -1, "", errors.New("checkpoint path must name a file, not a directory")
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." {
			return -1, "", errors.New("checkpoint path must not contain '..' segments")
		}
	}
	clean := filepath.Clean(raw)
	if clean == "/" || clean == "." {
		return -1, "", errors.New("checkpoint path must name a file")
	}
	leaf := filepath.Base(clean)
	if leaf == "" || leaf == "." || leaf == ".." || leaf == "/" {
		return -1, "", errors.New("invalid checkpoint filename")
	}
	dir := filepath.Dir(clean)
	// On macOS, /var -> /private/var and /tmp -> /private/tmp are SIP-sealed
	// system volume symlinks returned by os.TempDir()/t.TempDir(). Translate
	// only those two OS-sealed aliases before walking every ancestor with
	// O_DIRECTORY|O_NOFOLLOW so user-controlled symlinks are never followed.
	if runtime.GOOS == "darwin" {
		if dir == "/var" || strings.HasPrefix(dir, "/var/") ||
			dir == "/tmp" || strings.HasPrefix(dir, "/tmp/") {
			dir = "/private" + dir
		}
	}

	const dirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	var curFD int
	var parts []string
	if strings.HasPrefix(dir, "/") {
		fd, err := unix.Open("/", dirFlags, 0)
		if err != nil {
			return -1, "", fmt.Errorf("open root directory: %w", err)
		}
		curFD = fd
		if dir != "/" {
			parts = strings.Split(dir[1:], "/")
		}
	} else {
		fd, err := unix.Open(".", dirFlags, 0)
		if err != nil {
			return -1, "", fmt.Errorf("open working directory: %w", err)
		}
		curFD = fd
		if dir != "." {
			parts = strings.Split(dir, "/")
		}
	}

	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		nextFD, err := unix.Openat(curFD, part, dirFlags, 0)
		if err != nil {
			_ = unix.Close(curFD)
			return -1, "", fmt.Errorf("unsafe or redirected checkpoint directory %q: %w", part, err)
		}
		_ = unix.Close(curFD)
		curFD = nextFD
	}

	var st unix.Stat_t
	if err := unix.Fstat(curFD, &st); err != nil {
		_ = unix.Close(curFD)
		return -1, "", fmt.Errorf("stat checkpoint directory: %w", err)
	}
	mode := uint32(st.Mode)
	if mode&unix.S_IFMT != unix.S_IFDIR {
		_ = unix.Close(curFD)
		return -1, "", errors.New("checkpoint parent is not a directory")
	}
	if mode&0o002 != 0 && mode&unix.S_ISVTX == 0 {
		_ = unix.Close(curFD)
		return -1, "", errors.New("checkpoint parent directory is world-writable without sticky bit")
	}
	return curFD, leaf, nil
}

func loadExistingCheckpoint(parentFD int, leaf string) (compute.Job, bool, error) {
	var zero compute.Job
	var lst unix.Stat_t
	if err := unix.Fstatat(parentFD, leaf, &lst, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return zero, false, nil
		}
		return zero, false, fmt.Errorf("inspect checkpoint file: %w", err)
	}
	lmode := uint32(lst.Mode)
	if lmode&unix.S_IFMT == unix.S_IFLNK {
		return zero, false, errors.New("checkpoint file must not be a symlink")
	}
	if lmode&unix.S_IFMT != unix.S_IFREG {
		return zero, false, errors.New("checkpoint file must be a regular file")
	}

	fd, err := unix.Openat(parentFD, leaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return zero, false, fmt.Errorf("open checkpoint file: %w", err)
	}
	f := os.NewFile(uintptr(fd), leaf)
	defer f.Close()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return zero, false, fmt.Errorf("stat checkpoint file: %w", err)
	}
	if st.Dev != lst.Dev || st.Ino != lst.Ino {
		return zero, false, errors.New("checkpoint file changed during open")
	}
	mode := uint32(st.Mode)
	if mode&unix.S_IFMT != unix.S_IFREG {
		return zero, false, errors.New("checkpoint file must be a regular file")
	}
	if st.Nlink != 1 {
		return zero, false, fmt.Errorf("checkpoint file must not be hardlinked (nlink=%d)", st.Nlink)
	}
	if mode&0o077 != 0 {
		return zero, false, fmt.Errorf("checkpoint file must have private permissions (mode=%04o)", mode&0o777)
	}
	if st.Uid != uint32(os.Geteuid()) {
		return zero, false, errors.New("checkpoint file is not owned by the current user")
	}
	if st.Size <= 0 {
		return zero, false, errors.New("corrupt checkpoint file: empty file")
	}
	if st.Size > maxCheckpointBytes {
		return zero, false, fmt.Errorf("corrupt checkpoint file: size %d exceeds limit %d", st.Size, maxCheckpointBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxCheckpointBytes+1))
	if err != nil {
		return zero, false, fmt.Errorf("read checkpoint file: %w", err)
	}
	if int64(len(data)) != st.Size {
		return zero, false, errors.New("checkpoint file size changed while reading")
	}
	job, err := decodeStrictJob(data)
	if err != nil {
		return zero, false, fmt.Errorf("corrupt checkpoint JSON: %w", err)
	}
	return job, true, nil
}

func saveCheckpointAtomic(parentFD int, leaf, displayPath string, job compute.Job) error {
	if len(job.Outputs) == 0 {
		job.Outputs = []string{}
	}
	raw, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshal checkpoint job: %w", err)
	}
	raw = append(raw, '\n')
	if len(raw) > maxCheckpointBytes {
		return fmt.Errorf("checkpoint job size %d exceeds limit %d", len(raw), maxCheckpointBytes)
	}
	roundTrip, err := decodeStrictJob(raw)
	if err != nil || compute.JobDigest(roundTrip) != compute.JobDigest(job) {
		return errors.New("checkpoint job failed strict round-trip verification")
	}

	var suffix [12]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Errorf("generate checkpoint temp name: %w", err)
	}
	tmpName := ".nectere-run-" + hex.EncodeToString(suffix[:]) + ".tmp"

	tmpFD, err := unix.Openat(parentFD, tmpName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create temp checkpoint: %w", err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = unix.Unlinkat(parentFD, tmpName, 0)
		}
	}()

	if err := unix.Fchmod(tmpFD, 0o600); err != nil {
		_ = unix.Close(tmpFD)
		return fmt.Errorf("chmod temp checkpoint: %w", err)
	}
	tmpFile := os.NewFile(uintptr(tmpFD), tmpName)
	if _, err := tmpFile.Write(raw); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp checkpoint: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("fsync temp checkpoint: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp checkpoint: %w", err)
	}

	// Atomically publish via linkat so an existing checkpoint (or symlink) can
	// never be overwritten, even under a race with another process.
	linkErr := unix.Linkat(parentFD, tmpName, parentFD, leaf, 0)
	unlinkErr := unix.Unlinkat(parentFD, tmpName, 0)
	cleanupTmp = false
	if linkErr != nil {
		if errors.Is(linkErr, unix.EEXIST) {
			return fmt.Errorf("checkpoint file %q already exists; refusing to overwrite", displayPath)
		}
		return fmt.Errorf("commit checkpoint %q: %w", displayPath, linkErr)
	}
	if unlinkErr != nil {
		return fmt.Errorf("cleanup temp checkpoint: %w", unlinkErr)
	}
	if err := unix.Fsync(parentFD); err != nil {
		return fmt.Errorf("fsync checkpoint directory: %w", err)
	}

	var st unix.Stat_t
	if err := unix.Fstatat(parentFD, leaf, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("verify saved checkpoint: %w", err)
	}
	mode := uint32(st.Mode)
	if mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || mode&0o077 != 0 {
		return errors.New("saved checkpoint failed post-write safety check")
	}
	return nil
}

func decodeStrictJob(data []byte) (compute.Job, error) {
	var job compute.Job
	if !utf8.Valid(data) {
		return job, errors.New("invalid UTF-8")
	}
	tokenDec := json.NewDecoder(bytes.NewReader(data))
	tokenDec.UseNumber()
	if err := checkStrictJobJSON(tokenDec, 0, "", false); err != nil {
		return job, err
	}
	if _, err := tokenDec.Token(); err != io.EOF {
		return job, errors.New("trailing JSON data")
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&job); err != nil {
		return job, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return job, errors.New("trailing JSON data")
	}
	return job, nil
}

func checkStrictJobJSON(d *json.Decoder, depth int, parentKey string, freeMap bool) error {
	if depth > maxJSONDepth {
		return errors.New("JSON nesting too deep")
	}
	tok, err := d.Token()
	if err != nil {
		return err
	}
	if depth == 0 && tok != json.Delim('{') {
		return errors.New("expected JSON object")
	}
	switch tok {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for d.More() {
			k, err := d.Token()
			key, ok := k.(string)
			if err != nil || !ok || key == "" || strings.ContainsRune(key, '\uFFFD') {
				return errors.New("invalid JSON key")
			}
			folded := strings.ToUpper(key)
			if seen[folded] {
				return fmt.Errorf("duplicate JSON key %q", key)
			}
			if !freeMap && key != strings.ToLower(key) {
				return fmt.Errorf("ambiguous JSON key %q", key)
			}
			seen[folded] = true

			childFreeMap := freeMap || (depth == 1 && parentKey == "request" && (key == "required_labels" || key == "forbidden_labels"))
			if err := checkStrictJobJSON(d, depth+1, key, childFreeMap); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	case json.Delim('['):
		for d.More() {
			if err := checkStrictJobJSON(d, depth+1, "", false); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	case nil:
		if depth == 1 && parentKey == "outputs" {
			return nil
		}
		return fmt.Errorf("null JSON value for %q", parentKey)
	default:
		if s, ok := tok.(string); ok && strings.ContainsRune(s, '\uFFFD') {
			return errors.New("invalid JSON string")
		}
		return nil
	}
}
