//go:build !google3

// Command scriptum_ring runs a closed, disposable publication trial. Each
// replica is an OS process. Stdio is used for enrollment, phase barriers and
// reporting. All inter-node replication, reads and confirmations use Comlink.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/scriptum"
	"github.com/WillBeebe/nectere/internal/scriptum/ring"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

const fixturePath = "tokens.go"

// Every writer receives the same base. Each edit replaces one literal with
// a Fari UTF-8 byte token. Build the oracle independently of the merged output.
func fixture(writers int, after bool) (string, []int) {
	var b strings.Builder
	b.WriteString("package fari\n\nvar tokens = [...]uint16{\n")
	positions := make([]int, writers)
	for i := range writers {
		b.WriteString("\t")
		positions[i] = b.Len()
		value := 0
		if after {
			value = 0xfd00 + i%256
		}
		fmt.Fprintf(&b, "0x%04x, // agent %04d\n", value, i)
	}
	b.WriteString("}\n")
	return b.String(), positions
}

type setup struct {
	Index, Nodes, Writers int
	SocketDir             string
}
type enrollment struct {
	Host       nex.Public
	Writers    []nex.Public
	Witness    nex.Public
	Generation uint64
	TaskID     string
}
type config struct {
	Plan scriptum.RingPlan
	Pins []circuit.Credential
	Base string
}

type proof struct {
	Revision   string
	Submission scriptum.Submission
	Handoff    nex.TaskHandoff
	ResultHash string
}
type report struct {
	Plan  scriptum.RingPlan
	Proof proof
}
type result struct {
	Error    string
	Enroll   *enrollment
	Stored   int
	Revision string
	Proof    *proof
}

type child struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	tx  *json.Encoder
	rx  *json.Decoder
}

func (c *child) step(req any) (result, error) {
	var res result
	if err := c.tx.Encode(req); err != nil {
		return res, err
	}
	if err := c.rx.Decode(&res); err != nil {
		return res, err
	}
	if res.Error != "" {
		return res, errors.New(res.Error)
	}
	return res, nil
}

// A barrier means every receiver is ready before any sender can start.
func phase(children []child, name string, request func(int) any) ([]result, error) {
	start := time.Now()
	out := make([]result, len(children))
	errs := make([]error, len(children))
	var wg sync.WaitGroup
	for i := range children {
		wg.Go(func() {
			out[i], errs[i] = children[i].step(request(i))
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			return nil, fmt.Errorf("%s on node %d: %w", name, i, err)
		}
	}
	fmt.Fprintf(os.Stderr, "%s %s\n", name, time.Since(start).Round(time.Millisecond))
	return out, nil
}

func run(ctx context.Context, nodes, writers int, dir string) error {
	if nodes < 3 || nodes > 100 || writers < nodes || writers > 4096 {
		return errors.New("expected 3–100 nodes and one or more writers per node, up to 4096 writers")
	}
	socketDir, err := os.MkdirTemp("/tmp", "scr-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(socketDir)
	base, _ := fixture(writers, false)
	path := filepath.Join(dir, fixturePath)
	if err = os.WriteFile(path, []byte(base), 0600); err != nil {
		return err
	}
	original, err := os.Stat(path)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	var children []child
	defer func() {
		cancel()
		for _, c := range children {
			if c.cmd.ProcessState == nil {
				_ = c.cmd.Wait()
			}
		}
	}()
	for range nodes {
		cmd := exec.CommandContext(ctx, exe, "-worker")
		cmd.Stderr = os.Stderr
		w, err := cmd.StdinPipe()
		if err != nil {
			return err
		}
		r, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		if err = cmd.Start(); err != nil {
			return err
		}
		children = append(children, child{cmd, w, json.NewEncoder(w), json.NewDecoder(r)})
	}
	joined, err := phase(children, "enroll", func(i int) any { return setup{i, nodes, writers, socketDir} })
	if err != nil {
		return err
	}
	issuer, err := circuit.NewIdentity()
	if err != nil {
		return err
	}
	owner := joined[0].Enroll
	cfg := config{Base: base, Plan: scriptum.RingPlan{
		Nonce: rand.Text(), Path: fixturePath, Base: fmt.Sprintf("%x", sha256.Sum256([]byte(base))),
		TaskID: owner.TaskID, Generation: owner.Generation, Witness: owner.Witness,
		Writers: make([]nex.Public, writers),
	}}
	for i, r := range joined {
		m := r.Enroll
		pin, err := circuit.Mint(issuer, fmt.Sprintf("scriptum%0120d", i), m.Host)
		if err != nil {
			return err
		}
		cfg.Pins = append(cfg.Pins, pin)
		cfg.Plan.Hosts = append(cfg.Plan.Hosts, ring.Host{Key: m.Host, Domain: fmt.Sprintf("node-%d", i)})
		for j, pub := range m.Writers {
			cfg.Plan.Writers[i+nodes*j] = pub
		}
	}
	if _, err = phase(children, "listen", func(int) any { return cfg }); err != nil {
		return err
	}
	var revision string
	for _, name := range []string{"connect", "arm", "replicate", "review", "confirm"} {
		replies, err := phase(children, name, func(int) any { return name })
		if err != nil {
			return err
		}
		if name == "review" {
			revision = replies[0].Revision
			copies := 0
			for _, r := range replies {
				if r.Revision == "" || r.Revision != revision {
					return errors.New("independent review roots diverged")
				}
				copies += r.Stored
			}
			if copies != 3*writers {
				return fmt.Errorf("incomplete replication: %d of %d copies", copies, 3*writers)
			}
			fmt.Fprintf(os.Stderr, "%d certified copies, %d matching reviews\n", copies, nodes)
		}
	}
	start := time.Now()
	response, err := children[0].step("seal")
	if err != nil {
		return fmt.Errorf("seal: %w", err)
	}
	if response.Proof == nil || response.Proof.Revision != revision {
		return scriptum.ErrMismatch
	}
	// Graceful shutdown checks every worker's exit status (including the
	// race detector). Verification below cannot rely on any live replica.
	for _, c := range children {
		if err := c.in.Close(); err != nil {
			return err
		}
	}
	for i, c := range children {
		if err := c.cmd.Wait(); err != nil {
			return fmt.Errorf("node %d exit: %w", i, err)
		}
	}
	r := report{cfg.Plan, *response.Proof}
	pub, err := verify(r)
	if err != nil {
		return err
	}
	current, err := os.Stat(path)
	if err != nil || !os.SameFile(original, current) {
		return errors.New("fixture changed before publication")
	}
	if err = pub.Materialize(dir); err != nil {
		return err
	}
	landed, err := os.Stat(path)
	if err != nil || os.SameFile(original, landed) {
		return errors.New("checkout was not atomically replaced")
	}
	expected, _ := fixture(writers, true)
	if got, err := scriptum.ReadBase(dir, fixturePath); err != nil || got != expected {
		return errors.New("published postimage differs from oracle")
	}
	if pub.Materialize(dir) == nil {
		return errors.New("duplicate publication accepted")
	}
	fmt.Fprintf(os.Stderr, "seal, witness, shutdown, replay and publish %s\n", time.Since(start).Round(time.Millisecond))
	// Export one diff and its public proof after publication, never worker keys.
	patch := r.Proof.Submission.Patch
	r.Proof.Submission.Patch = ""
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "proof.json"), data, 0600); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "tokens.diff"), []byte(patch), 0600); err != nil {
		return err
	}
	fmt.Printf("agents=%d nodes=%d calls=%d copies=%d patch_bytes=%d proof_bytes=%d revision=%s\noutput=%s\n", writers, nodes, nodes*(nodes-1)/2, 3*writers, len(patch), len(data), revision, dir)
	return nil
}

func verify(r report) (*scriptum.Publication, error) {
	base, _ := fixture(len(r.Plan.Writers), false)
	expected, _ := fixture(len(r.Plan.Writers), true)
	p := r.Proof
	if r.Plan.Path != fixturePath {
		return nil, scriptum.ErrMismatch
	}
	snapshot, err := scriptum.ReplayRing(r.Plan, base, p.Revision, p.Submission)
	if err != nil {
		return nil, err
	}
	if snapshot.Text != expected || len(snapshot.Decisions) != len(r.Plan.Writers) {
		return nil, scriptum.ErrMismatch
	}
	if _, err = format.Source([]byte(snapshot.Text)); err != nil {
		return nil, err
	}
	return scriptum.PrepareRing(r.Plan, base, p.Revision, p.Submission, p.Handoff, p.ResultHash)
}

// Offline checks accept an external pin to distinguish the expected run from
// another self-consistent test run. There is no apply operation in this mode.
func check(dir, revision string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "proof.json"))
	if err != nil {
		return err
	}
	var r report
	if err = json.Unmarshal(raw, &r); err != nil {
		return err
	}
	if len(revision) != 64 || r.Proof.Revision != revision {
		return errors.New("supply the original revision with -revision")
	}
	patch, err := os.ReadFile(filepath.Join(dir, "tokens.diff"))
	if err != nil {
		return err
	}
	r.Proof.Submission.Patch = string(patch)
	if _, err = verify(r); err != nil {
		return err
	}
	expected, _ := fixture(len(r.Plan.Writers), true)
	got, err := scriptum.ReadBase(dir, fixturePath)
	if err != nil || got != expected {
		return scriptum.ErrMismatch
	}
	fmt.Printf("verified %d writers, revision %s\n", len(r.Plan.Writers), revision)
	return nil
}

func main() {
	worker := flag.Bool("worker", false, "internal node process")
	n := flag.Int("nodes", 20, "independent local node processes")
	writers := flag.Int("agents", 1000, "concurrent synthetic writers")
	dir := flag.String("verify", "", "check a completed output directory")
	revision := flag.String("revision", "", "independently pinned revision for -verify")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var err error
	switch {
	case *worker:
		err = serve(ctx)
	case *dir != "":
		err = check(*dir, *revision)
	default:
		var output string
		output, err = os.MkdirTemp("", "scriptum-ring-")
		if err == nil {
			err = run(ctx, *n, *writers, output)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
