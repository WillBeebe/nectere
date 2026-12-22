package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/recheck"
	"github.com/WillBeebe/vestigium"
	"golang.org/x/sys/unix"
)

func cmdRecheck(args []string) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := runRecheck(ctx, args, os.Stdout, executePipeline, time.Now)
	stop()
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, flag.ErrHelp) {
		fatalf("recheck: %v", err)
	}
}

// Discover the sidecar only at dispatch, then pin that runtime for the whole run.
// Redirects must never carry the local sidecar token to a second endpoint.
func executePipeline(ctx context.Context, id string, b recheck.Binding) (recheck.Receipt, error) {
	rt, err := loadRuntime()
	if err != nil || rt == nil || rt.Token == "" || rt.Port <= 0 {
		return recheck.Receipt{}, errors.New("no authenticated dag-runner runtime")
	}
	client := &http.Client{Transport: dagHTTPTransport, Timeout: dagHTTPClient.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	request := func(ctx context.Context, method, path string, body any) ([]byte, error) {
		return sidecarRequest(ctx, client, rt, method, path, body)
	}
	return recheck.PipelineExecutor(request, time.Second)(ctx, id, b)
}

func runRecheck(ctx context.Context, args []string, out io.Writer, execute recheck.Execute, now recheck.Clock) error {
	fs := flag.NewFlagSet("recheck", flag.ContinueOnError)
	path := fs.String("graph", "", "Vestigium graph JSON file")
	config := fs.String("bindings", "", "operator-owned JSON mapping claims to pipelines")
	plan := fs.Bool("plan", false, "show the affected claims offline without making changes")
	watch := fs.Bool("watch", false, "watch graph revisions and expiry until interrupted")
	interval := fs.Duration("interval", 5*time.Second, "time between watch passes")
	timeout := fs.Duration("timeout", 0, "deadline per pipeline, zero waits until interrupted")
	concurrency := fs.Int("concurrency", recheck.DefaultConcurrency, "maximum concurrent recheck dispatches")
	backoff := fs.Duration("backoff", recheck.DefaultBackoffBase, "initial exponential backoff for transient failures (0 disables time-based retry)")
	maxBackoff := fs.Duration("max-backoff", recheck.DefaultBackoffMax, "maximum exponential backoff for transient failures")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" || *config == "" || fs.NArg() != 0 || (*watch && *plan) || *interval <= 0 || *timeout < 0 || *concurrency < 1 || *backoff < 0 || *maxBackoff < 0 || (*backoff > 0 && *maxBackoff > 0 && *maxBackoff < *backoff) {
		return errors.New("usage: dag-ctl recheck --graph FILE --bindings FILE [--plan | --watch [--interval 5s]] [--timeout DURATION] [--concurrency 4] [--backoff 5s] [--max-backoff 5m]")
	}
	bindings, err := readBindings(*config, *path)
	if err != nil {
		return err
	}
	if *plan {
		execute = nil
	} else {
		// Separate from Vestigium's short write lock. Authors can still revise the
		// graph while a pipeline is running, but two schedulers cannot dispatch it.
		lock, err := lockRecheck(*path)
		if err != nil {
			return err
		}
		defer lock.Close()
		if *timeout > 0 {
			start := execute
			execute = func(ctx context.Context, id string, b recheck.Binding) (recheck.Receipt, error) {
				ctx, cancel := context.WithTimeout(ctx, *timeout)
				defer cancel()
				return start(ctx, id, b)
			}
		}
	}
	enc := json.NewEncoder(out)
	session := recheck.Session{
		Concurrency: *concurrency,
		BackoffBase: *backoff,
		BackoffMax:  *maxBackoff,
	}
	var previous *recheck.Report
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		report, err := session.Run(ctx, *path, bindings, execute, now)
		if err != nil && !errors.Is(err, recheck.ErrUnresolvedWork) && len(report.Items) == 0 {
			return err
		}
		if previous == nil || !reflect.DeepEqual(*previous, report) {
			if e := emitRecheck(enc, report, *plan, err); e != nil {
				return e
			}
			previous = &report
		}
		if !*watch || (err != nil && !errors.Is(err, recheck.ErrUnresolvedWork)) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(*interval):
		}
	}
}

func emitRecheck(enc *json.Encoder, report recheck.Report, plan bool, err error) error {
	status := "ok"
	if err != nil {
		status = "attention"
	}
	count := 0
	action := "refreshed"
	if plan {
		action = "planned"
	}
	for _, item := range report.Items {
		if item.Status == action {
			count++
		} else {
			status = "attention"
		}
	}
	summary := fmt.Sprintf("%d of %d stale claims %s", count, len(report.Items), action)
	if len(report.Items) == 0 {
		summary = "No stale claims"
	}
	return enc.Encode(map[string]any{
		"schema": "agent-report/v1", "project": "nectere", "status": status,
		"summary": summary, "result": report,
	})
}

func readBindings(config, graph string) (map[string]recheck.Binding, error) {
	data, err := os.ReadFile(config)
	if err != nil {
		return nil, err
	}

	var cfg struct {
		Bindings map[string]recheck.Binding `json:"bindings"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF || len(cfg.Bindings) == 0 || !uniqueKeys(json.NewDecoder(bytes.NewReader(data)), 0) {
		return nil, errors.New("expected one JSON object with a nonempty bindings map and unique, known fields")
	}
	info, err := os.Lstat(graph)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("graph must be a regular file")
	}
	g, err := vestigium.Load(graph)
	if err != nil {
		return nil, err
	}
	dir, err := filepath.Abs(filepath.Dir(config))
	if err != nil {
		return nil, err
	}
	for id, b := range cfg.Bindings {
		if _, ok := g.Get(id); !ok {
			return nil, fmt.Errorf("binding for unknown claim %q", id)
		}
		ttl, err := time.ParseDuration(b.TTL)
		if err != nil || ttl <= 0 {
			return nil, fmt.Errorf("claim %q needs a positive ttl", id)
		}
		if b.ValidateTarget() != nil {
			return nil, fmt.Errorf("claim %q needs a node and exactly one pipeline_id or pipeline_path", id)
		}
		if b.PipelinePath != "" && !filepath.IsAbs(b.PipelinePath) {
			b.PipelinePath = filepath.Join(dir, b.PipelinePath)
		}
		cfg.Bindings[id] = b
	}
	return cfg.Bindings, nil
}

// encoding/json merges repeated keys. Reject ambiguous operator permissions
// after typed decoding has checked the shape and bounded the nesting depth.
// Struct fields ignore case, while claim IDs and input names are case sensitive.
func uniqueKeys(dec *json.Decoder, depth int) bool {
	token, err := dec.Token()
	if err != nil {
		return false
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return true
	}
	seen := map[string]bool{}
	for dec.More() {
		if delim == '{' {
			key, err := dec.Token()
			name, ok := key.(string)
			if !ok || err != nil {
				return false
			}
			if depth == 0 || depth == 2 {
				name = strings.ToLower(name)
			}
			if seen[name] {
				return false
			}
			seen[name] = true
		}
		if !uniqueKeys(dec, depth+1) {
			return false
		}
	}
	_, err = dec.Token()
	return err == nil
}

func lockRecheck(path string) (*os.File, error) {
	name := path + ".recheck.lock"
	fd, err := unix.Open(name, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, fmt.Errorf("open scheduler lock: %w", err)
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, errors.New("invalid scheduler lock file")
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock graph for recheck (another scheduler may be running): %w", err)
	}
	return f, nil
}
