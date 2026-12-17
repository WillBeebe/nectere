// Run from the Nectere root with go run ./tools/fari-player.
// FARI_WIRE may name a trusted checkout in place of ../fari/wire.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

type player struct {
	dir, wire, faric string
	slots            chan struct{}
	waiting          sync.Map // run ID -> chan struct{} for the current instruction only
}

func main() {
	port := flag.Int("port", 8765, "loopback HTTP port")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *port); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, port int) error {
	wire := os.Getenv("FARI_WIRE")
	if wire == "" {
		wire = "../fari/wire"
	}
	wire, err := filepath.Abs(wire)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "fari-player-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	p := player{dir: dir, wire: wire, faric: filepath.Join(dir, "faric"), slots: make(chan struct{}, 3)}
	cmd := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", p.faric, "./cmd/faric")
	cmd.Dir, cmd.Env, cmd.Stderr = wire, append(os.Environ(), "GOWORK=off"), os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("building faric in %s: %w", wire, err)
	}
	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return err
	}
	addr := listener.Addr().String()
	srv := &http.Server{
		Handler:     p.handler(addr, "site/player"),
		ReadTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, WriteTimeout: 21 * time.Minute,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	log.Printf("Fari Player http://%s/player/", addr)
	go func() { <-ctx.Done(); listener.Close() }()
	if err := srv.Serve(listener); ctx.Err() == nil {
		return err
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

func (p *player) handler(host, assets string) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /{$}", http.RedirectHandler("/player/", http.StatusFound))
	mux.Handle("GET /player/", http.StripPrefix("/player/", http.FileServer(http.Dir(assets))))
	mux.HandleFunc("GET /player/{$}", func(w http.ResponseWriter, r *http.Request) {
		page, err := os.ReadFile(filepath.Join(assets, "index.html"))
		if err != nil {
			http.Error(w, "Player assets missing", 500)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(bytes.Replace(page, []byte(`<html lang="en">`), []byte(`<html lang="en" data-runner>`), 1))
	})
	mux.HandleFunc("POST /api/run", p.run)
	mux.HandleFunc("POST /api/next/{id}", func(w http.ResponseWriter, r *http.Request) {
		ch, ok := p.waiting.LoadAndDelete(r.PathValue("id"))
		if !ok {
			http.Error(w, "No pending instruction", http.StatusConflict)
			return
		}
		close(ch.(chan struct{}))
		w.WriteHeader(http.StatusNoContent)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host || r.Method == http.MethodPost && r.Header.Get("Origin") != "http://"+host {
			http.Error(w, "Local player requests only", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Frame-Options", "DENY")
		mux.ServeHTTP(w, r)
	})
}

type request struct {
	Source   string `json:"source"`
	Decision string `json:"decision"`
}

var actorDecl = regexp.MustCompile(`(?m)^[ \t]*(?:spawn|pool|supervisor|when)[ \t]+[a-z]`)

func (p *player) run(w http.ResponseWriter, r *http.Request) {
	var input request
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil || json.Unmarshal(data, &input) != nil || len(input.Decision) > 64 {
		http.Error(w, "Expected a Fari program in a JSON request up to 2 MiB", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	enc := json.NewEncoder(w)
	send := func(event any) error {
		if err := enc.Encode(event); err != nil {
			return err
		}
		return http.NewResponseController(w).Flush()
	}
	select {
	case p.slots <- struct{}{}:
	default:
		send(map[string]string{"error": "Three runs are already active. Stop one and try again."})
		return
	}
	release := sync.OnceFunc(func() { <-p.slots })
	defer release()
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Minute)
	defer cancel()
	id := rand.Text()
	actors := actorDecl.MatchString(input.Source)
	if send(map[string]any{"id": id, "actors": actors}) != nil {
		return
	}
	err = p.execute(ctx, input, id, actors, send)
	// The client can start another run as soon as it sees the final frame.
	release()
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = errors.New("Run exceeded 20 minutes")
		}
		send(map[string]string{"error": err.Error()})
		return
	}
	send(map[string]bool{"done": true})
}

func (p *player) compile(ctx context.Context, dir string) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.faric, "build", "-target", "go", "-trace", "-o", "program", "score.fari")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "FARI_WIRE="+p.wire, "GOWORK=off", "TMPDIR="+dir)
	// The compiler starts go build. Stop both on a disconnect or an edit.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return fmt.Errorf("compiling Fari: %w", ctx.Err())
	}
	if err != nil && len(out) > 0 {
		return errors.New(strings.TrimSpace(string(out)))
	}
	return err
}

func (p *player) execute(ctx context.Context, input request, id string, actors bool, send func(any) error) error {
	dir, err := os.MkdirTemp(p.dir, "run-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "score.fari"), []byte(input.Source), 0600); err != nil {
		return err
	}
	if err := p.compile(ctx, dir); err != nil {
		return err
	}

	// Streams evaluate routes and writes in plan mode. Actors get no durable
	// storage or peers and must keep running during timed awaits.
	args := []string{"-json"}
	if !actors {
		args = append(args, "-plan")
		if input.Decision != "" {
			args = append(args, "-decision", input.Decision)
		}
	}
	cmd := exec.CommandContext(ctx, filepath.Join(dir, "program"), args...)
	cmd.Dir = dir
	cmd.Env = []string{"FARI_STEP=1", "HOME=" + dir, "TMPDIR=" + dir}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer stdin.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer out.Close()
	cmd.Stderr = cmd.Stdout // One kernel pipe preserves step / receipt ordering.
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	defer p.waiting.Delete(id)
	lines := bufio.NewScanner(out)
	lines.Buffer(nil, 2<<20)
	var diagnostic string
	for lines.Scan() {
		var marker struct {
			Step int `json:"step"`
		}
		var next chan struct{}
		if !actors && json.Unmarshal(lines.Bytes(), &marker) == nil && marker.Step > 0 {
			next = make(chan struct{})
			p.waiting.Store(id, next)
		}
		line := lines.Text()
		if strings.HasPrefix(line, "fari: ") {
			diagnostic = line
		}
		if err := send(map[string]string{"text": line}); err != nil {
			return err
		}
		if next != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-next:
				if _, err := stdin.Write([]byte{'\n'}); err != nil {
					return err
				}
			}
		}
	}
	if err := lines.Err(); err != nil {
		return err
	}
	if err := cmd.Wait(); err != nil {
		if diagnostic != "" {
			return errors.New(diagnostic)
		}
		return err
	}
	return nil
}
