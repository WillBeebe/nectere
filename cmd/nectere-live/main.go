// nectere-live joins a Mac capture page to an operator-selected Linux host.
// SSH transports the ephemeral samples. Comlink creates the remote swarm and
// confirms its task state. No samples or transcript are posted to the board.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

//go:embed capture.html
var page []byte

type obj = map[string]any
type daemon struct {
	Port  int
	Token string
	Key   string `json:"hmac_key"`
	actor string
}

var local = &http.Client{Transport: &http.Transport{}, Timeout: 25 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func load() (*daemon, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(home, ".gemini/antigravity/sidecar_data/nectere/dag_runner/data/runtime.json"))
	if err != nil {
		return nil, err
	}
	d := &daemon{actor: "capture-" + rand.Text()}
	if json.Unmarshal(raw, d) != nil || d.Port < 1 || d.Port > 65535 || d.Token == "" || d.Key == "" {
		return nil, errors.New("invalid runtime")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if err := d.connect(ctx); err != nil {
		return nil, err
	}
	return d, nil
}

// An operator starting a new call may wake a parked handset once. A
// reconnect is never a reason to retry a media turn or a graph mutation.
func (d *daemon) connect(ctx context.Context) error {
	attempted := false
	for {
		var z struct {
			Status string
			Bridge string `json:"comlink_bridge_state"`
		}
		if err := d.request(ctx, "health", nil, &z); err != nil {
			return fmt.Errorf("Nectere health: %w", err)
		}
		if z.Status == "ok" && z.Bridge == "connected" {
			return nil
		}
		switch z.Bridge {
		case "unavailable":
			if !attempted {
				attempted = true
				var ack struct{ Triggered bool }
				if d.request(ctx, "comlink/reconnect", obj{}, &ack) != nil || !ack.Triggered {
					return errors.New("handset wake declined")
				}
			}
		case "connecting", "reconnecting", "starting", "retrying", "connected":
		default:
			return fmt.Errorf("Comlink is %q", z.Bridge)
		}
		select {
		case <-ctx.Done():
			return errors.New("Comlink connection timed out")
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (d *daemon) base() string { return fmt.Sprintf("http://127.0.0.1:%d", d.Port) }
func (d *daemon) api(path string, in, out any) error {
	return d.request(context.Background(), path, in, out)
}

func (d *daemon) request(ctx context.Context, path string, in, out any) error {
	var body io.Reader
	method := "GET"
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
		method = "POST"
	}
	req, err := http.NewRequestWithContext(ctx, method, d.base()+"/api/"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+d.Token)
	req.Header.Set("Content-Type", "application/json")
	res, err := local.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 && !(path == "comlink/reconnect" && res.StatusCode == http.StatusAccepted) {
		return fmt.Errorf("HTTP %d", res.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
}

func (d *daemon) call(name string, args obj) (obj, error) {
	m := hmac.New(sha256.New, []byte(d.Key))
	fmt.Fprintf(m, "nectere-caller/v1|%s|1|%s", d.actor, name)
	args["_caller_conv_id"] = d.actor
	args["_caller_step_idx"] = 1
	args["_caller_sig"] = hex.EncodeToString(m.Sum(nil))
	var reply struct {
		Error  bool `json:"isError"`
		Result obj  `json:"structuredContent"`
	}
	err := d.api("mcp/call", obj{"name": name, "arguments": args}, &reply)
	if err != nil || reply.Error {
		return nil, errors.New(name + " failed")
	}
	return reply.Result, nil
}

const label = "Four-track capture "

var sidRE = regexp.MustCompile(`^swm-[a-z0-9-]{1,90}$`)

type media struct {
	Still  []byte
	Video  [][]byte
	PCM    []byte
	Sample []int
}
type turn struct {
	ID, Nonce string
	Media     media
}
type result struct {
	Problem             string `json:",omitempty"`
	Cue                 string `json:",omitempty"`
	Verdict             string `json:",omitempty"`
	Receipt             uint64
	Applied, Checkpoint bool
	Frames, PCMBytes    int
	Verified, Closed    bool
}

func fail(s string) result { return result{Problem: s} }
func (m media) valid() bool {
	return len(m.Still) == 2304 && len(m.Video) == 2 && len(m.Video[0]) == 2304 && len(m.Video[1]) == 2304 &&
		len(m.PCM) >= 64000 && len(m.PCM) <= 128000 && len(m.PCM)%2 == 0 && len(m.Sample) == 2 && m.Sample[0] >= 0 && m.Sample[1] >= 320 && m.Sample[1] <= len(m.PCM)/2-320 && m.Sample[0] <= m.Sample[1]-320
}

func findPeer(prefix string) (string, error) {
	if !regexp.MustCompile(`^[a-f0-9]{10,64}$`).MatchString(prefix) {
		return "", errors.New("use a peer fingerprint")
	}
	home, _ := os.UserHomeDir()
	raw, err := os.ReadFile(filepath.Join(home, ".gemini/antigravity/plugin_data/nectere/nectere.env"))
	if err != nil {
		return "", err
	}
	var matches []string
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "NECTERE_COMLINK_ALLOWED_WORKERS=") {
			continue
		}
		for _, id := range regexp.MustCompile(`[a-z0-9]{18,}`).FindAllString(line, -1) {
			if strings.HasPrefix(fmt.Sprintf("%x", sha256.Sum256([]byte(id))), prefix) {
				matches = append(matches, id)
			}
		}
	}
	if len(matches) != 1 {
		return "", errors.New("peer missing or ambiguous")
	}
	return matches[0], nil
}

type exchange func(turn) result

func (d *daemon) send(peer string, m media, transport exchange) (out result) {
	if !m.valid() {
		return fail("Invalid capture.")
	}
	nonce := rand.Text()
	s, err := d.call("nex_swarm_init", obj{"host_peer": peer, "title": label + nonce, "goal_purpose": "Verify one camera and microphone turn", "placement_policy": "local_only", "planner": "manual", "auto_dispatch": false, "auto_settle": false})
	id, _ := s["swarm_id"].(string)
	if err != nil || s["attached"] != true || !sidRE.MatchString(id) {
		return fail("Cannot attach to the remote host.")
	}
	defer func() {
		status := "cancelled"
		if out.Verified {
			status = "completed"
		}
		_, err := d.call("nex_worker_manage", obj{"swarm_id": id, "action": "finish", "status": status, "force": true, "kill_members": false})
		_, leave := d.call("nex_swarm_join", obj{"swarm_id": id, "action": "leave"})
		out.Closed = err == nil && leave == nil
		if !out.Closed {
			fmt.Fprintln(os.Stderr, "Check cleanup of", id)
		}
	}()
	for _, name := range []string{"input", "spec"} {
		deps := []string{}
		if name == "spec" {
			deps = []string{"input"}
		}
		if _, err = d.call("nex_task_create", obj{"swarm_id": id, "name": name, "purpose": "One temporary live capture check", "cost_tier": "trivial", "depends_on": deps}); err != nil {
			return fail("Cannot prepare the remote check.")
		}
	}
	out = transport(turn{id, nonce, m})
	if out.Problem != "" {
		return
	}
	want := "waiting_deps"
	if out.Applied {
		want = "waiting_hold"
	}
	for attempt := 0; attempt < 3; attempt++ {
		st, e := d.call("nex_swarm_status", obj{"swarm_id": id})
		if e == nil && confirms(st, id, nonce, want) {
			out.Verified = true
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	out.Problem = "The result arrived but Comlink could not confirm the task state."
	return
}

// A status elsewhere in the response (e.g. another task) is not a receipt.
func confirms(st obj, id, nonce, want string) bool {
	swarm, _ := st["swarm"].(obj)
	tasks, _ := swarm["tasks"].(obj)
	spec, _ := tasks["spec"].(obj)
	return swarm["swarm_id"] == id && swarm["title"] == label+nonce && len(tasks) == 2 && spec["status"] == want
}

func camera(ctx context.Context, d *daemon, peer string, talk, compare bool) error {
	// The sender must have a live duplex SSH pipe. Never print media on a terminal.
	for _, f := range []*os.File{os.Stdin, os.Stdout} {
		info, err := f.Stat()
		if err != nil || info.Mode()&(os.ModeNamedPipe|os.ModeSocket) == 0 {
			return errors.New("the camera helper requires an SSH pipe")
		}
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	addr := listener.Addr().String()
	origin := "http://" + addr
	key := rand.Text() + rand.Text()
	end := make(chan struct{}, 1)
	var mu sync.Mutex
	enc, dec := json.NewEncoder(os.Stdout), json.NewDecoder(os.Stdin)
	transport := func(t turn) result {
		var r result
		if enc.Encode(t) != nil || dec.Decode(&r) != nil {
			select {
			case end <- struct{}{}:
			default:
			}
			return fail("Connection interrupted. Check the remote task before retrying.")
		}
		return r
	}
	document := page
	var session *conversation
	if talk {
		document = chatPage
		if compare {
			document = bytes.Replace(chatPage, []byte(`data-compare="false"`), []byte(`data-compare="true"`), 1)
		}
		var err error
		session, err = d.openConversation(peer)
		if err != nil {
			return err
		}
		defer session.finish(d)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; connect-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; media-src blob:; frame-ancestors 'none'; base-uri 'none'")
		w.Write(document)
	})
	if talk {
		mux.HandleFunc("POST /play", func(w http.ResponseWriter, r *http.Request) {
			session.voice.play(w, r, systemVoice)
		})
	}
	mux.HandleFunc("POST /turn", func(w http.ResponseWriter, r *http.Request) {
		if !mu.TryLock() {
			http.Error(w, "busy", 409)
			return
		}
		defer mu.Unlock()
		if talk {
			session.ask(w, r, enc, dec)
			return
		}
		var m media
		reader := json.NewDecoder(http.MaxBytesReader(w, r.Body, 220000))
		reader.DisallowUnknownFields()
		if reader.Decode(&m) != nil || reader.Decode(new(any)) != io.EOF || !m.valid() {
			http.Error(w, "invalid media", 400)
			return
		}
		fmt.Fprintln(os.Stderr, "Received a camera turn")
		res := d.send(peer, m, transport)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res)
		fmt.Fprintf(os.Stderr, "Comlink confirmed=%v closed=%v\n", res.Verified, res.Closed)
	})
	mux.HandleFunc("POST /close", func(w http.ResponseWriter, r *http.Request) {
		select {
		case end <- struct{}{}:
		default:
		}
		w.WriteHeader(204)
	})
	playCtx, stopPlayback := context.WithCancel(ctx)
	defer stopPlayback()
	server := http.Server{BaseContext: func(net.Listener) context.Context { return playCtx }, ReadTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if r.Host != addr || r.Method != "GET" && (r.Header.Get("Origin") != origin || r.Header.Get("X-Session") != key) {
			http.Error(w, "denied", 403)
			return
		}
		mux.ServeHTTP(w, r)
	})}
	errs := make(chan error, 1)
	go func() { errs <- server.Serve(listener) }()
	if err := exec.Command("open", origin+"/#"+key).Run(); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "Mac capture page opened. Waiting for a click.")
	select {
	case <-ctx.Done():
	case <-end:
	case err := <-errs:
		return err
	}
	stopPlayback()
	shutdown, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return server.Shutdown(shutdown)
}

func dial(ctx context.Context, d *daemon, host, peer string, talk, compare bool) error {
	if !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.@_-]*$`).MatchString(host) || !regexp.MustCompile(`^[a-f0-9]{10,64}$`).MatchString(peer) {
		return errors.New("supply -mac and -peer")
	}
	helper := ".local/bin/nectere-live"
	if compare {
		helper += "-compare"
	}
	c := exec.CommandContext(ctx, "ssh", "-T", "-o", "StrictHostKeyChecking=yes", "-o", "BatchMode=yes", "-o", "ForwardAgent=no", "-o", "ConnectTimeout=10", host, helper, "-camera", "-peer", peer)
	if talk {
		c.Args = append(c.Args, "-talk")
	}
	if compare {
		c.Args = append(c.Args, "-compare")
	}
	c.Stderr = os.Stderr
	in, err := c.StdinPipe()
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := c.StdoutPipe()
	if err != nil {
		return err
	}
	if err = c.Start(); err != nil {
		return err
	}
	sc := bufio.NewScanner(out)
	limit := 240000
	session := conversation{compare: compare}
	if talk {
		limit = maxTurnBytes
	}
	sc.Buffer(nil, limit)
	for sc.Scan() {
		if talk {
			started := time.Now()
			a := session.answer(ctx, d, sc.Bytes())
			clear(sc.Bytes())
			if json.NewEncoder(in).Encode(a) != nil {
				c.Process.Kill()
				c.Wait()
				return errors.New("camera disconnected")
			}
			fmt.Printf("dialogue turns=%d elapsed=%s success=%t %s\n", session.count, time.Since(started).Round(time.Millisecond), a.Problem == "", a.Problem)
			continue
		}
		var t turn
		res := fail("Malformed turn.")
		if json.Unmarshal(sc.Bytes(), &t) == nil {
			res = d.receive(ctx, t)
		}
		clear(sc.Bytes())
		if json.NewEncoder(in).Encode(res) != nil {
			c.Process.Kill()
			c.Wait()
			return errors.New("camera disconnected")
		}
		fmt.Printf("frames=%d pcm_bytes=%d verdict=%s receipt=%d applied=%t checkpoint=%t %s\n", res.Frames, res.PCMBytes, res.Verdict, res.Receipt, res.Applied, res.Checkpoint, res.Problem)
	}
	if sc.Err() != nil {
		c.Process.Kill()
		c.Wait()
		return errors.New("invalid camera stream")
	}
	return c.Wait()
}

func run() error {
	mac := flag.String("mac", "", "SSH destination of the operator Mac")
	peer := flag.String("peer", "", "SHA-256 prefix of this host's allowed Comlink handset on the Mac")
	cam := flag.Bool("camera", false, "serve the Mac capture page over the SSH session")
	talk := flag.Bool("talk", false, "ask open questions using local speech and vision, with no task edits")
	compare := flag.Bool("compare", false, "compare Qwen and Luna with independent memories; sends images and transcript to OpenAI")
	flag.Parse()
	if *compare {
		*talk = true
	}
	d, err := load()
	if err != nil {
		return err
	}
	ttl := 18 * time.Minute
	if *cam {
		ttl = 16 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), ttl)
	defer cancel()
	if *cam {
		p, err := findPeer(*peer)
		if err != nil {
			return err
		}
		return camera(ctx, d, p, *talk, *compare)
	}
	return dial(ctx, d, *mac, *peer, *talk, *compare)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
