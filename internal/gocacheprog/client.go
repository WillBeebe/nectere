package gocacheprog

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ClientConfig configures the GOCACHEPROG local L1 + optional remote L2 helper.
type ClientConfig struct {
	LocalDir       string        // local L1 disk cache directory (required)
	RemoteURL      string        // optional HTTP base URL (e.g. http://cache-hub:7449)
	BearerToken    string        // optional shared bearer token
	RemoteTimeout  time.Duration // per-request HTTP timeout (default 3s)
	UploadWorkers  int           // async L2 upload concurrency (default 4)
	MaxObjectBytes int64         // safety cap per object (default 256 MiB)
	HTTPClient     *http.Client  // optional test override
}

type uploadJob struct {
	actHex string
	outHex string
	body   []byte
}

// Client implements Go's GOCACHEPROG JSON-lines protocol over stdin/stdout.
type Client struct {
	localDir       string
	remoteURL      string
	token          string
	httpClient     *http.Client
	maxObjectBytes int64

	uploadCh  chan uploadJob
	uploadWG  sync.WaitGroup
	closeOnce sync.Once
}

// NewClient initializes a GOCACHEPROG helper backed by localDir and optional remote L2.
func NewClient(cfg ClientConfig) (*Client, error) {
	dir := strings.TrimSpace(cfg.LocalDir)
	if dir == "" {
		return nil, errors.New("gocacheprog: local cache dir is required")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	for _, sub := range []string{"a", "o", "tmp"} {
		if err := os.MkdirAll(filepath.Join(absDir, sub), 0o700); err != nil {
			return nil, fmt.Errorf("gocacheprog: create local %s: %w", sub, err)
		}
	}
	timeout := cfg.RemoteTimeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        16,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     60 * time.Second,
			},
		}
	}
	maxObj := cfg.MaxObjectBytes
	if maxObj <= 0 {
		maxObj = defaultMaxObjectBytes
	}
	c := &Client{
		localDir:       absDir,
		remoteURL:      strings.TrimRight(strings.TrimSpace(cfg.RemoteURL), "/"),
		token:          strings.TrimSpace(cfg.BearerToken),
		httpClient:     hc,
		maxObjectBytes: maxObj,
	}
	if c.remoteURL != "" {
		workers := cfg.UploadWorkers
		if workers <= 0 {
			workers = 4
		}
		c.uploadCh = make(chan uploadJob, 128)
		for range workers {
			c.uploadWG.Add(1)
			go c.uploadWorker()
		}
	}
	return c, nil
}

// ServeStdio speaks the GOCACHEPROG protocol on in/out until CmdClose or EOF.
func (c *Client) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	bw := bufio.NewWriter(out)
	var writeMu sync.Mutex
	send := func(resp Response) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		b, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if _, err := bw.Write(b); err != nil {
			return err
		}
		if err := bw.WriteByte('\n'); err != nil {
			return err
		}
		return bw.Flush()
	}

	// Advertise supported commands immediately on startup (ID==0).
	if err := send(Response{
		ID:            0,
		KnownCommands: []Cmd{CmdGet, CmdPut, CmdClose},
	}); err != nil {
		return err
	}

	dec := json.NewDecoder(bufio.NewReaderSize(in, 64<<10))
	var inflight sync.WaitGroup
	sem := make(chan struct{}, 8)

	for {
		var req Request
		if err := dec.Decode(&req); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			inflight.Wait()
			c.drainUploads(2 * time.Second)
			return err
		}

		var body []byte
		if req.Command == CmdPut && req.BodySize > 0 {
			if err := dec.Decode(&body); err != nil {
				inflight.Wait()
				c.drainUploads(2 * time.Second)
				return fmt.Errorf("gocacheprog: decode put body: %w", err)
			}
		}

		if req.Command == CmdClose {
			inflight.Wait()
			c.drainUploads(2 * time.Second)
			return send(Response{ID: req.ID})
		}

		sem <- struct{}{}
		inflight.Add(1)
		go func(r Request, payload []byte) {
			defer func() {
				<-sem
				inflight.Done()
			}()
			resp := c.handle(ctx, r, payload)
			_ = send(resp)
		}(req, body)
	}

	inflight.Wait()
	c.drainUploads(2 * time.Second)
	return nil
}

func (c *Client) handle(ctx context.Context, req Request, body []byte) Response {
	switch req.Command {
	case CmdGet:
		return c.handleGet(ctx, req)
	case CmdPut:
		return c.handlePut(req, body)
	default:
		return Response{ID: req.ID, Err: fmt.Sprintf("unsupported command %q", req.Command)}
	}
}

func (c *Client) localActionPath(actHex string) string {
	return filepath.Join(c.localDir, "a", actHex[:2], actHex)
}

func (c *Client) localObjectPath(outHex string) string {
	// Store without file extension per Go's cacheprog.Response.DiskPath convention.
	return filepath.Join(c.localDir, "o", outHex[:2], outHex)
}

func (c *Client) handleGet(ctx context.Context, req Request) Response {
	actHex := hex.EncodeToString(req.ActionID)
	if _, ok := validHexID(actHex); !ok {
		return Response{ID: req.ID, Miss: true}
	}

	// 1. Check local L1 disk cache first.
	if rawMeta, err := os.ReadFile(c.localActionPath(actHex)); err == nil {
		var meta actionMeta
		if json.Unmarshal(rawMeta, &meta) == nil {
			if outHex, ok := validHexID(meta.OutputID); ok {
				objPath := c.localObjectPath(outHex)
				if info, stErr := os.Stat(objPath); stErr == nil && info.Mode().IsRegular() {
					outBytes, _ := hex.DecodeString(outHex)
					t := meta.Time
					if t.IsZero() {
						t = info.ModTime().UTC()
					}
					return Response{
						ID:       req.ID,
						OutputID: outBytes,
						Size:     info.Size(),
						Time:     &t,
						DiskPath: objPath,
					}
				}
			}
		}
	}

	// 2. Fallback to shared remote L2 HTTP cache (fail-open on any network error).
	if c.remoteURL == "" {
		return Response{ID: req.ID, Miss: true}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.remoteURL+"/v1/action/"+actHex, nil)
	if err != nil {
		return Response{ID: req.ID, Miss: true}
	}
	if c.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return Response{ID: req.ID, Miss: true}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return Response{ID: req.ID, Miss: true}
	}
	outHex, ok := validHexID(resp.Header.Get(headerOutputID))
	if !ok {
		return Response{ID: req.ID, Miss: true}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.maxObjectBytes+1))
	if err != nil || int64(len(data)) > c.maxObjectBytes {
		return Response{ID: req.ID, Miss: true}
	}
	objPath := c.localObjectPath(outHex)
	if _, stErr := os.Stat(objPath); stErr != nil {
		if err := writeFileAtomic(filepath.Join(c.localDir, "tmp"), objPath, data); err != nil {
			return Response{ID: req.ID, Miss: true}
		}
	}
	t := time.Now().UTC()
	if rawT := strings.TrimSpace(resp.Header.Get(headerOutputTime)); rawT != "" {
		if parsed, pErr := time.Parse(time.RFC3339Nano, rawT); pErr == nil {
			t = parsed.UTC()
		}
	}
	meta := actionMeta{OutputID: outHex, Size: int64(len(data)), Time: t}
	if rawMeta, mErr := json.Marshal(meta); mErr == nil {
		_ = writeFileAtomic(filepath.Join(c.localDir, "tmp"), c.localActionPath(actHex), rawMeta)
	}
	outBytes, _ := hex.DecodeString(outHex)
	return Response{
		ID:       req.ID,
		OutputID: outBytes,
		Size:     int64(len(data)),
		Time:     &t,
		DiskPath: objPath,
	}
}

func (c *Client) handlePut(req Request, body []byte) Response {
	actHex := hex.EncodeToString(req.ActionID)
	outHex := hex.EncodeToString(req.OutputID)
	if _, ok := validHexID(actHex); !ok {
		return Response{ID: req.ID, Err: "invalid action id"}
	}
	if _, ok := validHexID(outHex); !ok {
		return Response{ID: req.ID, Err: "invalid output id"}
	}
	objPath := c.localObjectPath(outHex)
	if _, stErr := os.Stat(objPath); stErr != nil {
		if err := writeFileAtomic(filepath.Join(c.localDir, "tmp"), objPath, body); err != nil {
			return Response{ID: req.ID, Err: err.Error()}
		}
	}
	meta := actionMeta{
		OutputID: outHex,
		Size:     int64(len(body)),
		Time:     time.Now().UTC(),
	}
	rawMeta, _ := json.Marshal(meta)
	if err := writeFileAtomic(filepath.Join(c.localDir, "tmp"), c.localActionPath(actHex), rawMeta); err != nil {
		return Response{ID: req.ID, Err: err.Error()}
	}

	// Best-effort async L2 upload; never blocks local go build latency.
	if c.uploadCh != nil && int64(len(body)) <= c.maxObjectBytes {
		cp := make([]byte, len(body))
		copy(cp, body)
		select {
		case c.uploadCh <- uploadJob{actHex: actHex, outHex: outHex, body: cp}:
		default:
		}
	}
	return Response{
		ID:       req.ID,
		DiskPath: objPath,
	}
}

func (c *Client) uploadWorker() {
	defer c.uploadWG.Done()
	for job := range c.uploadCh {
		req, err := http.NewRequest(http.MethodPut, c.remoteURL+"/v1/action/"+job.actHex, bytes.NewReader(job.body))
		if err != nil {
			continue
		}
		req.Header.Set(headerOutputID, job.outHex)
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
		resp, err := c.httpClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
			_ = resp.Body.Close()
		}
	}
}

func (c *Client) drainUploads(limit time.Duration) {
	if c.uploadCh == nil {
		return
	}
	c.closeOnce.Do(func() {
		close(c.uploadCh)
	})
	done := make(chan struct{})
	go func() {
		c.uploadWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(limit):
	}
}
