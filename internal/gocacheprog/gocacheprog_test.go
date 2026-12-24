package gocacheprog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestGocacheprog_CrossHostL2HitAndFailOpen(t *testing.T) {
	const token = "test-shared-gocache-token-0123456789"
	srv, err := NewServer(ServerConfig{
		Dir:         t.TempDir(),
		BearerToken: token,
		MaxRAMBytes: 4 << 20,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Auth must reject missing/wrong bearer tokens.
	unauthResp, err := http.Get(ts.URL + "/stats")
	if err != nil {
		t.Fatalf("GET /stats: %v", err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /stats status = %d, want 401", unauthResp.StatusCode)
	}

	actionID := sha256.Sum256([]byte("action-pkg-alpha"))
	payload := []byte("compiled-go-archive-bytes-for-pkg-alpha")
	outputID := sha256.Sum256(payload)

	// Host A puts the artifact via GOCACHEPROG protocol.
	clientA, err := NewClient(ClientConfig{
		LocalDir:    t.TempDir(),
		RemoteURL:   ts.URL,
		BearerToken: token,
	})
	if err != nil {
		t.Fatalf("NewClient A: %v", err)
	}
	var inA, outA bytes.Buffer
	encA := json.NewEncoder(&inA)
	_ = encA.Encode(Request{ID: 1, Command: CmdPut, ActionID: actionID[:], OutputID: outputID[:], BodySize: int64(len(payload))})
	_ = encA.Encode(payload)
	_ = encA.Encode(Request{ID: 2, Command: CmdClose})
	if err := clientA.ServeStdio(context.Background(), &inA, &outA); err != nil {
		t.Fatalf("clientA.ServeStdio: %v", err)
	}
	decA := json.NewDecoder(&outA)
	var capA, putA, closeA Response
	if err := decA.Decode(&capA); err != nil || len(capA.KnownCommands) != 3 {
		t.Fatalf("bad capability handshake: %+v err=%v", capA, err)
	}
	if err := decA.Decode(&putA); err != nil || putA.Err != "" || putA.DiskPath == "" || strings.Contains(filepath.Base(putA.DiskPath), ".") {
		t.Fatalf("bad put response: %+v err=%v", putA, err)
	}
	if err := decA.Decode(&closeA); err != nil || closeA.ID != 2 {
		t.Fatalf("bad close response: %+v err=%v", closeA, err)
	}

	// Host B starts with an EMPTY local L1 dir and must get a remote L2 hit!
	clientB, err := NewClient(ClientConfig{
		LocalDir:    t.TempDir(),
		RemoteURL:   ts.URL,
		BearerToken: token,
	})
	if err != nil {
		t.Fatalf("NewClient B: %v", err)
	}
	var inB, outB bytes.Buffer
	encB := json.NewEncoder(&inB)
	_ = encB.Encode(Request{ID: 10, Command: CmdGet, ActionID: actionID[:]})
	_ = encB.Encode(Request{ID: 11, Command: CmdClose})
	if err := clientB.ServeStdio(context.Background(), &inB, &outB); err != nil {
		t.Fatalf("clientB.ServeStdio: %v", err)
	}
	decB := json.NewDecoder(&outB)
	var capB, getB Response
	_ = decB.Decode(&capB)
	if err := decB.Decode(&getB); err != nil || getB.Miss || getB.Err != "" {
		t.Fatalf("expected remote L2 hit on Host B, got %+v err=%v", getB, err)
	}
	gotBytes, err := os.ReadFile(getB.DiskPath)
	if err != nil || !bytes.Equal(gotBytes, payload) {
		t.Fatalf("Host B DiskPath content mismatch: err=%v got=%q", err, gotBytes)
	}
	if st := srv.Stats(); st.Puts != 1 || st.Hits != 1 || st.RAMHits != 1 {
		t.Fatalf("unexpected server stats: %+v", st)
	}

	// Host C pointed at an unreachable server must fail open as a clean cache miss (never error!).
	clientC, err := NewClient(ClientConfig{
		LocalDir:      t.TempDir(),
		RemoteURL:     "http://127.0.0.1:1",
		RemoteTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient C: %v", err)
	}
	var inC, outC bytes.Buffer
	encC := json.NewEncoder(&inC)
	_ = encC.Encode(Request{ID: 20, Command: CmdGet, ActionID: actionID[:]})
	_ = encC.Encode(Request{ID: 21, Command: CmdClose})
	if err := clientC.ServeStdio(context.Background(), &inC, &outC); err != nil {
		t.Fatalf("clientC.ServeStdio: %v", err)
	}
	decC := json.NewDecoder(&outC)
	var capC, getC Response
	_ = decC.Decode(&capC)
	if err := decC.Decode(&getC); err != nil || !getC.Miss || getC.Err != "" {
		t.Fatalf("unreachable L2 must fail open as clean miss, got %+v err=%v", getC, err)
	}
}
