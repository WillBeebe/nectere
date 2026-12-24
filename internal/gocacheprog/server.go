package gocacheprog

import (
	"container/list"
	"crypto/sha256"
	"crypto/subtle"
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
	"sync/atomic"
	"time"
)

// ServerConfig configures the shared HTTP Go build artifact cache server.
type ServerConfig struct {
	Dir            string // persistent disk backing directory (required)
	BearerToken    string // optional shared secret for Authorization: Bearer <token>
	MaxRAMBytes    int64  // bounded in-memory hot LRU cache (default 512 MiB)
	MaxObjectBytes int64  // max size of a single cached artifact (default 256 MiB)
}

// ServerStats reports live cache hit/miss/storage telemetry.
type ServerStats struct {
	Hits       int64 `json:"hits"`
	RAMHits    int64 `json:"ram_hits"`
	DiskHits   int64 `json:"disk_hits"`
	Misses     int64 `json:"misses"`
	Puts       int64 `json:"puts"`
	RAMBytes   int64 `json:"ram_bytes"`
	RAMEntries int   `json:"ram_entries"`
	MaxRAM     int64 `json:"max_ram_bytes"`
}

type actionMeta struct {
	OutputID string    `json:"output_id"`
	Size     int64     `json:"size"`
	Time     time.Time `json:"time"`
}

type ramEntry struct {
	outputID string
	data     []byte
	elem     *list.Element
}

// Server is a concurrency-safe, content-addressed HTTP build cache server
// backed by a bounded RAM LRU and atomic NVMe disk store.
type Server struct {
	dir            string
	token          string
	maxRAMBytes    int64
	maxObjectBytes int64

	mu       sync.Mutex
	ramBytes int64
	ramMap   map[string]*ramEntry
	ramLRU   *list.List

	hits     atomic.Int64
	ramHits  atomic.Int64
	diskHits atomic.Int64
	misses   atomic.Int64
	puts     atomic.Int64
}

// NewServer initializes a shared build artifact cache server.
func NewServer(cfg ServerConfig) (*Server, error) {
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		return nil, errors.New("gocacheprog: server cache dir is required")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	for _, sub := range []string{"a", "o", "tmp"} {
		if err := os.MkdirAll(filepath.Join(absDir, sub), 0o700); err != nil {
			return nil, fmt.Errorf("gocacheprog: create %s: %w", sub, err)
		}
	}
	maxRAM := cfg.MaxRAMBytes
	if maxRAM <= 0 {
		maxRAM = 512 << 20
	}
	maxObj := cfg.MaxObjectBytes
	if maxObj <= 0 {
		maxObj = defaultMaxObjectBytes
	}
	return &Server{
		dir:            absDir,
		token:          strings.TrimSpace(cfg.BearerToken),
		maxRAMBytes:    maxRAM,
		maxObjectBytes: maxObj,
		ramMap:         make(map[string]*ramEntry),
		ramLRU:         list.New(),
	}, nil
}

// Handler returns an http.Handler serving /healthz, /stats, and /v1/action/{hex}.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		if !s.authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.Stats())
	})
	mux.HandleFunc("/v1/action/", s.handleAction)
	return mux
}

// Stats returns a snapshot of server cache metrics.
func (s *Server) Stats() ServerStats {
	s.mu.Lock()
	ramBytes := s.ramBytes
	ramEntries := len(s.ramMap)
	s.mu.Unlock()
	return ServerStats{
		Hits:       s.hits.Load(),
		RAMHits:    s.ramHits.Load(),
		DiskHits:   s.diskHits.Load(),
		Misses:     s.misses.Load(),
		Puts:       s.puts.Load(),
		RAMBytes:   ramBytes,
		RAMEntries: ramEntries,
		MaxRAM:     s.maxRAMBytes,
	}
}

func (s *Server) authorized(r *http.Request) bool {
	if s.token == "" {
		return true
	}
	hdr := strings.TrimSpace(r.Header.Get("Authorization"))
	got, ok := strings.CutPrefix(hdr, "Bearer ")
	if !ok {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) == 1
}

func (s *Server) actionPath(actHex string) string {
	return filepath.Join(s.dir, "a", actHex[:2], actHex)
}

func (s *Server) objectPath(outHex string) string {
	return filepath.Join(s.dir, "o", outHex[:2], outHex)
}

func (s *Server) handleAction(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	actRaw := strings.TrimPrefix(r.URL.Path, "/v1/action/")
	actHex, ok := validHexID(actRaw)
	if !ok {
		http.Error(w, "invalid action id", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.handleGet(w, actHex)
	case http.MethodPut:
		s.handlePut(w, r, actHex)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleGet(w http.ResponseWriter, actHex string) {
	rawMeta, err := os.ReadFile(s.actionPath(actHex))
	if err != nil {
		s.misses.Add(1)
		http.NotFound(w, nil)
		return
	}
	var meta actionMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		s.misses.Add(1)
		http.NotFound(w, nil)
		return
	}
	outHex, ok := validHexID(meta.OutputID)
	if !ok {
		s.misses.Add(1)
		http.NotFound(w, nil)
		return
	}

	if data, hit := s.ramGet(outHex); hit {
		s.hits.Add(1)
		s.ramHits.Add(1)
		w.Header().Set(headerOutputID, outHex)
		if !meta.Time.IsZero() {
			w.Header().Set(headerOutputTime, meta.Time.UTC().Format(time.RFC3339Nano))
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}

	data, err := os.ReadFile(s.objectPath(outHex))
	if err != nil {
		s.misses.Add(1)
		http.NotFound(w, nil)
		return
	}
	s.ramPut(outHex, data)
	s.hits.Add(1)
	s.diskHits.Add(1)
	w.Header().Set(headerOutputID, outHex)
	if !meta.Time.IsZero() {
		w.Header().Set(headerOutputTime, meta.Time.UTC().Format(time.RFC3339Nano))
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, actHex string) {
	outHex, ok := validHexID(r.Header.Get(headerOutputID))
	if !ok {
		http.Error(w, "invalid X-Output-ID", http.StatusBadRequest)
		return
	}
	lr := io.LimitReader(r.Body, s.maxObjectBytes+1)
	body, err := io.ReadAll(lr)
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	if int64(len(body)) > s.maxObjectBytes {
		http.Error(w, "object too large", http.StatusRequestEntityTooLarge)
		return
	}
	// Verify SHA-256 content-address integrity when OutputID is a 32-byte SHA-256 digest.
	if len(outHex) == 64 {
		sum := sha256.Sum256(body)
		if hex.EncodeToString(sum[:]) != outHex {
			http.Error(w, "output_id sha256 mismatch", http.StatusBadRequest)
			return
		}
	}

	objPath := s.objectPath(outHex)
	if _, err := os.Stat(objPath); err != nil {
		if err := writeFileAtomic(filepath.Join(s.dir, "tmp"), objPath, body); err != nil {
			http.Error(w, "store object failed", http.StatusInternalServerError)
			return
		}
	}
	meta := actionMeta{
		OutputID: outHex,
		Size:     int64(len(body)),
		Time:     time.Now().UTC(),
	}
	rawMeta, _ := json.Marshal(meta)
	if err := writeFileAtomic(filepath.Join(s.dir, "tmp"), s.actionPath(actHex), rawMeta); err != nil {
		http.Error(w, "store action failed", http.StatusInternalServerError)
		return
	}
	s.ramPut(outHex, body)
	s.puts.Add(1)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) ramGet(outHex string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ent, ok := s.ramMap[outHex]
	if !ok {
		return nil, false
	}
	s.ramLRU.MoveToFront(ent.elem)
	return ent.data, true
}

func (s *Server) ramPut(outHex string, data []byte) {
	sz := int64(len(data))
	if sz > s.maxRAMBytes/4 {
		// Avoid letting single giant test binaries evict the entire hot stdlib cache.
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ent, ok := s.ramMap[outHex]; ok {
		s.ramLRU.MoveToFront(ent.elem)
		return
	}
	for s.ramBytes+sz > s.maxRAMBytes && s.ramLRU.Len() > 0 {
		back := s.ramLRU.Back()
		victim := back.Value.(*ramEntry)
		s.ramLRU.Remove(back)
		delete(s.ramMap, victim.outputID)
		s.ramBytes -= int64(len(victim.data))
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	ent := &ramEntry{outputID: outHex, data: cp}
	ent.elem = s.ramLRU.PushFront(ent)
	s.ramMap[outHex] = ent
	s.ramBytes += sz
}

func writeFileAtomic(tmpRoot, dst string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(tmpRoot, "obj-*")
	if err != nil {
		return err
	}
	tmpPath := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	ok = true
	return nil
}
