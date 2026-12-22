package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type flightGroup[T any] lsclient.FlightGroup[T]

func (g *flightGroup[T]) do(ctx context.Context, k string, fn func(context.Context) (T, error)) (T, error) {
	return (*lsclient.FlightGroup[T])(g).Do(ctx, k, fn)
}

type leaseKey = LeaseKey
type pathConflict = Conflict

const leaseModeWrite = LeaseModeWrite
const leaseModeRead = LeaseModeRead

func normalizeMemberName(s string) string { return model.NormalizeMemberName(s) }
func sanitizeName(s string) string        { return model.SanitizeName(s) }
func sha256JSON(v any) string {
	raw, _ := json.Marshal(v)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func atomicWriteStream0600(path string, seq *atomic.Uint64, writeFn func(io.Writer) error) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), seq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := writeFn(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Chmod(path, 0o600)
	return nil
}

func truncateText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return strings.TrimSpace(utf8Prefix(s, maxLen))
}

func utf8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

const defaultPeerWakeWindow = 60 * time.Second

const defaultThreadRootTTLHops = 2
const defaultPeerWakeCap = 4
