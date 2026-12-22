package exchange

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
)

func TestRefreshRequiresUnambiguousUsage(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	m := fabrica.Machine{ID: "test", CPUMilli: 1000, MemoryMiB: 1024}
	l, err := compute.OpenLedger(compute.LedgerConfig{Machine: m, Path: filepath.Join(dir, "test.db"), Key: key})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	q := compute.QuotaAuthority{Account: "shared", Bucket: "tokens", Provider: m.ID, AllowGrant: true}
	if err := compute.ConfigureQuotaAuthority(t.Context(), l.DB(), q); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "snapshot.json")
	e := endpoint{ledger: l, config: Config{Machine: m, Quotas: []compute.QuotaAuthority{q}, TelemetryFile: path}}
	now := time.Now().UTC()
	a := compute.Allowance{Account: q.Account, Bucket: q.Bucket, Reset: now.Add(time.Hour), Units: 1}
	check := func(want error, rows ...map[string]any) {
		t.Helper()
		data, err := json.Marshal(rows)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if got := e.refresh(t.Context(), a); !errors.Is(got, want) {
			t.Fatalf("refresh returned %v, want %v", got, want)
		}
	}
	row := map[string]any{
		"provider": m.ID, "account": q.Account, "bucket": q.Bucket, "reset": a.Reset,
		"observed_at": now, "expires_at": now.Add(time.Minute), "limit": 100, "sequence": 1,
	}
	check(compute.ErrQuotaInvalid, row)
	row["used"] = nil
	check(compute.ErrQuotaInvalid, row)
	row["used"] = 0
	check(compute.ErrQuotaConflict, row, row)
	check(nil, row)
	check(nil, row)
}

func TestRejectAmbiguousConfig(t *testing.T) {
	for _, src := range []string{
		`{"enabled":false,"ENABLED":true}`,
		`{"enabled":false,"enabled":true}`,
		`{"quotas":[],"quotas":[{}]}`,
		`{"quotas":[{"allow_grant":false,"ALLOW_GRANT":true}]}`,
		`{"profile":{"max_charge":0,"max_charge":3}}`,
		`{"dir":null}`,
		`{"machine":{"id":"\ud800"}}`,
	} {
		if err := checkConfigValue(json.NewDecoder(strings.NewReader(src)), 0); err == nil {
			t.Fatalf("accepted %s", src)
		}
	}
	a := compute.QuotaAuthority{Provider: "test", Account: "team", Bucket: "tokens"}
	b := a
	b.AllowGrant = true
	c := Config{Machine: fabrica.Machine{ID: "test"}, Quotas: []compute.QuotaAuthority{a, b}}
	if err := c.validate(); err == nil || !strings.Contains(err.Error(), "one local quota authority") {
		t.Fatalf("authority conflict returned %v", err)
	}
}
