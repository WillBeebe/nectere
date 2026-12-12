package nexumledger

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestVaultKey_PreservesExistingFormatsAndRejectsCorruption(t *testing.T) {
	key := bytes.Repeat([]byte{0x57}, 32)
	for _, tc := range []struct {
		name string
		raw  []byte
		ok   bool
	}{
		{"raw", key, true},
		{"hex", []byte(hex.EncodeToString(key) + "\n"), true},
		{"empty", nil, false},
		{"truncated", key[:31], false},
		{"invalid_hex", bytes.Repeat([]byte{'z'}, 64), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "vault.key")
			if err := os.WriteFile(path, tc.raw, 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := LoadOrCreateVaultKey(path)
			if tc.ok {
				if err != nil || !bytes.Equal(got, key) {
					t.Fatalf("existing key did not load: %v", err)
				}
			} else if err == nil || got != nil {
				t.Fatalf("corrupt existing key returned success: %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(after, tc.raw) {
				t.Fatalf("existing file changed: %v", err)
			}
		})
	}
	t.Run("unreadable_entry", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "vault.key")
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
		if got, err := LoadOrCreateVaultKey(path); err == nil || got != nil {
			t.Fatalf("unreadable existing entry returned success: %v", err)
		}
		if info, err := os.Stat(path); err != nil || !info.IsDir() {
			t.Fatalf("existing entry replaced: %v", err)
		}
	})
}

func TestVaultKey_ConcurrentCreatorsUseOneCompleteKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new", "vault.key")
	const n = 32
	var wg sync.WaitGroup
	keys := make([][]byte, n)
	errs := make([]error, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			keys[i], errs[i] = LoadOrCreateVaultKey(path)
		}()
	}
	close(start)
	wg.Wait()
	for i := range n {
		if errs[i] != nil || len(keys[i]) != 32 || !bytes.Equal(keys[0], keys[i]) {
			t.Fatalf("creator %d did not load the single complete key: %v", i, errs[i])
		}
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("vault key mode is not 0600: %v", err)
	}
	again, err := LoadOrCreateVaultKey(path)
	if err != nil || !bytes.Equal(again, keys[0]) {
		t.Fatalf("persisted key differs: %v", err)
	}
	staged, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".vault-key-*"))
	if err != nil || len(staged) != 0 {
		t.Fatalf("staged keys leaked: %v %v", staged, err)
	}
}
