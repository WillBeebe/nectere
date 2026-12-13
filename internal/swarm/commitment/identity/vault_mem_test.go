package identity

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestVaultMem_SharedAEADCacheAndPartialPayloadLazyNilMaps(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var keyA, keyB [32]byte
	for i := range keyA {
		keyA[i] = byte(i + 11)
		keyB[i] = byte(i + 77)
	}

	// Concurrent OpenKeyVault with identical key must share a single cipher.AEAD via sharedVaultAEAD.
	const n = 8
	vaults := make([]*KeyVault, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			vaults[idx], errs[idx] = OpenKeyVault(filepath.Join(dir, "conc.enc"), "swm-conc", keyA[:])
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("OpenKeyVault[%d]: %v", i, err)
		}
		if vaults[i].gcm == nil || vaults[i].gcm != vaults[0].gcm {
			t.Fatalf("vault[%d] expected shared cipher.AEAD across same 32-byte key", i)
		}
	}

	other, err := OpenKeyVault(filepath.Join(dir, "other.enc"), "swm-other", keyB[:])
	if err != nil {
		t.Fatalf("OpenKeyVault other: %v", err)
	}
	if other.gcm == vaults[0].gcm {
		t.Fatal("expected distinct 32-byte key to produce distinct cipher.AEAD")
	}

	// Partial write (Claims only) leaves Identities, TallyKeys, DissentOpenings, SealedRationales nil after reopen.
	claimsOnlyPath := filepath.Join(dir, "claims_only.enc")
	kv, err := OpenKeyVault(claimsOnlyPath, "swm-claims", keyA[:])
	if err != nil {
		t.Fatalf("OpenKeyVault claimsOnly: %v", err)
	}
	if err := kv.PutClaim("proto-c1", nex.ClaimRequest{TaskID: "tc1"}, []byte("sig-1")); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	reopened, err := OpenKeyVault(claimsOnlyPath, "swm-claims", keyA[:])
	if err != nil {
		t.Fatalf("reopen claimsOnly: %v", err)
	}
	if reopened.payload.Identities != nil || reopened.payload.TallyKeys != nil ||
		reopened.payload.DissentOpenings != nil || reopened.payload.SealedRationales != nil {
		t.Fatalf("expected unpopulated maps to stay nil after decryptLocked, got %+v", reopened.payload)
	}
	if _, _, ok := reopened.Claim("proto-c1"); !ok {
		t.Fatal("expected proto-c1 claim persisted across reopen")
	}
}
