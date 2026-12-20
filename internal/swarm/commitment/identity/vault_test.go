package identity

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestKeyVaultSharedAEADAndLazyMaps(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var keyA, keyB [32]byte
	for i := range keyA {
		keyA[i] = byte(i + 1)
		keyB[i] = byte(i + 99)
	}

	kv1, err := OpenKeyVault(filepath.Join(dir, "v1.enc"), "swm-1", keyA[:])
	if err != nil {
		t.Fatalf("OpenKeyVault v1: %v", err)
	}
	kv2, err := OpenKeyVault(filepath.Join(dir, "v2.enc"), "swm-2", keyA[:])
	if err != nil {
		t.Fatalf("OpenKeyVault v2: %v", err)
	}
	kv3, err := OpenKeyVault(filepath.Join(dir, "v3.enc"), "swm-3", keyB[:])
	if err != nil {
		t.Fatalf("OpenKeyVault v3: %v", err)
	}

	if !strings.HasPrefix(string(kv1.aad), "nectere/swarm-vault/v1:") {
		t.Fatalf("unexpected AAD prefix: %q", string(kv1.aad))
	}
	if kv1.gcm == nil || kv1.gcm != kv2.gcm {
		t.Fatalf("expected kv1 and kv2 with identical 32-byte key to share one cipher.AEAD")
	}
	if kv1.gcm == kv3.gcm {
		t.Fatalf("expected distinct 32-byte keys to produce distinct cipher.AEAD instances")
	}

	// Empty vault leaves all payload maps nil until written.
	if kv1.payload.Identities != nil || kv1.payload.TallyKeys != nil ||
		kv1.payload.DissentOpenings != nil || kv1.payload.Claims != nil ||
		kv1.payload.SealedRationales != nil {
		t.Fatalf("expected lazy nil maps on fresh KeyVault, got %+v", kv1.payload)
	}

	// Write across every map lazily and confirm persistence round-trip.
	if _, _, err := kv1.EnsureIdentity("w1"); err != nil {
		t.Fatalf("EnsureIdentity: %v", err)
	}
	if err := kv1.PutClaim("proto-1", nex.ClaimRequest{TaskID: "t1"}, []byte("sig")); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if err := kv1.PutDissentOpenings("acc-1", "w1", map[string][]byte{"opt1": {1, 2, 3}}); err != nil {
		t.Fatalf("PutDissentOpenings: %v", err)
	}
	tk, err := nex.NewSealedTallyKeyWithProvider(nex.HEProviderIDReferenceMathBig, 3072, false)
	if err != nil {
		t.Fatalf("NewSealedTallyKeyWithProvider: %v", err)
	}
	if err := kv1.PutTallyKey("acc-1", tk); err != nil {
		t.Fatalf("PutTallyKey: %v", err)
	}
	if err := kv1.PutSealedRationale("acc-1", "w1", "salt", "hash", "rationale"); err != nil {
		t.Fatalf("PutSealedRationale: %v", err)
	}

	reopened, err := OpenKeyVault(filepath.Join(dir, "v1.enc"), "swm-1", keyA[:])
	if err != nil {
		t.Fatalf("reopen v1: %v", err)
	}
	if _, _, ok, err := reopened.Identity("w1"); err != nil || !ok {
		t.Fatalf("Identity after reopen: ok=%v err=%v", ok, err)
	}
	if _, _, ok := reopened.Claim("proto-1"); !ok {
		t.Fatal("Claim missing after reopen")
	}
	if _, ok := reopened.DissentOpening("acc-1", "w1", "opt1"); !ok {
		t.Fatal("DissentOpening missing after reopen")
	}
	if _, err := reopened.RestoreTallyKey("acc-1"); err != nil {
		t.Fatalf("RestoreTallyKey after reopen: %v", err)
	}
	if rats := reopened.SealedRationales("acc-1"); len(rats) != 1 {
		t.Fatalf("SealedRationales len = %d, want 1", len(rats))
	}

	// Reopening an empty persisted vault keeps unpopulated maps nil.
	if err := kv2.persistLocked(); err != nil {
		t.Fatalf("persistLocked empty kv2: %v", err)
	}
	reopenedEmpty, err := OpenKeyVault(filepath.Join(dir, "v2.enc"), "swm-2", keyA[:])
	if err != nil {
		t.Fatalf("reopen empty kv2: %v", err)
	}
	if reopenedEmpty.payload.TallyKeys != nil || reopenedEmpty.payload.Claims != nil {
		t.Fatalf("expected unpopulated maps to stay nil after decryptLocked, got %+v", reopenedEmpty.payload)
	}
}
