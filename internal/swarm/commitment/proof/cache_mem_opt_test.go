package proof

import (
	"fmt"
	"reflect"
	"testing"
)

func TestProofCacheBoundsAndResetShrink(t *testing.T) {
	t.Parallel()
	if DefaultProofCacheMaxBytes != 4<<20 {
		t.Fatalf("DefaultProofCacheMaxBytes = %d, want %d (4 MiB)", DefaultProofCacheMaxBytes, 4<<20)
	}
	if proofCacheKeyDomain != "nectere/proof-cache/v1" {
		t.Fatalf("proofCacheKeyDomain = %q", proofCacheKeyDomain)
	}

	c := NewVerifiedProofCache(1024, 4<<20)
	for i := range 32 {
		c.Put(fmt.Sprintf("small-%d", i), i, 128)
	}
	smallPtr := reflect.ValueOf(c.entries).Pointer()
	c.Reset()
	if c.Len() != 0 || c.Bytes() != 0 {
		t.Fatalf("expected empty cache after Reset, len=%d bytes=%d", c.Len(), c.Bytes())
	}
	if reflect.ValueOf(c.entries).Pointer() != smallPtr {
		t.Fatal("expected small entries map (<=256) cleared in-place on Reset")
	}

	for i := range 300 {
		c.Put(fmt.Sprintf("large-%d", i), i, 128)
	}
	largePtr := reflect.ValueOf(c.entries).Pointer()
	c.Reset()
	if c.Len() != 0 || c.Bytes() != 0 {
		t.Fatalf("expected empty cache after Reset, len=%d bytes=%d", c.Len(), c.Bytes())
	}
	if reflect.ValueOf(c.entries).Pointer() == largePtr {
		t.Fatal("expected oversized entries map (>256) reallocated on Reset")
	}
}
