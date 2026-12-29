//go:build darwin || linux

package obligations

import "testing"

func TestFrontierLockExcludesSecondOwnerAndReopens(t *testing.T) {
	dir := t.TempDir()
	release, err := lock(dir)
	if err != nil {
		t.Fatal(err)
	}
	second, err := lock(dir)
	release()
	if err == nil {
		second()
		t.Fatal("second lock on the same directory succeeded, want rejection")
	}
	release, err = lock(dir)
	if err != nil {
		t.Fatalf("reacquire after close: %v", err)
	}
	release()
}
