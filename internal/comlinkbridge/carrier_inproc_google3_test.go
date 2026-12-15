//go:build google3

package comlinkbridge

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestConnectInProcessDisabledInGoogle3(t *testing.T) {
	c, err := ConnectInProcess(context.Background(), Config{InProcess: true, StateDir: "/tmp/state"}, ClientOptions{})
	if c != nil || err == nil {
		t.Fatalf("ConnectInProcess in google3 = (%v, %v), want (nil, error)", c, err)
	}
	var he *HandsetError
	if !errors.As(err, &he) || he.Code != HandsetErrInvalidConfig || !he.IsPermanent() {
		t.Fatalf("expected permanent HandsetErrInvalidConfig, got %v", err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "google3") {
		t.Fatalf("expected google3 in error message, got %q", err.Error())
	}
}
