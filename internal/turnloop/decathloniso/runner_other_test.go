//go:build !linux

package decathloniso

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func TestNonLinuxFailsClosed(t *testing.T) {
	if _, err := NewRunner(nil); !errors.Is(err, ErrUnsupportedEnforcement) || !errors.Is(err, supervisor.ErrUnsupportedEnforcement) {
		t.Fatalf("NewRunner(nil) err = %v, want wrapped ErrUnsupportedEnforcement", err)
	}
	ops := DefaultOps()
	if err := ops.Probe(context.Background(), leaseworker.Spec{}); !errors.Is(err, ErrUnsupportedEnforcement) {
		t.Fatalf("Probe err = %v", err)
	}
	if _, err := ops.RunWithGrant(context.Background(), leaseworker.Spec{}, "", time.Now(), leaseworker.RuntimeGrant{}); !errors.Is(err, ErrUnsupportedEnforcement) {
		t.Fatalf("RunWithGrant err = %v", err)
	}
	if err := ops.StopUnit(context.Background(), ""); !errors.Is(err, ErrUnsupportedEnforcement) {
		t.Fatalf("StopUnit err = %v", err)
	}
	if _, err := ops.NewUnitName(); !errors.Is(err, ErrUnsupportedEnforcement) {
		t.Fatalf("NewUnitName err = %v", err)
	}
}
