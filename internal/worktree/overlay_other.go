//go:build !linux

package worktree

import "context"

func probeOverlayLive(_ context.Context) OverlayProbeResult {
	return OverlayProbeResult{
		Supported: false,
		Reason:    "non_linux_host",
	}
}

// MountOverlay returns ErrOverlayUnsupported on non-Linux hosts.
func MountOverlay(_ context.Context, _ OverlayMountSpec) error {
	return ErrOverlayUnsupported
}

// UnmountOverlay is a no-op on non-Linux hosts.
func UnmountOverlay(_ context.Context, _ string) error {
	return nil
}

// ListMountedOverlays returns nil on non-Linux hosts.
func ListMountedOverlays(_ []string) ([]MountedOverlay, error) {
	return nil, nil
}

// SweepOrphanOverlays is a no-op on non-Linux hosts.
func SweepOrphanOverlays(_ context.Context, _ []string, _ map[string]bool) (*OverlaySweepResult, error) {
	return &OverlaySweepResult{}, nil
}
