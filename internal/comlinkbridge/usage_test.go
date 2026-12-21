package comlinkbridge

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/portus"
)

func TestPortusReportUsage(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	t.Setenv("NECTERE_USAGE_DIR", "")

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const swarmID = "swm-report-usage"
	brA, brB, router, _, numA, numB := setupPortusPair(t, ctx, swarmID)
	payload := []byte(portusASCIIPayload(32<<10, 1))
	digest, size, err := brB.Federation.StageAuthorizedArtifact(numA, swarmID, "usage", "output", payload)
	must(t, err)

	receiver := brA.Federation.sessionOwner()
	st := receiver.getOrCreatePortusState()
	pull := func(opts portus.Options) ([]byte, error) {
		st.mu.Lock()
		st.recvOpts = opts
		st.mu.Unlock()
		return receiver.pullWorkReportArtifactBytes(ctx, numB, swarmID, "usage", "output", digest, size)
	}

	before := telemetry.Default().Snapshot().Usage
	assertUsage := func(ok, failed, resumes, resumedBytes uint64) {
		t.Helper()
		after := telemetry.Default().Snapshot().Usage
		for event, want := range map[string]uint64{
			"portus_report_ok": ok, "portus_report_error": failed,
			"portus_resumed_ok": resumes, "portus_resumed_bytes": resumedBytes,
		} {
			if got := after[event] - before[event]; got != want {
				t.Errorf("%s incremented by %d, want %d", event, got, want)
			}
		}
	}

	const limit = 8192
	_, err = pull(portus.Options{MaxBytes: limit})
	check(t, errors.Is(err, portus.ErrInterrupted), "limited report pull: %v, want ErrInterrupted", err)
	assertUsage(0, 1, 0, 0)

	got, err := pull(portus.Options{})
	must(t, err)
	check(t, bytes.Equal(got, payload), "resumed report payload differs")
	assertUsage(1, 1, 1, limit)

	recvDir, err := receiver.ensurePortusDir(false)
	must(t, err)
	dest := filepath.Join(recvDir, digest)
	must(t, os.WriteFile(dest, payload, 0o600))
	beforeRequests := portusCountOp(router, OpArtifactRangeReq)
	got, err = pull(portus.Options{})
	must(t, err)
	check(t, bytes.Equal(got, payload), "existing report payload differs")
	assertUsage(1, 1, 1, limit)

	must(t, os.WriteFile(dest, bytes.Repeat([]byte("x"), len(payload)), 0o600))
	_, err = pull(portus.Options{})
	check(t, err != nil, "accepted corrupt existing report")
	check(t, portusCountOp(router, OpArtifactRangeReq) == beforeRequests, "existing reports triggered a range request")
	assertUsage(1, 2, 1, limit)
}
