package supervisor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestHealthGate_Defaults(t *testing.T) {
	gate := NewHealthGate(HealthGateConfig{})
	if gate.StartupTimeout() != 15*time.Second {
		t.Fatalf("default StartupTimeout = %v, want 15s", gate.StartupTimeout())
	}
	if gate.MinStableWindow() != 30*time.Second {
		t.Fatalf("default MinStableWindow = %v, want 30s", gate.MinStableWindow())
	}
}

func TestHealthGate_StartupTimeoutAndChildExit(t *testing.T) {
	t.Run("startup_timeout", func(t *testing.T) {
		gate := NewHealthGate(HealthGateConfig{
			StartupTimeout:  60 * time.Millisecond,
			MinStableWindow: 50 * time.Millisecond,
			ProbeInterval:   15 * time.Millisecond,
			Probe: func(ctx context.Context) error {
				return errors.New("still booting")
			},
		})
		res := gate.Evaluate(context.Background(), nil)
		if res.Passed || res.Phase != PhaseStartup || !errors.Is(res.Err, ErrHealthGateStartupTimeout) {
			t.Fatalf("expected startup timeout failure, got %+v", res)
		}
	})

	t.Run("crash_during_probation", func(t *testing.T) {
		var probes atomic.Int32
		exitCh := make(chan error, 1)
		gate := NewHealthGate(HealthGateConfig{
			StartupTimeout:  time.Second,
			MinStableWindow: 500 * time.Millisecond,
			ProbeInterval:   20 * time.Millisecond,
			Probe: func(ctx context.Context) error {
				if probes.Add(1) == 3 {
					select {
					case exitCh <- errors.New("segfault"):
					default:
					}
				}
				return nil
			},
		})
		res := gate.Evaluate(context.Background(), exitCh)
		if res.Passed || res.Phase != PhaseProbation || !errors.Is(res.Err, ErrHealthGateProbationFailed) {
			t.Fatalf("expected probation crash failure, got %+v", res)
		}
	})
}

func TestHealthGate_ConsecutiveProbeFailures_And_RuntimeHealthPass(t *testing.T) {
	t.Run("fails_after_max_consecutive_probe_failures", func(t *testing.T) {
		var calls atomic.Int32
		gate := NewHealthGate(HealthGateConfig{
			StartupTimeout:         time.Second,
			MinStableWindow:        500 * time.Millisecond,
			ProbeInterval:          15 * time.Millisecond,
			MaxConsecutiveFailures: 2,
			Probe: func(ctx context.Context) error {
				n := calls.Add(1)
				if n >= 3 {
					return errors.New("health check 503")
				}
				return nil
			},
		})
		res := gate.Evaluate(context.Background(), nil)
		if res.Passed || res.Phase != PhaseProbation || !errors.Is(res.Err, ErrHealthGateProbationFailed) {
			t.Fatalf("expected probation failure on consecutive probe errors, got %+v", res)
		}
	})

	t.Run("tolerates_single_blip_and_passes_via_runtime_json", func(t *testing.T) {
		var reqs atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Sidecar-Token") != "tok-hg" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			n := reqs.Add(1)
			if n == 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}))
		defer ts.Close()

		var port int
		_, _ = fmtSscanfPort(ts.URL, &port)
		rtPath := filepath.Join(t.TempDir(), "runtime.json")
		rtJSON := []byte(`{"port":` + itoa(port) + `,"token":"tok-hg","pid":123}`)
		if err := os.WriteFile(rtPath, rtJSON, 0o600); err != nil {
			t.Fatal(err)
		}

		gate := NewHealthGate(HealthGateConfig{
			StartupTimeout:         time.Second,
			MinStableWindow:        120 * time.Millisecond,
			ProbeInterval:          15 * time.Millisecond,
			MaxConsecutiveFailures: 2,
			RuntimeFile:            rtPath,
		})
		res := gate.Evaluate(context.Background(), nil)
		if !res.Passed || res.Phase != PhasePromoted {
			t.Fatalf("expected probation promotion despite single transient blip, got %+v", res)
		}
		if res.ProbeSuccesses < 3 {
			t.Fatalf("expected >=3 successful probes, got %d", res.ProbeSuccesses)
		}
	})
}

func fmtSscanfPort(rawURL string, port *int) (int, error) {
	// Parse port from httptest URL http://127.0.0.1:<port>
	for i := len(rawURL) - 1; i >= 0; i-- {
		if rawURL[i] == ':' {
			var p int
			for _, ch := range rawURL[i+1:] {
				p = p*10 + int(ch-'0')
			}
			*port = p
			return 1, nil
		}
	}
	return 0, errors.New("no port")
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
