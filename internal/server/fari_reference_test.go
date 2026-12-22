//go:build darwin || linux

package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Set NECTERE_TEST_CHROME to run the reference controls in an isolated dashboard.
func TestFariReferenceDashboard(t *testing.T) {
	runFariDashboard(t, "off", "fari_reference_browser.js")
}

// Exercise the default mode in a real dashboard, without opting into steps.
func TestTaskStepsDashboard(t *testing.T) {
	runFariDashboard(t, "", "task_steps_browser.js", "compile", "review_api", "publish")
}

func TestAuroraDashboard(t *testing.T) {
	runFariDashboard(t, "", "aurora_browser.js", "compile", "review_api", "publish")
}

func runFariDashboard(t *testing.T, setting, script string, tasks ...string) {
	t.Helper()
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME for dashboard integration")
	}
	for _, mode := range []string{"embedded", "live"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("NECTERE_FARI_UI", setting)
			t.Setenv("NECTERE_LIVE_ASSETS", "0")
			if mode == "live" {
				dir, err := filepath.Abs("assets")
				if err != nil {
					t.Fatal(err)
				}
				t.Setenv("NECTERE_LIVE_ASSETS", "1")
				t.Setenv("NECTERE_LIVE_ASSETS_DIR", dir)
			}
			h := newServerTestHarness(t, true)
			snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Fari reference", GoalPurpose: "Verify the dashboard", CoordinatorConvID: "coord"})
			for i, task := range tasks {
				req := swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: "coord", Name: task, Purpose: "Check dashboard", ReadOnly: true}
				if script == "aurora_browser.js" && i > 0 {
					req.DependsOn = []swarm.PendingTaskDep{{TaskName: tasks[i-1]}}
				}
				if _, err := h.Swarms.CreateTask(req); err != nil {
					t.Fatal(err)
				}
			}
			js, err := os.ReadFile(filepath.Join("testdata", script))
			if err != nil {
				t.Fatal(err)
			}
			page := h.doRec("GET", "/", nil).Body.String()
			page = strings.Replace(page, "</body>", "<script>"+string(js)+"</script></body>", 1)
			result := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/":
					w.Header().Set("Content-Type", "text/html; charset=utf-8")
					_, _ = io.WriteString(w, page)
				case "/test-result":
					body, _ := io.ReadAll(io.LimitReader(r.Body, 8192))
					select {
					case result <- string(body):
					default:
					}
				default:
					h.Handler.ServeHTTP(w, r)
				}
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.Command(browser, "--headless", "--no-first-run", "--no-default-browser-check", "--user-data-dir="+t.TempDir(), srv.URL+"/?token="+h.Token+"&swarm="+snap.SwarmID)
			// Chrome starts helper processes. Keep them in a dedicated process group
			// so none can continue writing after the temporary profile is removed.
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			defer func() {
				group := -cmd.Process.Pid
				_ = syscall.Kill(group, syscall.SIGTERM)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					_ = syscall.Kill(group, syscall.SIGKILL)
					<-done
				}
				deadline := time.Now().Add(5 * time.Second)
				for syscall.Kill(group, 0) == nil && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if syscall.Kill(group, 0) == nil {
					_ = syscall.Kill(group, syscall.SIGKILL)
					deadline = time.Now().Add(5 * time.Second)
					for syscall.Kill(group, 0) == nil && time.Now().Before(deadline) {
						time.Sleep(10 * time.Millisecond)
					}
					if syscall.Kill(group, 0) == nil {
						t.Error("Chrome helpers did not exit before profile cleanup")
					}
				}
			}()
			select {
			case message := <-result:
				if message != "ok" {
					t.Fatal(message)
				}
			case <-ctx.Done():
				t.Fatalf("Chrome timed out waiting for %s", script)
			}
		})
	}
}
