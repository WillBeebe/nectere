package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:4188", "HTTP listen address")
	dataDir := flag.String("data-dir", filepath.Join(os.TempDir(), "nectere-voice-demo"), "Data directory for demo swarms")
	flag.Parse()

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		log.Fatalf("mkdir data-dir: %v", err)
	}
	swarms, err := swarm.NewManager(nil, *dataDir, *dataDir, nil)
	if err != nil {
		log.Fatalf("init swarm manager: %v", err)
	}
	defer swarms.Close()

	// Auto-seed a 5-node demo swarm if none exist yet.
	if len(swarms.ListSwarms()) == 0 {
		convID := fmt.Sprintf("voice-demo-%d", time.Now().UnixNano())
		snap, err := swarms.InitSwarm(context.Background(), swarm.InitSwarmRequest{
			Title:             "Fari Voice-Graph Demo",
			GoalPurpose:       "Live sub-100ms voice-driven DAG surgery powered by Fari 4 and Ada audio models",
			CoordinatorConvID: convID,
		})
		if err != nil {
			log.Fatalf("seed swarm: %v", err)
		}
		_, err = swarms.CreateTasksBatch(snap.SwarmID, convID, []swarm.CreateTaskRequest{
			{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "spec", Purpose: "Lock voice-graph API contract"},
			{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "api_build", Purpose: "Implement Fari frame ingestion", DependsOn: []swarm.PendingTaskDep{{TaskName: "spec"}}},
			{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "ui_build", Purpose: "Render Fari 4 live SVG graph", DependsOn: []swarm.PendingTaskDep{{TaskName: "spec"}}},
			{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "auth_tests", Purpose: "Verify Ed25519 stream proofs", DependsOn: []swarm.PendingTaskDep{{TaskName: "api_build"}, {TaskName: "ui_build"}}},
			{SwarmID: snap.SwarmID, CallerConvID: convID, Name: "release", Purpose: "Ship live voice-graph demo", DependsOn: []swarm.PendingTaskDep{{TaskName: "auth_tests"}}},
		})
		if err != nil {
			log.Fatalf("seed tasks: %v", err)
		}
		log.Printf("seeded demo swarm %s (5 tasks)", snap.SwarmID)
	}

	const demoToken = "nectere-voice-demo-local"
	srv := server.New(server.Config{
		DataDir: *dataDir,
		Swarms:  swarms,
		Token:   demoToken,
	})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" && r.URL.Query().Get("token") == "" {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer "+demoToken)
		}
		srv.Handler().ServeHTTP(w, r)
	})
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}()

	if ada := voicegraph.NewAdaClient(voicegraph.AdaConfig{}); ada.IsLocalSTT() {
		go func() {
			t0 := time.Now()
			if err := ada.WarmLocalSTT(context.Background()); err == nil {
				log.Printf("local STT warmed (%s) in %dms", ada.AudioBaseURL(), time.Since(t0).Milliseconds())
			}
		}()
	}

	log.Printf("Fari 4 Voice-Graph Demo live at http://%s/voice", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve: %v", err)
	}
}
