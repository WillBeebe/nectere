package server

import (
	"net/http"
	"net/http/pprof"
	"os"
	"reflect"
	"runtime"
	"runtime/metrics"
	"strings"
	"time"
	"weak"
)

// RuntimeMemorySnapshot reports Go runtime/metrics memory classes, GC telemetry,
// goroutine count, and bounded server cache byte/entry gauges for continuous
// memory observability (Phase 4 guardrail).
type RuntimeMemorySnapshot struct {
	CollectedAt       time.Time          `json:"collected_at"`
	NumGoroutine      int                `json:"num_goroutine"`
	HeapObjectsBytes  uint64             `json:"heap_objects_bytes"`
	HeapUnusedBytes   uint64             `json:"heap_unused_bytes"`
	HeapFreeBytes     uint64             `json:"heap_free_bytes"`
	HeapReleasedBytes uint64             `json:"heap_released_bytes"`
	HeapLiveBytes     uint64             `json:"heap_live_bytes"`
	HeapGoalBytes     uint64             `json:"heap_goal_bytes"`
	HeapAllocsBytes   uint64             `json:"heap_allocs_bytes"`
	HeapFreesBytes    uint64             `json:"heap_frees_bytes"`
	StackInuseBytes   uint64             `json:"stack_inuse_bytes"`
	MSpanInuseBytes   uint64             `json:"mspan_inuse_bytes"`
	MCacheInuseBytes  uint64             `json:"mcache_inuse_bytes"`
	OtherSysBytes     uint64             `json:"other_sys_bytes"`
	GoMemLimitBytes   uint64             `json:"gomemlimit_bytes"`
	GCCyclesTotal     uint64             `json:"gc_cycles_total"`
	GCCPUSeconds      float64            `json:"gc_cpu_seconds"`
	TotalCPUSeconds   float64            `json:"total_cpu_seconds"`
	GCCPUFraction     float64            `json:"gc_cpu_fraction"`
	Caches            ServerCacheMetrics `json:"caches"`
}

// ServerCacheMetrics exposes bounded server-side cache occupancy in entries and bytes.
type ServerCacheMetrics struct {
	ConvMetaEntries       int   `json:"conv_meta_entries"`
	ConvMetaBytes         int64 `json:"conv_meta_bytes"`
	ConvMetaMaxBytes      int64 `json:"conv_meta_max_bytes"`
	TerminalUsageCount    int   `json:"terminal_usage_entries"`
	UsageCacheCount       int   `json:"usage_cache_entries"`
	LiveAssetsCount       int   `json:"live_assets_entries"`
	StaticAssetsBytes     int64 `json:"static_assets_bytes"`
	GraphsCacheEntries    int   `json:"graphs_cache_entries"`
	PipelinesCacheEntries int   `json:"pipelines_cache_entries"`
	AgentsCacheEntries    int   `json:"agents_cache_entries"`
	HookUICacheEntries    int   `json:"hook_ui_cache_entries"`
	DashboardLinksCount   int   `json:"dashboard_links_count"`
	InteractiveWakesCount int   `json:"interactive_wakes_count"`
	MCPSessionsCount      int   `json:"mcp_sessions_count"`
	SnapshotCacheEntries  int   `json:"snapshot_cache_entries"`
	SnapshotCacheBytes    int64 `json:"snapshot_cache_bytes"`
	AuthorityClusters     int   `json:"authority_clusters"`
	SSESubscribers        int64 `json:"sse_subscribers"`
}

func snapshotCacheMetrics(sc *swarmSnapshotCache) (entries int, totalBytes int64) {
	if sc == nil {
		return 0, 0
	}
	// Prefer swarmSnapshotCache.Stats() once wired, which accounts for raw+gz+delta bytes safely.
	if m := reflect.ValueOf(sc).MethodByName("Stats"); m.IsValid() && m.Type().NumIn() == 0 && m.Type().NumOut() == 1 {
		out := m.Call(nil)[0]
		if out.Kind() == reflect.Struct {
			if f := out.FieldByName("Entries"); f.IsValid() && f.CanInt() {
				entries = int(f.Int())
			}
			if f := out.FieldByName("Bytes"); f.IsValid() && f.CanInt() {
				totalBytes = f.Int()
			}
			return entries, totalBytes
		}
	}
	sc.mu.Lock()
	entries = len(sc.entries)
	for _, el := range sc.entries {
		if ent, ok := el.Value.(*swarmSnapshotCacheEntry); ok && ent != nil && ent.payload != nil {
			totalBytes += int64(len(ent.payload.raw))
		}
	}
	sc.mu.Unlock()
	return entries, totalBytes
}

func (s *Server) collectRuntimeMemorySnapshot() RuntimeMemorySnapshot {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/stacks:bytes"},
		{Name: "/memory/classes/metadata/mspan/inuse:bytes"},
		{Name: "/memory/classes/metadata/mcache/inuse:bytes"},
		{Name: "/memory/classes/other:bytes"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/heap/goal:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/heap/frees:bytes"},
		{Name: "/gc/gomemlimit:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/total:cpu-seconds"},
	}
	metrics.Read(samples)
	u64 := func(i int) uint64 {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			return samples[i].Value.Uint64()
		}
		return 0
	}
	f64 := func(i int) float64 {
		if samples[i].Value.Kind() == metrics.KindFloat64 {
			return samples[i].Value.Float64()
		}
		return 0
	}

	gcCPU := f64(14)
	totCPU := f64(15)
	gcFrac := 0.0
	if totCPU > 0 {
		gcFrac = gcCPU / totCPU
	}

	var caches ServerCacheMetrics
	if cm := s.convMeta.Load(); cm != nil {
		cm.mu.Lock()
		caches.ConvMetaEntries = len(cm.entries)
		caches.ConvMetaBytes = cm.totalBytes
		caches.ConvMetaMaxBytes = cm.maxBytes
		cm.mu.Unlock()
	} else {
		caches.ConvMetaMaxBytes = maxConvMetaCacheBytes
	}
	// Post-P25 usage tracking is unified in swarm.UsageTracker; read its bounded
	// occupancy without eagerly allocating a tracker on debug scrapes.
	usageCounted := false
	if s.cfg.Swarms != nil {
		if ut := s.cfg.Swarms.UsageTracker(); ut != nil {
			caches.UsageCacheCount = ut.CacheLen()
			usageCounted = true
		}
	}
	if !usageCounted {
		s.usageMu.Lock()
		if hit := s.usageCache[serverUsageTrackerKey]; hit.tracker != nil {
			caches.UsageCacheCount = hit.tracker.CacheLen()
		} else {
			caches.UsageCacheCount = len(s.usageCache)
		}
		s.usageMu.Unlock()
	}
	s.liveAssetsMu.RLock()
	caches.LiveAssetsCount = len(s.liveAssets)
	s.liveAssetsMu.RUnlock()
	caches.StaticAssetsBytes = staticAssetsTotalBytes(s.staticAssets)
	s.graphsMu.Lock()
	caches.GraphsCacheEntries = len(s.graphsCache)
	s.graphsMu.Unlock()
	s.pipelinesMu.RLock()
	caches.PipelinesCacheEntries = len(s.pipelinesCache)
	s.pipelinesMu.RUnlock()
	s.agentsMu.RLock()
	caches.AgentsCacheEntries = len(s.agentsCache)
	s.agentsMu.RUnlock()
	if hc := s.hookNoticeCache(); hc != nil {
		hc.mu.Lock()
		caches.HookUICacheEntries = len(hc.entries)
		hc.mu.Unlock()
	}
	s.dashboardMu.Lock()
	caches.DashboardLinksCount = len(s.dashboardLinks)
	s.dashboardMu.Unlock()
	if s.interactiveWakes != nil {
		s.interactiveWakes.mu.Lock()
		caches.InteractiveWakesCount = len(s.interactiveWakes.sessions)
		s.interactiveWakes.mu.Unlock()
	}
	mcpStoresMu.Lock()
	mcpStore := mcpStores[weak.Make(s)]
	mcpStoresMu.Unlock()
	if mcpStore != nil {
		mcpStore.mu.Lock()
		caches.MCPSessionsCount = len(mcpStore.sessions)
		mcpStore.mu.Unlock()
	}
	caches.SnapshotCacheEntries, caches.SnapshotCacheBytes = snapshotCacheMetrics(s.snapshotCache)
	if s.authorityState != nil {
		if counter, ok := s.authorityState.(interface{ clusterCount() int }); ok {
			caches.AuthorityClusters = counter.clusterCount()
		}
	}
	if s.events != nil {
		caches.SSESubscribers = int64(s.events.ActiveCount())
	}

	return RuntimeMemorySnapshot{
		CollectedAt:       time.Now().UTC(),
		NumGoroutine:      runtime.NumGoroutine(),
		HeapObjectsBytes:  u64(0),
		HeapUnusedBytes:   u64(1),
		HeapFreeBytes:     u64(2),
		HeapReleasedBytes: u64(3),
		StackInuseBytes:   u64(4),
		MSpanInuseBytes:   u64(5),
		MCacheInuseBytes:  u64(6),
		OtherSysBytes:     u64(7),
		HeapLiveBytes:     u64(8),
		HeapGoalBytes:     u64(9),
		HeapAllocsBytes:   u64(10),
		HeapFreesBytes:    u64(11),
		GoMemLimitBytes:   u64(12),
		GCCyclesTotal:     u64(13),
		GCCPUSeconds:      gcCPU,
		TotalCPUSeconds:   totCPU,
		GCCPUFraction:     gcFrac,
		Caches:            caches,
	}
}

func (s *Server) handleDebugMemory(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.collectRuntimeMemorySnapshot())
}

func pprofEnabledFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_ENABLE_PPROF"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (s *Server) registerOptionalPprofRoutes() {
	if !pprofEnabledFromEnv() {
		return
	}
	s.mux.HandleFunc("GET /debug/pprof/", s.auth(pprof.Index))
	s.mux.HandleFunc("GET /debug/pprof/cmdline", s.auth(pprof.Cmdline))
	s.mux.HandleFunc("GET /debug/pprof/profile", s.auth(pprof.Profile))
	s.mux.HandleFunc("GET /debug/pprof/symbol", s.auth(pprof.Symbol))
	s.mux.HandleFunc("GET /debug/pprof/trace", s.auth(pprof.Trace))
	s.mux.HandleFunc("GET /debug/pprof/heap", s.auth(pprof.Handler("heap").ServeHTTP))
	s.mux.HandleFunc("GET /debug/pprof/allocs", s.auth(pprof.Handler("allocs").ServeHTTP))
	s.mux.HandleFunc("GET /debug/pprof/goroutine", s.auth(pprof.Handler("goroutine").ServeHTTP))
}
