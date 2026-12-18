package main

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type localSwarmHistoryProvider struct {
	swarms    *swarm.Manager
	hostLabel string
	hostKind  string
}

func (p *localSwarmHistoryProvider) summaryToRecord(sum swarm.SwarmSummary) (comlinkbridge.HistoryRunRecord, bool) {
	if p == nil || p.swarms == nil || strings.TrimSpace(sum.SwarmID) == "" {
		return comlinkbridge.HistoryRunRecord{}, false
	}
	bbCount := 0
	if sum.Status == swarm.SwarmStatusActive && !sum.Archived {
		bbCount = p.swarms.CountBlackboard(sum.SwarmID, true)
	}
	raw, err := server.BuildSharedSwarmSummaryJSON(sum, bbCount)
	if err != nil {
		return comlinkbridge.HistoryRunRecord{}, false
	}
	return comlinkbridge.HistoryRunRecord{
		SwarmID:                 sum.SwarmID,
		OriginHost:              p.hostLabel,
		OriginHostKind:          p.hostKind,
		ParentSwarmID:           sum.ParentSwarmID,
		Title:                   sum.Title,
		Status:                  sum.Status,
		Archived:                sum.Archived,
		Paused:                  sum.Paused,
		BoardSeq:                sum.BoardSeq,
		CreatedAt:               sum.CreatedAt,
		UpdatedAt:               sum.UpdatedAt,
		SummaryJSON:             raw,
		SnapshotCached:          true,
		RemoteSnapshotAvailable: true,
	}, true
}

func (p *localSwarmHistoryProvider) ListLocal() []comlinkbridge.HistoryRunRecord {
	if p == nil || p.swarms == nil {
		return nil
	}
	sums := p.swarms.ListSwarmSummaries()
	out := make([]comlinkbridge.HistoryRunRecord, 0, len(sums))
	for _, sum := range sums {
		if rec, ok := p.summaryToRecord(sum); ok {
			out = append(out, rec)
		}
	}
	return out
}

func (p *localSwarmHistoryProvider) GetLocal(swarmID string) (comlinkbridge.HistoryRunRecord, bool) {
	if p == nil || p.swarms == nil || strings.TrimSpace(swarmID) == "" {
		return comlinkbridge.HistoryRunRecord{}, false
	}
	for _, sum := range p.swarms.ListSwarmSummaries() {
		if sum.SwarmID == swarmID {
			return p.summaryToRecord(sum)
		}
	}
	return comlinkbridge.HistoryRunRecord{}, false
}

func (p *localSwarmHistoryProvider) BuildLocalSnapshot(swarmID string) (comlinkbridge.HistorySnapshotRecord, bool) {
	if p == nil || p.swarms == nil || strings.TrimSpace(swarmID) == "" {
		return comlinkbridge.HistorySnapshotRecord{}, false
	}
	snap, ok := p.swarms.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return comlinkbridge.HistorySnapshotRecord{}, false
	}
	bbCount := p.swarms.CountBlackboard(swarmID, true)
	raw, err := server.BuildSharedSwarmUISnapshotJSON(p.swarms, snap, bbCount)
	if err != nil {
		return comlinkbridge.HistorySnapshotRecord{}, false
	}
	return comlinkbridge.HistorySnapshotRecord{
		SwarmID:        snap.SwarmID,
		OriginHost:     p.hostLabel,
		OriginHostKind: p.hostKind,
		BoardSeq:       snap.BoardSeq,
		UpdatedAt:      snap.UpdatedAt,
		PayloadJSON:    raw,
	}, true
}

func (p *localSwarmHistoryProvider) IsLocal(swarmID string) bool {
	if p == nil || p.swarms == nil || strings.TrimSpace(swarmID) == "" {
		return false
	}
	_, ok := p.swarms.GetSwarmReadOnly(swarmID)
	return ok
}

type serverHistoryAdapter struct {
	svc *comlinkbridge.RunHistoryService
}

func toServerHistoryRun(r comlinkbridge.HistoryRunRecord) server.SharedHistoryRun {
	return server.SharedHistoryRun{
		SwarmID:                 r.SwarmID,
		OriginPeer:              r.OriginPeer,
		OriginHost:              r.OriginHost,
		OriginHostKind:          r.OriginHostKind,
		ParentSwarmID:           r.ParentSwarmID,
		Title:                   r.Title,
		Status:                  r.Status,
		Archived:                r.Archived,
		Paused:                  r.Paused,
		BoardSeq:                r.BoardSeq,
		CreatedAt:               r.CreatedAt,
		UpdatedAt:               r.UpdatedAt,
		SyncedAt:                r.SyncedAt,
		SummaryJSON:             r.SummaryJSON,
		SnapshotCached:          r.SnapshotCached,
		RemoteSnapshotAvailable: r.RemoteSnapshotAvailable,
		HistorySource:           r.HistorySource,
	}
}

func toServerHistorySnapshot(s comlinkbridge.HistorySnapshotRecord) server.SharedHistorySnapshot {
	return server.SharedHistorySnapshot{
		SwarmID:        s.SwarmID,
		OriginPeer:     s.OriginPeer,
		OriginHost:     s.OriginHost,
		OriginHostKind: s.OriginHostKind,
		BoardSeq:       s.BoardSeq,
		UpdatedAt:      s.UpdatedAt,
		SyncedAt:       s.SyncedAt,
		SHA256:         s.SHA256,
		PayloadJSON:    s.PayloadJSON,
		Source:         s.Source,
	}
}

func toServerHistoryStatus(st comlinkbridge.HistorySyncStatus) server.SharedHistoryStatus {
	return server.SharedHistoryStatus{
		Configured:     st.Configured,
		Role:           st.Role,
		Syncing:        st.Syncing,
		SyncedAt:       st.SyncedAt,
		RegistryOnline: st.RegistryOnline,
		RegistryHost:   st.RegistryHost,
		OnlinePeers:    st.OnlinePeers,
		RemoteCount:    st.RemoteCount,
		LastError:      st.LastError,
	}
}

func (a *serverHistoryAdapter) ListSummaries() []server.SharedHistoryRun {
	runs := a.svc.ListSummaries()
	out := make([]server.SharedHistoryRun, len(runs))
	for i, r := range runs {
		out[i] = toServerHistoryRun(r)
	}
	return out
}

func (a *serverHistoryAdapter) HasRun(swarmID string) (server.SharedHistoryRun, bool) {
	r, ok := a.svc.HasRun(swarmID)
	if !ok {
		return server.SharedHistoryRun{}, false
	}
	return toServerHistoryRun(r), true
}

func (a *serverHistoryAdapter) RefreshIndex(ctx context.Context, force bool) server.SharedHistoryStatus {
	return toServerHistoryStatus(a.svc.RefreshIndex(ctx, force))
}

func (a *serverHistoryAdapter) GetSnapshot(ctx context.Context, swarmID string, wantFresh bool) (server.SharedHistorySnapshot, error) {
	snap, err := a.svc.GetSnapshot(ctx, swarmID, wantFresh)
	if err != nil {
		if errors.Is(err, comlinkbridge.ErrHistorySnapshotUnavailable) {
			return server.SharedHistorySnapshot{}, errors.Join(server.ErrSharedHistoryUnavailable, err)
		}
		if errors.Is(err, comlinkbridge.ErrHistoryNotFound) {
			return server.SharedHistorySnapshot{}, server.ErrSharedHistoryNotFound
		}
		return server.SharedHistorySnapshot{}, err
	}
	return toServerHistorySnapshot(snap), nil
}

func (a *serverHistoryAdapter) GetCachedSnapshot(swarmID string) (server.SharedHistorySnapshot, bool) {
	snap, ok := a.svc.GetCachedSnapshot(swarmID)
	if !ok {
		return server.SharedHistorySnapshot{}, false
	}
	return toServerHistorySnapshot(snap), true
}

func (a *serverHistoryAdapter) Status() server.SharedHistoryStatus {
	return toServerHistoryStatus(a.svc.Status())
}

func (a *serverHistoryAdapter) NotifyLocalChange(swarmID string) {
	a.svc.NotifyLocalChange(swarmID)
}

func initSharedRunHistory(dataDir, hostLabel, hostKind string, swarmMgr *swarm.Manager, srv *server.Server, cbCfg comlinkbridge.Config, cbEnabled bool) *comlinkbridge.RunHistoryService {
	if strings.TrimSpace(dataDir) == "" || swarmMgr == nil || srv == nil {
		return nil
	}
	cfg, err := comlinkbridge.RunHistoryConfigFromEnv()
	if err != nil {
		log.Printf("[dag-runner] warning: invalid shared run history config (%v); disabling shared history", err)
		return nil
	}
	if !cfg.Enabled {
		return nil
	}
	dbPath := filepath.Join(dataDir, comlinkbridge.RunHistoryDBFilename)
	_, dbExistsErr := os.Stat(dbPath)
	dbExists := dbExistsErr == nil

	hasMeshPeers := cfg.HasExplicitConfig ||
		strings.TrimSpace(cbCfg.WorkspacePeers) != "" ||
		strings.TrimSpace(os.Getenv(comlinkbridge.EnvWorkspacePeers)) != "" ||
		strings.TrimSpace(os.Getenv(comlinkbridge.EnvAllowedOperators)) != ""
	if !cbEnabled || !hasMeshPeers {
		if !dbExists {
			return nil
		}
		// Keep previously synced history readable offline without advertising live sync.
		cfg.Enabled = false
	}

	maxBytes := comlinkbridge.DefaultLeafHistorySnapshotMaxBytes
	maxRuns := comlinkbridge.DefaultLeafHistoryMaxRuns
	if cfg.Role == comlinkbridge.HistoryRoleRegistry {
		maxBytes = comlinkbridge.DefaultRegistryHistorySnapshotMaxBytes
		maxRuns = comlinkbridge.DefaultRegistryHistoryMaxRuns
	}
	store, err := comlinkbridge.OpenRunHistoryStore(dbPath, maxBytes, maxRuns)
	if err != nil {
		log.Printf("[dag-runner] warning: open shared run history store %q failed: %v", dbPath, err)
		return nil
	}
	local := &localSwarmHistoryProvider{
		swarms:    swarmMgr,
		hostLabel: hostLabel,
		hostKind:  hostKind,
	}
	svc := comlinkbridge.NewRunHistoryService(store, cfg, hostLabel, hostKind, local, srv.NotifySharedHistoryChanged)
	srv.SetSharedHistory(&serverHistoryAdapter{svc: svc})
	return svc
}
