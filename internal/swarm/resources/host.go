package resources

import (
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"strings"
	"sync"
)

// --- Leaf-Locked Per-Host Local Active Conversation Index (NECTERE_MAX_LOCAL_ACTIVE) ---

// HostActive tracks strictly non-parked, non-comlink local running conversations
// across the daemon under a strict leaf lock (never acquires Manager.mu or ls.mu).
type HostActive struct {
	mu      sync.Mutex
	byConv  map[string]map[string]struct{} // convID -> set of "swarmID:key"
	bySwarm map[string]map[string]struct{} // swarmID -> set of convID
}

func NewHostActive() *HostActive {
	return &HostActive{
		byConv:  make(map[string]map[string]struct{}),
		bySwarm: make(map[string]map[string]struct{}),
	}
}

func IsLocalActiveConvEligible(convID, transport string) bool {
	if strings.TrimSpace(convID) == "" || transport == model.TransportComlink || transport == model.TransportExec || activeconv.IsSyntheticConvID(convID) {
		return false
	}
	return true
}

func (idx *HostActive) TryAcquire(swarmID, convID, key string, limit int) bool {
	if idx == nil || !IsLocalActiveConvEligible(convID, model.TransportLocal) {
		return true
	}
	if limit <= 0 {
		limit = model.DefaultMaxLocalActive
	}
	fullKey := swarmID + ":" + key
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if refs, exists := idx.byConv[convID]; exists {
		refs[fullKey] = struct{}{}
		idx.addSwarmRefLocked(swarmID, convID)
		return true
	}
	if len(idx.byConv) >= limit {
		return false
	}
	idx.byConv[convID] = map[string]struct{}{fullKey: {}}
	idx.addSwarmRefLocked(swarmID, convID)
	return true
}

func (idx *HostActive) Release(swarmID, convID, key string) {
	if idx == nil || strings.TrimSpace(convID) == "" {
		return
	}
	fullKey := swarmID + ":" + key
	idx.mu.Lock()
	defer idx.mu.Unlock()
	refs := idx.byConv[convID]
	if refs == nil {
		return
	}
	delete(refs, fullKey)
	if len(refs) == 0 {
		delete(idx.byConv, convID)
		if sw := idx.bySwarm[swarmID]; sw != nil {
			delete(sw, convID)
			if len(sw) == 0 {
				delete(idx.bySwarm, swarmID)
			}
		}
	}
}

func (idx *HostActive) ReleaseSwarm(swarmID string) {
	if idx == nil || swarmID == "" {
		return
	}
	prefix := swarmID + ":"
	idx.mu.Lock()
	defer idx.mu.Unlock()
	convs := idx.bySwarm[swarmID]
	for cid := range convs {
		refs := idx.byConv[cid]
		for k := range refs {
			if strings.HasPrefix(k, prefix) {
				delete(refs, k)
			}
		}
		if len(refs) == 0 {
			delete(idx.byConv, cid)
		}
	}
	delete(idx.bySwarm, swarmID)
}

func (idx *HostActive) Count() int {
	if idx == nil {
		return 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return len(idx.byConv)
}

func (idx *HostActive) addSwarmRefLocked(swarmID, convID string) {
	sw := idx.bySwarm[swarmID]
	if sw == nil {
		sw = make(map[string]struct{})
		idx.bySwarm[swarmID] = sw
	}
	sw[convID] = struct{}{}
}
