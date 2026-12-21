package collaboration

import (
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
)

func truncateText(s string, n int) string { return reviewpolicy.Truncate(s, n) }

// Discussion owns ephemeral thread hop budgets and sender/recipient wake rate windows.
type Discussion struct {
	mu          sync.Mutex
	threadTTL   map[string]int
	peerWakeLog map[string][]time.Time
}

func (d *Discussion) ThreadTTL(id string) (int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	v, ok := d.threadTTL[id]
	return v, ok
}
func (d *Discussion) ResolveThreadTTL(id string, req *int, silent bool, intent string, hydrated int, exists bool) (ttl int, record, downgrade bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.threadTTL == nil && id != "" {
		d.threadTTL = make(map[string]int)
	}
	if silent {
		if id != "" {
			d.threadTTL[id] = 0
		}
		return 0, id != "" || req != nil || intent != "", true
	}
	if id != "" {
		prev, found := d.threadTTL[id]
		if !found {
			prev, found = hydrated, exists
		}
		if found {
			ttl = max(0, prev-1)
			if req != nil {
				ttl = min(ClampTTLHops(*req), ttl)
			}
		} else if req != nil {
			ttl = ClampTTLHops(*req)
		} else {
			ttl = 2
		}
		d.threadTTL[id] = ttl
		return ttl, true, ttl == 0
	}
	if req != nil {
		ttl = ClampTTLHops(*req)
		return ttl, true, ttl == 0
	}
	return 2, intent != "", false
}
func (d *Discussion) AllowPeerWake(sender, recipient string, now time.Time, capCount int, window time.Duration) bool {
	if sender == model.RoleCoordinator || sender == "" || recipient == "" {
		return true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.peerWakeLog == nil {
		d.peerWakeLog = make(map[string][]time.Time)
	}
	key, cutoff := sender+"->"+recipient, now.Add(-window)
	kept := slices.DeleteFunc(d.peerWakeLog[key], func(ts time.Time) bool { return !ts.After(cutoff) })
	if len(kept) >= capCount {
		d.peerWakeLog[key] = kept
		return false
	}
	d.peerWakeLog[key] = append(kept, now)
	return true
}
