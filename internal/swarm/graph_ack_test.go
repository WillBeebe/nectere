package swarm

import (
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestGraphAckFirstAcrossConcurrentTabs(t *testing.T) {
	ls := &liveSwarm{graphLaunch: time.Now().Add(-50 * time.Millisecond)}
	m := &Manager{swarms: map[string]*liveSwarm{"fresh": ls, "restored": {}}}
	before := telemetry.Default().GraphLaunch.Snapshot()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			m.RecordGraphAck("fresh", true)
			m.RecordGraphAck("fresh", false)
			m.RecordGraphAck("restored", true)
			m.RecordGraphAck("unknown", false)
		})
	}
	wg.Wait()
	after := telemetry.Default().GraphLaunch.Snapshot()
	if after.First.Count-before.First.Count != 1 || after.Provisional.Count-before.Provisional.Count != 1 || after.Authoritative.Count-before.Authoritative.Count != 1 || after.Subsecond-before.Subsecond != 1 {
		t.Fatalf("before %+v, after %+v", before, after)
	}
}
