package v3

import (
	"strings"
	"sync"
)

type LocalAuthorityShares struct {
	mu       sync.RWMutex
	byKey    map[string]*ThresholdAuthorityCustodian
	gateKeys map[string][]string
}

func NewLocalAuthorityShares() *LocalAuthorityShares {
	return &LocalAuthorityShares{byKey: make(map[string]*ThresholdAuthorityCustodian), gateKeys: make(map[string][]string)}
}

func localShareKey(swarmID, gateID, memberName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + sanitizeName(gateID) + "\x00" + normalizeMemberName(memberName)
}

func (reg *LocalAuthorityShares) Store(swarmID, gateID string, items map[string]*ThresholdAuthorityCustodian) {
	if reg == nil || len(items) == 0 {
		return
	}
	gKey := strings.TrimSpace(swarmID) + "\x00" + sanitizeName(gateID)
	reg.mu.Lock()
	defer reg.mu.Unlock()
	for memberName, cust := range items {
		if cust == nil {
			continue
		}
		k := localShareKey(swarmID, gateID, memberName)
		reg.byKey[k] = cust
		reg.gateKeys[gKey] = append(reg.gateKeys[gKey], k)
	}
}

func (reg *LocalAuthorityShares) Get(swarmID, gateID, memberName string) (*ThresholdAuthorityCustodian, bool) {
	if reg == nil {
		return nil, false
	}
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	c, ok := reg.byKey[localShareKey(swarmID, gateID, memberName)]
	return c, ok
}

func (reg *LocalAuthorityShares) Wipe(swarmID, gateID string) {
	if reg == nil {
		return
	}
	gKey := strings.TrimSpace(swarmID) + "\x00" + sanitizeName(gateID)
	reg.mu.Lock()
	defer reg.mu.Unlock()
	for _, k := range reg.gateKeys[gKey] {
		if c := reg.byKey[k]; c != nil {
			c.Wipe()
			delete(reg.byKey, k)
		}
	}
	delete(reg.gateKeys, gKey)
}

func (reg *LocalAuthorityShares) WipeAll() {
	if reg == nil {
		return
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	for _, cust := range reg.byKey {
		if cust != nil {
			cust.Wipe()
		}
	}
	reg.byKey = nil
	reg.gateKeys = nil
}
