package collaboration

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const maxCachedSteerSwarms = 512

type SteeringFacts struct {
	SwarmID              string
	Height, Epoch        uint64
	Directives           []PersistedSteerDirective
	Authorities          []nex.SteerAuthority
	AuthorityFingerprint [32]byte
}
type cachedSteerStack struct {
	effHash, rendered string
	layers            []ComposedSteerLayer
}

type cachedSteerEpoch struct {
	swarmID, l0Hash                           string
	epoch, maxExpiredHeight, nextExpiryHeight uint64
	dirsFingerprint, authFingerprint          [32]byte
	verified                                  []nex.SteerDirective
	contentByKey                              map[string]string
	memberStacks                              map[string]cachedSteerStack
}

func (ce *cachedSteerEpoch) matches(swarmID string, epoch uint64, l0Hash string, dirsFP, authFP [32]byte, h uint64) bool {
	return ce != nil && ce.swarmID == swarmID && ce.epoch == epoch && ce.l0Hash == l0Hash &&
		ce.dirsFingerprint == dirsFP && ce.authFingerprint == authFP &&
		(ce.maxExpiredHeight == 0 || h > ce.maxExpiredHeight) && (ce.nextExpiryHeight == 0 || h <= ce.nextExpiryHeight)
}

type SteeringComposer struct {
	mu      sync.Mutex
	bySwarm map[string]*cachedSteerEpoch
}

func NewSteeringComposer() *SteeringComposer {
	return &SteeringComposer{bySwarm: make(map[string]*cachedSteerEpoch)}
}

type sha256FieldWriter struct {
	h   hash.Hash
	buf [8]byte
}

func (w *sha256FieldWriter) u64(v uint64) {
	binary.LittleEndian.PutUint64(w.buf[:], v)
	w.h.Write(w.buf[:])
}
func (w *sha256FieldWriter) bytes(b []byte) { w.u64(uint64(len(b))); w.h.Write(b) }
func (w *sha256FieldWriter) str(s string)   { w.u64(uint64(len(s))); w.h.Write([]byte(s)) }

func fingerprintSteerDirectives(dirs []PersistedSteerDirective, currentHeight uint64) (fp [32]byte, maxExpired, nextExpiry uint64) {
	if len(dirs) == 0 {
		return fp, 0, 0
	}
	w := &sha256FieldWriter{h: sha256.New()}
	w.u64(uint64(len(dirs)))
	for _, entry := range dirs {
		d := entry.Signed.Directive
		if exp := d.ExpiresHeight; exp > 0 {
			if exp < currentHeight {
				maxExpired = max(maxExpired, exp)
			} else if nextExpiry == 0 || exp < nextExpiry {
				nextExpiry = exp
			}
		}
		for _, s := range []string{d.DirectiveID, string(d.Op), d.PayloadSHA256, d.Reason, d.RatificationProtocolID, d.Issuer, entry.Content} {
			w.str(s)
		}
		for _, v := range []uint64{d.Epoch, uint64(d.Layer), uint64(d.Selector.MinFailStreak), uint64(d.Priority), uint64(d.TTLTurns), d.ExpiresHeight} {
			w.u64(v)
		}
		for _, xs := range [][]string{d.Selector.Roles, d.Selector.MicroRoles, d.Selector.Subsystems, d.Selector.ModelFamilies, d.Selector.Tags, d.Selector.AgentIDs} {
			w.u64(uint64(len(xs)))
			for _, s := range xs {
				w.str(s)
			}
		}
		w.u64(uint64(len(d.Selector.Shards)))
		for _, sh := range d.Selector.Shards {
			w.u64(uint64(sh))
		}
		w.bytes(entry.Signed.Signature)
	}
	copy(fp[:], w.h.Sum(nil))
	return fp, maxExpired, nextExpiry
}

func (c *SteeringComposer) Compose(facts SteeringFacts, l0Text, l0Hash string, profile nex.AgentProfile) (effHash string, layers []ComposedSteerLayer, rendered string) {
	if facts.SwarmID == "" {
		return "", nil, ""
	}
	curH, epoch := facts.Height, facts.Epoch
	dirsFP, maxExpH, nextExpH := fingerprintSteerDirectives(facts.Directives, curH)
	authFP := facts.AuthorityFingerprint
	profKey := strings.Join(append([]string{
		profile.AgentID, profile.Role, profile.MicroRole, profile.Subsystem, profile.ModelFamily,
		fmt.Sprintf("%d", profile.Shard), fmt.Sprintf("%d", profile.FailStreak),
	}, profile.Tags...), "\x00")

	var verified []nex.SteerDirective
	var contentByKey map[string]string
	var haveVerified bool
	c.mu.Lock()
	if ce := c.bySwarm[facts.SwarmID]; ce.matches(facts.SwarmID, epoch, l0Hash, dirsFP, authFP, curH) {
		if stack, ok := ce.memberStacks[profKey]; ok {
			c.mu.Unlock()
			return stack.effHash, slices.Clone(stack.layers), stack.rendered
		}
		verified, contentByKey, haveVerified = ce.verified, ce.contentByKey, true
	}
	c.mu.Unlock()

	if !haveVerified {
		verified = make([]nex.SteerDirective, 0, len(facts.Directives))
		contentByKey = make(map[string]string, len(facts.Directives))
		VerifySteerDirectives(facts.Directives, facts.Authorities, curH, func(entry PersistedSteerDirective, err error) {
			if err != nil {
				return
			}
			// Verified cache entries must own the selector slices: a caller may
			// reuse its facts after Compose returns without changing cached policy.
			d := model.ClonePersistedSteerDirectives([]PersistedSteerDirective{entry})[0].Signed.Directive
			verified = append(verified, d)
			if d.Op != nex.SteerRevoke {
				contentByKey[d.DirectiveID+"|"+d.PayloadSHA256] = entry.Content
			}
		})
	}

	rawLayers, effHash := nex.ComposeContextStack(l0Hash, verified, profile)
	out := make([]ComposedSteerLayer, 0, len(rawLayers))
	var b strings.Builder
	if len(rawLayers) > 0 {
		fmt.Fprintf(&b, "[Nectere Steering Context L0=%.12s eff=%.12s]\n", l0Hash, effHash)
	}
	for _, cl := range rawLayers {
		content := contentByKey[cl.DirectiveID+"|"+cl.PayloadSHA256]
		out = append(out, ComposedSteerLayer{Layer: cl.Layer, DirectiveID: cl.DirectiveID, PayloadSHA256: cl.PayloadSHA256, Priority: cl.Priority, Content: content})
		fmt.Fprintf(&b, "- [L%d pri=%d id=%s] %s\n", cl.Layer, cl.Priority, cl.DirectiveID, content)
	}
	rendered = strings.TrimRight(b.String(), "\n")

	c.mu.Lock()
	if len(c.bySwarm) >= maxCachedSteerSwarms {
		clear(c.bySwarm)
	}
	ce := c.bySwarm[facts.SwarmID]
	if !ce.matches(facts.SwarmID, epoch, l0Hash, dirsFP, authFP, curH) {
		ce = &cachedSteerEpoch{
			swarmID: facts.SwarmID, epoch: epoch, l0Hash: l0Hash, dirsFingerprint: dirsFP, authFingerprint: authFP,
			maxExpiredHeight: maxExpH, nextExpiryHeight: nextExpH, verified: verified, contentByKey: contentByKey,
			memberStacks: make(map[string]cachedSteerStack, 8),
		}
		c.bySwarm[facts.SwarmID] = ce
	}
	if len(ce.memberStacks) >= 128 {
		clear(ce.memberStacks)
	}
	ce.memberStacks[profKey] = cachedSteerStack{effHash: effHash, layers: slices.Clone(out), rendered: rendered}
	c.mu.Unlock()
	return effHash, out, rendered
}
func FingerprintFields(fields ...string) (out [32]byte) {
	w := &sha256FieldWriter{h: sha256.New()}
	for _, f := range fields {
		w.str(f)
	}
	copy(out[:], w.h.Sum(nil))
	return
}
