package memrouting

import (
	"encoding/hex"
	"errors"
	"io/fs"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/memrouting/internal/rules"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DefaultArchiveThreshold requires 8 consecutive corroborated replies to archive a partner.
	DefaultArchiveThreshold = 8
	// DefaultRecallOpenThreshold is the minimum likelihood ratio to reopen an archived partner.
	DefaultRecallOpenThreshold = 8.0
	// DefaultRecallCloseThreshold vetoes a reopened partner when evidence falls below 4.0.
	DefaultRecallCloseThreshold = 4.0

	// Linked (0.70) vs independent (0.40) likelihood multipliers matching memoria/recall.
	partnerMatchFactor = 0.70 / 0.40
	partnerMissFactor  = 0.30 / 0.60
)

// PartnerPeer describes authoritative Comlink mesh metadata for one remote host.
// Zero transcripts, prompts, or call payloads appear here.
type PartnerPeer struct {
	PeerID          string
	HostKind        string
	Online          bool
	HelloVerified   bool
	AuthQuarantined bool
	FreeSlots       int
	NodeLabels      map[string]string
}

// PartnerHint carries bounded advisory recall metadata and disagreement counts.
type PartnerHint struct {
	PeerID     string
	Room       string
	VersionPin string
	Agreement  Counts
}

// PartnerDecision reports an advisory multi-host mesh partner choice or recall decision.
type PartnerDecision struct {
	Domain            string
	PeerID            string
	Action            string
	Archived          bool
	Reopened          bool
	Vetoed            bool
	Abstained         bool
	OverriddenByGuard bool
	GuardReason       string
	Reason            string
	Evidence          float64
	Credit            int
}

type partnerState struct {
	wins       int64
	losses     int64
	slowStreak int
	credit     int
	archived   bool
	reopened   bool
	vetoed     bool
	evidence   float64
}

// PartnerTracker learns multi-host Comlink partner reliability and handles
// archived-partner recall reopening with continuous contradiction veto.
type PartnerTracker struct {
	mu               sync.RWMutex
	archiveThreshold int
	openThreshold    float64
	closeThreshold   float64
	peers            map[string]map[string]*partnerState
	count            int
}

// NewPartnerTracker creates a bounded PartnerTracker with default thresholds.
func NewPartnerTracker() *PartnerTracker {
	return &PartnerTracker{
		archiveThreshold: DefaultArchiveThreshold,
		openThreshold:    DefaultRecallOpenThreshold,
		closeThreshold:   DefaultRecallCloseThreshold,
		peers:            make(map[string]map[string]*partnerState),
	}
}

// LoadPartners restores partner states from validated snapshot records.
func (pt *PartnerTracker) LoadPartners(recs []PartnerRecord) error {
	if len(recs) > MaxSnapshotPartners {
		return errors.New("memrouting: partner record count exceeds bound")
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	pt.peers = make(map[string]map[string]*partnerState)
	pt.count = 0
	for _, r := range recs {
		if !ValidToken(r.Domain) || !ValidToken(r.PeerID) || r.Credit < 0 || r.Credit > 8 || r.EvidenceMilli < 1000 {
			return errors.New("memrouting: invalid partner record")
		}
		m := pt.peers[r.Domain]
		if m == nil {
			m = make(map[string]*partnerState)
			pt.peers[r.Domain] = m
		}
		if m[r.PeerID] != nil {
			return errors.New("memrouting: duplicate partner record")
		}
		m[r.PeerID] = &partnerState{
			wins:       r.Wins,
			losses:     r.Losses,
			slowStreak: r.SlowStreak,
			credit:     r.Credit,
			archived:   r.Archived,
			vetoed:     r.Vetoed,
			evidence:   float64(r.EvidenceMilli) / 1000.0,
		}
		pt.count++
	}
	return nil
}

// ExportPartners returns a sorted defensive copy of all partner records.
func (pt *PartnerTracker) ExportPartners() []PartnerRecord {
	pt.mu.RLock()
	defer pt.mu.RUnlock()
	out := make([]PartnerRecord, 0, pt.count)
	for dom, m := range pt.peers {
		for peer, st := range m {
			out = append(out, PartnerRecord{
				Domain:        dom,
				PeerID:        peer,
				Wins:          st.wins,
				Losses:        st.losses,
				SlowStreak:    st.slowStreak,
				Credit:        st.credit,
				Archived:      st.archived,
				Vetoed:        st.vetoed,
				EvidenceMilli: max(1000, int64(math.Round(st.evidence*1000))),
			})
		}
	}
	slices.SortFunc(out, func(a, b PartnerRecord) int {
		if a.Domain != b.Domain {
			return strings.Compare(a.Domain, b.Domain)
		}
		return strings.Compare(a.PeerID, b.PeerID)
	})
	return out
}

func (pt *PartnerTracker) getOrCreateLocked(domain, peerID string) (*partnerState, error) {
	m := pt.peers[domain]
	if m == nil {
		if pt.count >= MaxSnapshotPartners {
			return nil, errors.New("memrouting: partner tracker limit reached")
		}
		m = make(map[string]*partnerState)
		pt.peers[domain] = m
	}
	st := m[peerID]
	if st == nil {
		if pt.count >= MaxSnapshotPartners {
			return nil, errors.New("memrouting: partner tracker limit reached")
		}
		st = &partnerState{evidence: 1.0}
		m[peerID] = st
		pt.count++
	}
	return st, nil
}

// ObservePartner records one independently verified peer corroboration or miss.
// Consecutive corroborations archive the partner; contradicting evidence vetoes
// reopened recall links when evidence drops below closeThreshold.
func (pt *PartnerTracker) ObservePartner(domain, peerID string, corroborated bool) error {
	if !ValidToken(domain) || !ValidToken(peerID) {
		return errors.New("memrouting: invalid partner domain or peer_id")
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	st, err := pt.getOrCreateLocked(domain, peerID)
	if err != nil {
		return err
	}
	nextCredit, err := rules.RevisePartnerCredit(uint64(st.credit), corroborated)
	if err != nil {
		return err
	}
	st.credit = int(nextCredit)
	maxEv := 4.0 * pt.openThreshold
	if corroborated {
		st.wins++
		st.slowStreak++
		if st.slowStreak >= pt.archiveThreshold {
			st.archived = true
			st.vetoed = false
		}
		st.evidence = min(maxEv, max(1.0, st.evidence*partnerMatchFactor))
		if st.archived && st.vetoed && st.evidence >= pt.openThreshold {
			st.vetoed = false
		}
	} else {
		st.losses++
		st.slowStreak = 0
		st.evidence = max(1.0, st.evidence*partnerMissFactor)
		if st.evidence < pt.closeThreshold {
			if st.reopened {
				st.reopened = false
				st.vetoed = true
			}
			if st.credit == 0 && st.archived {
				st.vetoed = true
			}
		}
	}
	return nil
}

// MatchesNodeSelector checks whether candidate labels satisfy all required selector pairs.
func MatchesNodeSelector(labels, selector map[string]string) bool {
	if len(selector) == 0 {
		return true
	}
	if len(labels) == 0 {
		return false
	}
	for k, want := range selector {
		if got, ok := labels[k]; !ok || got != want {
			return false
		}
	}
	return true
}

func peerEligible(peer PartnerPeer, selector map[string]string) (bool, string) {
	if !ValidToken(peer.PeerID) {
		return false, "invalid_peer_id"
	}
	if !MatchesNodeSelector(peer.NodeLabels, selector) {
		return false, "node_selector"
	}
	if !peer.Online || !peer.HelloVerified || peer.AuthQuarantined || peer.FreeSlots <= 0 {
		return false, "comlink_peer_ineligible"
	}
	return true, ""
}

// ReopenRecallTrial checks whether an archived former Comlink partner can reopen
// a recall trial without violating authoritative node_selector or peer health gates.
func (pt *PartnerTracker) ReopenRecallTrial(domain, peerID string, peer PartnerPeer, selector map[string]string) (PartnerDecision, error) {
	if !ValidToken(domain) || !ValidToken(peerID) || peer.PeerID != peerID {
		return PartnerDecision{Domain: domain, Abstained: true, Reason: "invalid_args"}, errors.New("memrouting: invalid partner reopen request")
	}
	if ok, guard := peerEligible(peer, selector); !ok {
		return PartnerDecision{
			Domain:            domain,
			PeerID:            peerID,
			Action:            "abstain",
			Abstained:         true,
			OverriddenByGuard: true,
			GuardReason:       guard,
			Reason:            "blocked by authoritative Comlink/node_selector gate",
		}, nil
	}

	pt.mu.Lock()
	defer pt.mu.Unlock()
	var st *partnerState
	if m := pt.peers[domain]; m != nil {
		st = m[peerID]
	}
	if st == nil || !st.archived {
		return PartnerDecision{
			Domain:    domain,
			PeerID:    peerID,
			Action:    "abstain",
			Abstained: true,
			Reason:    "partner_not_archived",
		}, nil
	}
	if st.vetoed || st.evidence < pt.openThreshold {
		return PartnerDecision{
			Domain:    domain,
			PeerID:    peerID,
			Action:    "abstain",
			Archived:  st.archived,
			Vetoed:    st.vetoed,
			Abstained: true,
			Evidence:  st.evidence,
			Credit:    st.credit,
			Reason:    "recall_vetoed_or_insufficient_evidence",
		}, nil
	}
	st.reopened = true
	return PartnerDecision{
		Domain:   domain,
		PeerID:   peerID,
		Action:   "recall",
		Archived: true,
		Reopened: true,
		Evidence: st.evidence,
		Credit:   st.credit,
		Reason:   "archived_partner_reopened",
	}, nil
}

// SelectPartner chooses the best eligible multi-host Comlink peer for domain using
// Fari partner_action while refusing offline, unverified, quarantined, or
// node_selector-mismatched peers.
func (pt *PartnerTracker) SelectPartner(domain string, peers []PartnerPeer, incumbent string, selector map[string]string) PartnerDecision {
	if !ValidToken(domain) || len(peers) == 0 {
		return PartnerDecision{Domain: domain, Action: "abstain", Abstained: true, Reason: "no_peers"}
	}
	pt.mu.RLock()
	defer pt.mu.RUnlock()

	var best PartnerDecision
	bestScore := -1.0
	hasBest := false
	guardedCount := 0
	lastGuard := ""

	sortedPeers := slices.Clone(peers)
	slices.SortFunc(sortedPeers, func(a, b PartnerPeer) int {
		return strings.Compare(a.PeerID, b.PeerID)
	})

	for _, peer := range sortedPeers {
		eligible, guard := peerEligible(peer, selector)
		if !eligible {
			guardedCount++
			lastGuard = guard
			continue
		}
		var st partnerState
		st.evidence = 1.0
		if m := pt.peers[domain]; m != nil {
			if rec := m[peer.PeerID]; rec != nil {
				st = *rec
			}
		}
		reopenReady := st.archived && !st.vetoed && st.evidence >= pt.openThreshold
		act, err := rules.SelectPartner(true, uint64(st.credit), st.archived, reopenReady, st.vetoed)
		if err != nil || act == rules.PartnerActionAbstain {
			continue
		}
		actName := "explore"
		switch act {
		case rules.PartnerActionKeep:
			actName = "keep"
		case rules.PartnerActionRecall:
			actName = "recall"
		}
		score := float64(st.credit)*100 + st.evidence
		if peer.PeerID == incumbent && act == rules.PartnerActionKeep {
			score += 25
		}
		if !hasBest || score > bestScore {
			hasBest = true
			bestScore = score
			best = PartnerDecision{
				Domain:   domain,
				PeerID:   peer.PeerID,
				Action:   actName,
				Archived: st.archived,
				Reopened: st.reopened || act == rules.PartnerActionRecall,
				Vetoed:   st.vetoed,
				Evidence: st.evidence,
				Credit:   st.credit,
				Reason:   "advisory_partner_" + actName,
			}
		}
	}

	if !hasBest {
		return PartnerDecision{
			Domain:            domain,
			Action:            "abstain",
			Abstained:         true,
			OverriddenByGuard: guardedCount > 0,
			GuardReason:       lastGuard,
			Reason:            "no_eligible_partner",
		}
	}
	return best
}

// RecallWithBank verifies a pinned tell-abc-v1 snapshot in root and applies
// Fari consult_partner without allowing a peer to inject outside choices.
func RecallWithBank(root fs.FS, selfID string, shortlist []string, hint PartnerHint, rec string) (string, error) {
	if len(shortlist) == 0 || shortlist[0] == "" {
		return "", errors.New("memrouting: empty shortlist")
	}
	own := shortlist[0]
	if _, err := OpenTellSnapshot(root, hint.Room, hint.VersionPin); err != nil {
		return own, err
	}
	if !ValidToken(selfID) || !ValidToken(hint.PeerID) || !hint.Agreement.valid() || rec == "" {
		return own, nil
	}
	ok, err := rules.ConsultPartner(selfID == hint.PeerID, uint64(hint.Agreement.Hits), 2*uint64(hint.Agreement.Misses))
	if err != nil || !ok {
		return own, err
	}
	if slices.Contains(shortlist, rec) {
		return rec, nil
	}
	return own, nil
}

// SignPartnerHint encodes bounded PartnerHint metadata (room, 64-hex pin, and
// disagreement counts; zero transcripts) into nonzero uint16 Fari tokens and
// signs a single fari/stream/v1 frame.
func SignPartnerHint(stream *fari.Stream, signer nex.Identity, hint PartnerHint) ([]byte, error) {
	if stream == nil || !roomNameRe.MatchString(hint.Room) || !digestRe.MatchString(hint.VersionPin) || !hint.Agreement.valid() {
		return nil, errors.New("memrouting: invalid partner hint")
	}
	pinBytes, err := hex.DecodeString(hint.VersionPin)
	if err != nil || len(pinBytes) != 32 {
		return nil, errors.New("memrouting: invalid partner hint pin")
	}
	pub, err := signer.Public()
	if err != nil {
		return nil, err
	}
	tokens := make([]uint16, 0, 1+len(hint.Room)+32+8)
	tokens = append(tokens, uint16(len(hint.Room)))
	for i := 0; i < len(hint.Room); i++ {
		tokens = append(tokens, uint16(hint.Room[i])+1)
	}
	for _, b := range pinBytes {
		tokens = append(tokens, uint16(b)+1)
	}
	encodeU64 := func(v uint64) {
		var limbs [4]uint16
		for i := 3; i >= 0; i-- {
			limbs[i] = uint16(v%1001) + 1
			v /= 1001
		}
		tokens = append(tokens, limbs[:]...)
	}
	encodeU64(uint64(hint.Agreement.Hits))
	encodeU64(uint64(hint.Agreement.Misses))
	if len(tokens) > fari.MaxTokensV1 {
		return nil, errors.New("memrouting: partner hint exceeds Fari frame limit")
	}
	pkt, _, err := stream.SignAs(pub.ID(), signer, "say", tokens, "")
	return pkt, err
}

// OpenPartnerHint verifies a signed fari/stream/v1 partner-hint frame and decodes
// its room, pinned SHA-256 digest, and agreement counts.
func OpenPartnerHint(stream *fari.Stream, senderID string, packet []byte) (PartnerHint, error) {
	if stream == nil || senderID == "" || len(packet) == 0 {
		return PartnerHint{}, errors.New("memrouting: invalid partner hint frame input")
	}
	f, err := stream.Open(senderID, packet)
	if err != nil {
		return PartnerHint{}, err
	}
	if len(f.Tokens) < 1+32+8 {
		return PartnerHint{}, errors.New("memrouting: truncated partner hint tokens")
	}
	roomLen := int(f.Tokens[0])
	if roomLen < 1 || roomLen > 63 || len(f.Tokens) != 1+roomLen+32+8 {
		return PartnerHint{}, errors.New("memrouting: invalid partner hint length")
	}
	roomBytes := make([]byte, roomLen)
	pos := 1
	for i := 0; i < roomLen; i++ {
		v := int(f.Tokens[pos+i]) - 1
		if v < 0 || v > 127 {
			return PartnerHint{}, errors.New("memrouting: invalid room byte in partner hint")
		}
		roomBytes[i] = byte(v)
	}
	pos += roomLen
	room := string(roomBytes)
	if !roomNameRe.MatchString(room) {
		return PartnerHint{}, errors.New("memrouting: invalid room in partner hint")
	}
	pinBytes := make([]byte, 32)
	for i := 0; i < 32; i++ {
		v := int(f.Tokens[pos+i]) - 1
		if v < 0 || v > 255 {
			return PartnerHint{}, errors.New("memrouting: invalid pin byte in partner hint")
		}
		pinBytes[i] = byte(v)
	}
	pos += 32
	decodeU64 := func(limbs []uint16) (uint64, error) {
		var out uint64
		for _, tok := range limbs {
			if tok < 1 || tok > 1001 {
				return 0, errors.New("memrouting: invalid counter limb")
			}
			out = out*1001 + uint64(tok-1)
		}
		return out, nil
	}
	hits, err := decodeU64(f.Tokens[pos : pos+4])
	if err != nil {
		return PartnerHint{}, err
	}
	misses, err := decodeU64(f.Tokens[pos+4 : pos+8])
	if err != nil {
		return PartnerHint{}, err
	}
	c := Counts{Hits: int(hits), Misses: int(misses)}
	if uint64(c.Hits) != hits || uint64(c.Misses) != misses || !c.valid() {
		return PartnerHint{}, errors.New("memrouting: partner hint counts out of range")
	}
	return PartnerHint{
		PeerID:     senderID,
		Room:       room,
		VersionPin: hex.EncodeToString(pinBytes),
		Agreement:  c,
	}, nil
}
