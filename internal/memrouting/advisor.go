package memrouting

import (
	"errors"
	"io/fs"

	"github.com/WillBeebe/nectere/v2/internal/memrouting/internal/rules"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

// Advisor coordinates strictly advisory Memoria domain routing, shift detection,
// risk-directed curiosity probing, modeltaper bridging, and Comlink partner recall.
type Advisor struct {
	Domains  *DomainTracker
	Probes   *ProbeScheduler
	Partners *PartnerTracker
	Catalog  *modeltaper.Catalog

	pinned     bool
	pinErr     error
	room       string
	versionPin string
}

// NewAdvisor constructs an in-memory live Advisor with an optional read-only
// modeltaper.Catalog (defaults to modeltaper.Active() when nil).
func NewAdvisor(cat *modeltaper.Catalog, probeCfg ProbeConfig) (*Advisor, error) {
	if cat == nil {
		cat = modeltaper.Active()
	}
	ps, err := NewProbeScheduler(probeCfg)
	if err != nil {
		return nil, err
	}
	return &Advisor{
		Domains:  NewDomainTracker(),
		Probes:   ps,
		Partners: NewPartnerTracker(),
		Catalog:  cat,
		pinned:   true,
	}, nil
}

// OpenPinnedAdvisor loads and cryptographically verifies a SHA-256 pinned
// memrouting snapshot. On tamper, missing file, or corrupt payload, it returns
// both a fail-safe abstaining Advisor (IsPinned() == false) and the error.
func OpenPinnedAdvisor(root fs.FS, room, versionPin string, cat *modeltaper.Catalog, probeCfg ProbeConfig) (*Advisor, error) {
	adv, err := NewAdvisor(cat, probeCfg)
	if err != nil {
		return &Advisor{pinned: false, pinErr: err}, err
	}
	snap, err := OpenSnapshot(root, room, versionPin)
	if err != nil {
		adv.pinned = false
		adv.pinErr = err
		adv.room = room
		adv.versionPin = versionPin
		return adv, err
	}
	if err := adv.Domains.LoadRecords(snap.Records); err != nil {
		adv.pinned = false
		adv.pinErr = err
		return adv, err
	}
	if err := adv.Partners.LoadPartners(snap.Partners); err != nil {
		adv.pinned = false
		adv.pinErr = err
		return adv, err
	}
	adv.pinned = true
	adv.room = room
	adv.versionPin = versionPin
	return adv, nil
}

// IsPinned reports whether the Advisor holds verified live or SHA-256 pinned state.
func (a *Advisor) IsPinned() bool { return a != nil && a.pinned && a.pinErr == nil }

// VersionPin returns the verified 64-hex snapshot pin, or "" for an in-memory session.
func (a *Advisor) VersionPin() string {
	if a == nil {
		return ""
	}
	return a.versionPin
}

// PinError returns any snapshot pin or tamper verification failure.
func (a *Advisor) PinError() error {
	if a == nil {
		return errors.New("memrouting: nil advisor")
	}
	return a.pinErr
}

// SuggestDomain returns an advisory domain choice plus read-only modeltaper advice,
// abstaining safely whenever the Advisor is unpinned, tampered, cold, or tied.
func (a *Advisor) SuggestDomain(domain string, candidates []string, incumbent string, st modeltaper.State) (Choice, modeltaper.Advice, error) {
	if a == nil {
		return Choice{Domain: domain, Abstained: true, Reason: "nil_advisor"}, modeltaper.Advice{State: st}, errors.New("memrouting: nil advisor")
	}
	ok, _ := rules.AdviseOk(a.IsPinned(), false, a.pinErr != nil, true)
	if !ok {
		return Choice{Domain: domain, Abstained: true, Reason: "unpinned_or_tampered_snapshot"}, modeltaper.Advice{State: st, Reason: "advisory state unavailable"}, a.pinErr
	}
	width := RecentWindowWidth
	margin := 0
	if incumbent != "" {
		margin = 3
	}
	ch, err := a.Domains.Choose(domain, candidates, width, incumbent, margin)
	if err != nil || ch.Abstained || ch.Source == "" {
		var adv modeltaper.Advice
		if incumbent != "" && a.Catalog != nil {
			adv = a.Catalog.Evaluate(incumbent, st)
		} else {
			adv = modeltaper.Advice{State: st, Reason: "abstained"}
		}
		return ch, adv, err
	}
	var adv modeltaper.Advice
	if a.Catalog != nil {
		adv = a.Catalog.Evaluate(ch.Source, st)
	} else {
		adv = modeltaper.Advice{Model: ch.Source, State: st, Reason: "taper catalog unavailable"}
	}
	return ch, adv, nil
}

// OpenProbeRound delegates to the bounded curiosity/budget/renewal ProbeScheduler.
func (a *Advisor) OpenProbeRound() (ProbeRound, error) {
	if a == nil || !a.IsPinned() || a.Probes == nil {
		return ProbeRound{}, errors.New("memrouting: unavailable or unpinned probe scheduler")
	}
	return a.Probes.OpenProbeRound()
}

// ResolveProbe commits verified boolean outcomes for round.
func (a *Advisor) ResolveProbe(round ProbeRound, hits map[string]bool) error {
	if a == nil || !a.IsPinned() || a.Probes == nil {
		return errors.New("memrouting: unavailable or unpinned probe scheduler")
	}
	return a.Probes.ResolveProbe(round, hits)
}

// SealSnapshot persists the Advisor's current domain and partner counts into an
// immutable SHA-256 content-addressed snapshot under dir/room.
func (a *Advisor) SealSnapshot(dir, room, expectedPrev string, epoch uint64) (string, error) {
	if a == nil || !a.IsPinned() {
		return "", errors.New("memrouting: cannot seal unpinned or tampered advisor")
	}
	return SealSnapshot(dir, room, expectedPrev, epoch, a.Domains.ExportRecords(), a.Partners.ExportPartners())
}
