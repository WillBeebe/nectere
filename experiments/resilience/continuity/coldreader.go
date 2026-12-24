package continuity

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ColdReaderSource selects the backing source for a brand-new post-replacement ColdReader.
type ColdReaderSource uint8

const (
	// ColdSourceLiveCoordinator binds a fresh bridge.Host + fari.Session to the active Memoria coordinator.
	ColdSourceLiveCoordinator ColdReaderSource = 1
	// ColdSourceLiveReplica binds a fresh bridge.Host + fari.Session to a surviving active replica.
	ColdSourceLiveReplica ColdReaderSource = 2
	// ColdSourceArchiveReplay opens a Mode-3 offline bridge.Host.OpenMemoriaReplay over a signed Archive.
	ColdSourceArchiveReplay ColdReaderSource = 3
)

// ColdReaderConfig configures creation of a brand-new cold reader with zero cached state.
type ColdReaderConfig struct {
	ReaderID       string
	Source         ColdReaderSource
	ReplicaID      string
	AllowedRooms   []string
	ArchiveQueries []memread.Query
}

// ColdReader is a freshly instantiated, uncached reader created after generational
// replacement (or rollback) to prove committed non-withdrawn fact retention
// and permanent retraction of withdrawn facts.
type ColdReader struct {
	id             string
	source         ColdReaderSource
	observedGen    uint64
	observedEpoch  uint64
	observedDigest string
	observedLogSeq uint64
	rooms          []string
	activeIDs      []string
	withdrawnIDs   []string
	hasFacts       bool

	host     *bridge.Host
	run      *bridge.MemoriaRun
	reader   *bridge.MemoriaReader
	epA      *fari.StreamEndpoint
	epB      *fari.StreamEndpoint
	cancel   context.CancelFunc
	peerDone chan error

	closeOnce sync.Once
}

// ID returns the cold reader's principal ID.
func (r *ColdReader) ID() string { return r.id }

// ObservedGeneration returns the cluster generation observed at cold-reader creation.
func (r *ColdReader) ObservedGeneration() uint64 { return r.observedGen }

// ObservedEpoch returns the ownership epoch observed at cold-reader creation.
func (r *ColdReader) ObservedEpoch() uint64 { return r.observedEpoch }

// ObservedLogSeq returns the commit log sequence observed at cold-reader creation.
func (r *ColdReader) ObservedLogSeq() uint64 { return r.observedLogSeq }

// ObservedStateDigest returns the SHA-256 state digest observed at creation.
func (r *ColdReader) ObservedStateDigest() string { return r.observedDigest }

// Rooms returns the active non-withdrawn rooms granted to this cold reader.
func (r *ColdReader) Rooms() []string { return slices.Clone(r.rooms) }

// ActiveFactIDs returns sorted non-withdrawn fact IDs visible to this cold reader.
func (r *ColdReader) ActiveFactIDs() []string { return slices.Clone(r.activeIDs) }

// WithdrawnFactIDs returns sorted permanently withdrawn fact IDs recorded in tombstones.
func (r *ColdReader) WithdrawnFactIDs() []string { return slices.Clone(r.withdrawnIDs) }

// Host returns the fresh bridge.Host constructed for this cold reader.
func (r *ColdReader) Host() *bridge.Host { return r.host }

// Recall executes a bounded Memoria recall through the cold reader's fresh
// bridge.MemoriaReader and verifies receipts and model pins.
func (r *ColdReader) Recall(ctx context.Context, q memread.Query) (bridge.RecallResponse, error) {
	if r == nil {
		return bridge.RecallResponse{}, bridge.ErrDenied
	}
	if !r.hasFacts || r.reader == nil {
		return bridge.RecallResponse{}, ErrNoActiveFacts
	}
	return r.reader.Recall(ctx, q)
}

// Close tears down the cold reader's bridge run and Fari transport.
func (r *ColdReader) Close() error {
	var err error
	r.closeOnce.Do(func() {
		if r.run != nil {
			_ = r.run.Close()
		}
		if r.cancel != nil {
			r.cancel()
		}
		if r.epA != nil {
			_ = r.epA.Close()
		}
		if r.epB != nil {
			_ = r.epB.Close()
		}
		if r.peerDone != nil {
			<-r.peerDone
		}
	})
	return err
}

func (c *Cluster) newColdReader(ctx context.Context, cfg ColdReaderConfig) (*ColdReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClusterClosed
	}
	c.coldSeq++
	readerID := strings.TrimSpace(cfg.ReaderID)
	if readerID == "" {
		readerID = fmt.Sprintf("cold-reader-%d", c.coldSeq)
	}
	source := cfg.Source
	if source == 0 {
		source = ColdSourceLiveCoordinator
	}
	curGen := c.currentGen
	curEpoch := c.currentEpoch
	mc := c.activeMC
	var rep *ReplicaHandle
	if source == ColdSourceLiveReplica || (source == ColdSourceArchiveReplay && cfg.ReplicaID != "") {
		var err error
		rep, err = c.selectReplicaLocked(cfg.ReplicaID)
		if err != nil {
			c.mu.Unlock()
			return nil, err
		}
	}
	c.mu.Unlock()

	var snap StoreSnapshot
	var signer nex.Identity
	switch source {
	case ColdSourceLiveCoordinator:
		if mc == nil || mc.State() == StateRetired {
			return nil, ErrStaleOwner
		}
		snap = c.store.Snapshot()
		signer = mc.identity
	case ColdSourceLiveReplica:
		if rep == nil || rep.State() == StateRetired {
			return nil, ErrStaleOwner
		}
		snap = rep.Snapshot()
		signer = rep.identity
	case ColdSourceArchiveReplay:
		if rep != nil {
			if rep.State() == StateRetired {
				return nil, ErrStaleOwner
			}
			snap = rep.Snapshot()
			signer = rep.identity
		} else {
			if mc == nil || mc.State() == StateRetired {
				return nil, ErrStaleOwner
			}
			snap = c.store.Snapshot()
			signer = mc.identity
		}
	default:
		return nil, fmt.Errorf("%w: unknown cold reader source %d", ErrInvalidConfig, source)
	}

	activeIDs := make([]string, 0, len(snap.Active))
	for _, f := range snap.Active {
		activeIDs = append(activeIDs, f.ID)
	}
	slices.Sort(activeIDs)

	withdrawnIDs := make([]string, 0, len(snap.Withdrawn))
	for _, w := range snap.Withdrawn {
		withdrawnIDs = append(withdrawnIDs, w.FactID)
	}
	slices.Sort(withdrawnIDs)

	grant, hasGrant := BuildGrantFromSnapshot(c.scope, maxU64(snap.LogSeq, 1), snap)
	cr := &ColdReader{
		id:             readerID,
		source:         source,
		observedGen:    curGen,
		observedEpoch:  curEpoch,
		observedDigest: snap.StateDigest,
		observedLogSeq: snap.LogSeq,
		activeIDs:      activeIDs,
		withdrawnIDs:   withdrawnIDs,
		hasFacts:       hasGrant,
	}
	if !hasGrant {
		return cr, nil
	}

	availableRooms := make([]string, 0, len(grant.Rooms))
	for _, rm := range grant.Rooms {
		availableRooms = append(availableRooms, rm.Name)
	}
	slices.Sort(availableRooms)

	grantRooms := availableRooms
	if len(cfg.AllowedRooms) > 0 {
		filtered := make([]string, 0, len(cfg.AllowedRooms))
		for _, rm := range cfg.AllowedRooms {
			if slices.Contains(availableRooms, rm) && !slices.Contains(filtered, rm) {
				filtered = append(filtered, rm)
			}
		}
		slices.Sort(filtered)
		if len(filtered) == 0 {
			cr.hasFacts = false
			return cr, nil
		}
		grantRooms = filtered
	}

	host, err := bridge.NewHost("cold-host-"+readerID, c.clock, nil)
	if err != nil {
		return nil, err
	}
	mCfg := c.modelCfg(curGen)
	pin := mCfg.pin()
	b := c.newControlBinding("cold-host-"+readerID, "cold-peer-"+readerID, fmt.Sprintf("cold-sess-%s-g%d", readerID, curGen), "cold-reader", curGen)
	grants := []bridge.MemoriaGrant{{Agent: readerID, Rooms: grantRooms}}

	if source == ColdSourceArchiveReplay {
		arch, replayAdapter, err := buildSignedArchiveForAgent(ctx, c.scope, readerID, signer, mCfg, snap, cfg.ArchiveQueries)
		if err != nil {
			return nil, err
		}
		signerPub, err := signer.Public()
		if err != nil {
			return nil, err
		}
		run, err := host.OpenMemoriaReplay(arch, signerPub, replayAdapter, grants, bridge.RunConfig{
			Scope:    c.scope,
			Binding:  b,
			ModelPin: pin,
		})
		if err != nil {
			return nil, err
		}
		mr, err := run.Reader(readerID)
		if err != nil {
			_ = run.Close()
			return nil, err
		}
		cr.host = host
		cr.run = run
		cr.reader = mr
		cr.rooms = mr.Rooms()
		return cr, nil
	}

	// Live cold reader over fresh fari.NewVirtualPair + fari.Session + bridge.MemoriaPeer.
	readerIdentity, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	readerPub, err := readerIdentity.Public()
	if err != nil {
		return nil, err
	}
	peerIdentity, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	peerPub, err := peerIdentity.Public()
	if err != nil {
		return nil, err
	}
	pair, err := c.openBoundFariPair(ctx, b, readerIdentity, readerPub, peerIdentity, peerPub, nil)
	if err != nil {
		return nil, err
	}

	peerModel, err := c.newPeerModel(mCfg)
	if err != nil {
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		return nil, err
	}
	peer, err := bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope:    c.scope,
		Grant:    grant,
		Search:   SearchSnapshot(snap),
		Model:    peerModel,
		ModelPin: pin,
	})
	if err != nil {
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		return nil, err
	}

	serveCtx, cancel := context.WithCancel(context.Background())
	peerDone := make(chan error, 1)
	go func() {
		peerDone <- peer.Serve(serveCtx, pair.peerSess)
	}()

	run, err := host.OpenMemoriaLive(pair.hostSess, grants, bridge.RunConfig{
		Scope:      c.scope,
		Binding:    b,
		ModelPin:   pin,
		GrantRooms: peer.Rooms(),
	})
	if err != nil {
		cancel()
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		<-peerDone
		return nil, err
	}
	mr, err := run.Reader(readerID)
	if err != nil {
		_ = run.Close()
		cancel()
		_ = pair.epA.Close()
		_ = pair.epB.Close()
		<-peerDone
		return nil, err
	}

	cr.host = host
	cr.run = run
	cr.reader = mr
	cr.rooms = mr.Rooms()
	cr.epA = pair.epA
	cr.epB = pair.epB
	cr.cancel = cancel
	cr.peerDone = peerDone
	return cr, nil
}

type continuityModelCfg struct {
	enabled    bool
	modelID    string
	cardDigest string
	card       *modeldir.ModelCard
	clock      Clock
	custom     modeldir.ModelInvoker
}

func (m continuityModelCfg) pin() bridge.ModelPin {
	if !m.enabled {
		return bridge.ModelPin{}
	}
	return bridge.ModelPin{
		ModelID:    m.modelID,
		CardDigest: m.cardDigest,
	}
}

func (m continuityModelCfg) peerInvoker() (modeldir.ModelInvoker, error) {
	if !m.enabled {
		return nil, nil
	}
	if m.custom != nil {
		return m.custom, nil
	}
	return newDeterministicInvoker(m)
}

func queryRoomsAllGranted(rooms []string, granted map[string]bool) bool {
	if len(rooms) == 0 {
		return false
	}
	for _, rm := range rooms {
		if !granted[rm] {
			return false
		}
	}
	return true
}

func buildSignedArchiveFromSnapshot(ctx context.Context, scope string, signer nex.Identity, mCfg continuityModelCfg, snap StoreSnapshot, queries []memread.Query) (*bridge.Archive, *modeldir.ReplayAdapter, error) {
	return buildSignedArchiveForAgent(ctx, scope, "cold-reader", signer, mCfg, snap, queries)
}

func buildSignedArchiveForAgent(ctx context.Context, scope, agent string, signer nex.Identity, mCfg continuityModelCfg, snap StoreSnapshot, queries []memread.Query) (*bridge.Archive, *modeldir.ReplayAdapter, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	grant, ok := BuildGrantFromSnapshot(scope, maxU64(snap.LogSeq, 1), snap)
	if !ok {
		return nil, nil, ErrNoActiveFacts
	}
	roomNames := make([]string, 0, len(grant.Rooms))
	grantRoomSet := make(map[string]bool, len(grant.Rooms))
	for _, rm := range grant.Rooms {
		roomNames = append(roomNames, rm.Name)
		grantRoomSet[rm.Name] = true
	}
	arch, err := bridge.NewArchive(scope, roomNames)
	if err != nil {
		return nil, nil, err
	}

	invoker, err := mCfg.peerInvoker()
	if err != nil {
		return nil, nil, err
	}
	peer, err := bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope:    scope,
		Grant:    grant,
		Search:   SearchSnapshot(snap),
		Model:    invoker,
		ModelPin: mCfg.pin(),
	})
	if err != nil {
		return nil, nil, err
	}

	callerSuppliedQueries := len(queries) > 0
	queryList := queries
	if !callerSuppliedQueries {
		queryList = make([]memread.Query, 0, len(grant.Rooms)+len(snap.Active))
		for _, rm := range grant.Rooms {
			queryList = append(queryList, memread.Query{
				Question: "all",
				Rooms:    []string{rm.Name},
				Limit:    bridge.MaxRecallLimit,
			})
		}
		for _, f := range snap.Active {
			queryList = append(queryList, memread.Query{
				Question: f.ID,
				Rooms:    []string{f.Room},
				Limit:    bridge.MaxRecallLimit,
			})
		}
	}

	var replayRecords []modeldir.ReplayRecord
	seenReq := make(map[string]bool)
	for _, q := range queryList {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if q.Flat || len(q.Rooms) == 0 {
			continue
		}
		reqDig := bridge.CanonicalRequestDigest(scope, agent, q)
		if seenReq[reqDig] {
			continue
		}
		seenReq[reqDig] = true

		resp, err := peer.HandleQuery(ctx, bridge.RecallRequest{
			Schema: bridge.WireSchemaV1,
			Scope:  scope,
			Agent:  agent,
			Query:  q,
		})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, nil, ctxErr
			}
			// Only skip out-of-grant room queries explicitly provided by callers
			// (e.g. negative assertions on permanently withdrawn rooms); all
			// other query, context, model, and pin errors must fail closed.
			if callerSuppliedQueries && errors.Is(err, bridge.ErrScopeMismatch) && !queryRoomsAllGranted(q.Rooms, grantRoomSet) {
				continue
			}
			return nil, nil, err
		}
		if err := arch.Record(agent, q, resp); err != nil {
			return nil, nil, err
		}
		if resp.ModelReply != nil {
			inv := bridge.BuildModelInvocation(scope, q, resp.Result.Hits, resp.ModelReply.ModelID)
			rec, err := modeldir.NewReplayRecord(inv, *resp.ModelReply, mCfg.cardDigest)
			if err != nil {
				return nil, nil, err
			}
			replayRecords = append(replayRecords, rec)
		}
	}

	if err := arch.Seal(signer); err != nil {
		return nil, nil, err
	}
	var replayAdapter *modeldir.ReplayAdapter
	if mCfg.enabled {
		replayAdapter, err = modeldir.NewReplayAdapterWithCardDigest(mCfg.cardDigest, replayRecords...)
		if err != nil {
			return nil, nil, err
		}
	}
	return arch, replayAdapter, nil
}
