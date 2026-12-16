//go:build !google3

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nectere/internal/scriptum"
	"github.com/WillBeebe/nectere/internal/scriptum/link"
	"github.com/WillBeebe/nectere/internal/scriptum/ring"
	"github.com/WillBeebe/nectere/internal/scriptum/ringtest"
	"github.com/WillBeebe/nexum/v3/nex"
)

type worker struct {
	setup
	config
	identity nex.Identity
	keys     []nex.Identity
	claim    *ringtest.Claim
	draft    *scriptum.RingDraft
	node     *scriptum.RingNode
	rpc      *link.RPC
	phone    *handset.Phone
	events   chan handset.Event
	entries  []ring.Entry
	view     scriptum.Snapshot
	seals    atomic.Pointer[map[string][]byte]
	start    chan struct{}
	done     sync.WaitGroup
	records  []ring.Record
	signErrs []error
}

func serve(ctx context.Context) error {
	var w worker
	defer func() {
		if w.rpc != nil {
			w.rpc.Close()
		}
		if w.phone != nil {
			w.phone.Close()
		}
		if w.claim != nil {
			w.claim.Close()
		}
	}()
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	send := func(res result, err error) error {
		if err != nil {
			res.Error = err.Error()
		}
		if writeErr := out.Encode(res); writeErr != nil {
			return writeErr
		}
		return err
	}
	if err := in.Decode(&w.setup); err != nil {
		return err
	}
	enroll, err := w.enroll()
	if err := send(result{Enroll: &enroll}, err); err != nil {
		return err
	}
	if err := in.Decode(&w.config); err != nil {
		return err
	}
	if err := send(result{}, w.listen(ctx)); err != nil {
		return err
	}
	for {
		var step string
		if err := in.Decode(&step); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		var res result
		switch step {
		case "connect":
			err = w.connect(ctx)
		case "arm":
			err = w.arm(ctx)
		case "replicate":
			err = w.replicate(ctx)
		case "review":
			err = w.review(ctx)
			res.Revision = w.view.Revision
			res.Stored = w.node.Stored()
		case "confirm":
			err = w.confirm()
		case "seal":
			res.Proof, err = w.seal(ctx)
		default:
			err = errors.New("unknown load-test phase")
		}
		if err == nil && w.phone.DroppedDataCount() != 0 {
			err = errors.New("Comlink dropped data")
		}
		if err := send(res, err); err != nil {
			return err
		}
	}
}

func (w *worker) enroll() (enrollment, error) {
	var info enrollment
	var err error
	w.identity, err = nex.NewIdentity()
	if err != nil {
		return info, err
	}
	info.Host, err = w.identity.Public()
	if err != nil {
		return info, err
	}
	for i := w.Index; i < w.Writers; i += w.Nodes {
		var key nex.Identity
		if i == 0 {
			w.claim, err = ringtest.New()
			if err != nil {
				return info, err
			}
			info.TaskID, info.Generation = w.claim.TaskID, w.claim.Generation
			info.Witness, err = w.claim.Witness.Public()
			key = w.claim.Integrator
		} else {
			key, err = nex.NewIdentity()
		}
		if err != nil {
			return info, err
		}
		pub, err := key.Public()
		if err != nil {
			return info, err
		}
		info.Writers = append(info.Writers, pub)
		w.keys = append(w.keys, key)
	}
	return info, nil
}

func (w *worker) listen(ctx context.Context) error {
	var err error
	w.draft, err = scriptum.NewRingDraft(w.Plan, w.Base)
	if err != nil {
		return err
	}
	w.node, err = scriptum.NewRingNode(w.draft, w.identity)
	if err != nil {
		return err
	}
	mine := w.Pins[w.Index]
	local := &handset.LocalConfig{Dir: w.SocketDir, Only: true}
	for i, p := range w.Pins {
		if i != w.Index {
			local.Peers = append(local.Peers, p.Number)
		}
	}
	cfg := handset.Config{Identity: w.identity, Credential: mine, Local: local,
		Roots: map[string]string{"scriptum": base64.StdEncoding.EncodeToString(mine.Mother)}}
	w.events = make(chan handset.Event, 4*w.Nodes)
	w.phone, err = handset.ConnectWithOptions(ctx, cfg, "", "", "", func(ev handset.Event) {
		if ev.Type == "ring" || ev.Type == "answer" {
			w.events <- ev
		}
	}, handset.ConnectOptions{MaxCalls: w.Nodes - 1})
	if err != nil {
		return err
	}
	w.rpc = link.NewRPC(w.phone, func(peer string, payload []byte) ([]byte, error) {
		if string(payload) == "seals" && peer == w.Pins[0].Owner.ID() {
			if s := w.seals.Load(); s != nil {
				return json.Marshal(*s)
			}
			return nil, errors.New("confirmation pending")
		}
		return w.node.Handle(peer, payload)
	})
	return nil
}

func (w *worker) connect(ctx context.Context) error {
	expected := map[string]nex.Public{}
	for i, p := range w.Pins {
		if i == w.Index {
			continue
		}
		expected[p.Number] = p.Owner
		if i > w.Index {
			if _, err := w.phone.Dial(ctx, p.Number); err != nil {
				return fmt.Errorf("dial node %d: %w", i, err)
			}
		}
	}
	for len(expected) > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev := <-w.events:
			peer, ok := expected[ev.Packet.From]
			if !ok {
				return fmt.Errorf("unexpected %s sender", ev.Type)
			}
			if ev.Type == "ring" {
				if err := w.phone.Act(ctx, ev.Call, "answer", ""); err != nil {
					return err
				}
			}
			if err := w.rpc.Bind(ev.Call, peer); err != nil {
				return err
			}
			delete(expected, ev.Packet.From)
		}
	}
	return nil
}

// Park every writer before the supervisor releases any of them.
func (w *worker) arm(ctx context.Context) error {
	base, pos := fixture(w.Writers, false)
	if base != w.Base {
		return scriptum.ErrMismatch
	}
	w.records = make([]ring.Record, len(w.keys))
	w.signErrs = make([]error, len(w.keys))
	w.start = make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(len(w.keys))
	for j, key := range w.keys {
		w.done.Go(func() {
			ready.Done()
			select {
			case <-ctx.Done():
				w.signErrs[j] = ctx.Err()
				return
			case <-w.start:
			}
			i := w.Index + j*w.Nodes
			w.records[j], w.signErrs[j] = w.draft.Sign(key, scriptum.Edit{
				Revision: w.draft.Session(), Offset: pos[i], Before: "0x0000", After: fmt.Sprintf("0xfd%02x", i%256),
				Reason: fmt.Sprintf("Encode fixture byte %d as a Fari text token", i),
			})
		})
	}
	ready.Wait()
	return nil
}

func (w *worker) replicate(ctx context.Context) error {
	close(w.start)
	w.done.Wait()
	if err := errors.Join(w.signErrs...); err != nil {
		return err
	}
	entries, err := w.node.Replicate(ctx, w.records, w.rpc.Call)
	if err != nil {
		return err
	}
	if len(entries) != len(w.records) {
		return errors.New("incomplete acknowledgments")
	}
	w.records = nil
	return nil
}

func (w *worker) review(ctx context.Context) error {
	var err error
	w.entries, err = w.node.Gather(ctx, w.rpc.Call)
	if err != nil {
		return err
	}
	w.view, err = w.draft.Review(w.entries)
	if err != nil {
		return err
	}
	expected, _ := fixture(w.Writers, true)
	if w.view.Text != expected || len(w.view.Conflicts) > 0 || len(w.view.Decisions) != w.Writers {
		return scriptum.ErrMismatch
	}
	return nil
}

func (w *worker) confirm() error {
	seals := make(map[string][]byte, len(w.keys))
	for j, key := range w.keys {
		sig, err := w.draft.Confirm(key, w.view.Revision)
		if err != nil {
			return err
		}
		seals[w.Plan.Writers[w.Index+j*w.Nodes].ID()] = sig
	}
	w.seals.Store(&seals)
	return nil
}

func (w *worker) seal(ctx context.Context) (*proof, error) {
	if w.claim == nil {
		return nil, errors.New("not the integrator")
	}
	all := make(map[string][]byte, w.Writers)
	for i, p := range w.Pins {
		var seals map[string][]byte
		if i == w.Index {
			seals = *w.seals.Load()
		} else {
			raw, err := w.rpc.Call(ctx, p.Owner.ID(), []byte("seals"))
			if err != nil {
				return nil, err
			}
			if err = json.Unmarshal(raw, &seals); err != nil {
				return nil, err
			}
		}
		for id, sig := range seals {
			if _, ok := all[id]; ok {
				return nil, scriptum.ErrMismatch
			}
			all[id] = sig
		}
	}
	sub, err := w.draft.Seal(w.entries, all)
	if err != nil {
		return nil, err
	}
	// The synthetic witness replays the actual artifacts before it approves.
	v, err := scriptum.ReplayRing(w.Plan, w.Base, w.view.Revision, sub)
	if err != nil {
		return nil, err
	}
	if v.Text != w.view.Text {
		return nil, scriptum.ErrMismatch
	}
	handoff, hash, err := w.claim.Accept(sub.Patch, sub.Evidence)
	if err != nil {
		return nil, err
	}
	return &proof{w.view.Revision, sub, handoff, hash}, nil
}
