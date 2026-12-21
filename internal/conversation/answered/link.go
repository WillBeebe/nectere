// Package answered handles the ordered circuit transport for the opt-in
// conversation adapters. The owning call serializes each endpoint.
package answered

import (
	"crypto/ecdh"
	"encoding/binary"
	"strings"
	"time"

	comlink "github.com/WillBeebe/comlink/media"
	"github.com/WillBeebe/fari/wire/fari4/media"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

const Rate, Samples, DurationMS = 16000, 320, 20

// Producer identifies the track that the receiver shares with the caller
// in memory. A fresh track starts at frame zero in each epoch.
type Producer struct {
	Track nex.AudioTrack
	Epoch uint64
}

type endpoint struct {
	state circuit.State
	key   []byte
}

func (e *endpoint) Close() {
	clear(e.key)
	e.key = nil
}

type Receiver struct {
	endpoint
	room     *comlink.Mux
	producer Producer
}

// Accept verifies both signed handshake packets and proves that this
// endpoint holds the answering side's key.
func Accept(state circuit.State, callee *ecdh.PrivateKey) (*Receiver, error) {
	key, err := circuit.Key(callee, state.Dial.Key, state)
	if err != nil {
		return nil, err
	}
	return &Receiver{endpoint: endpoint{state, key}}, nil
}

func (r *Receiver) Begin() (Producer, error) {
	p := Producer{
		Track: nex.AudioTrack{Room: r.state.Head, Track: circuit.RandomID(), Rate: Rate},
		Epoch: r.producer.Epoch + 1,
	}
	if p.Epoch == 0 {
		return Producer{}, media.ErrEpoch
	}
	room, err := comlink.New(p.Track.Room, 1)
	if err != nil {
		return Producer{}, err
	}
	if err := room.Subscribe("reader"); err != nil {
		return Producer{}, err
	}
	if err := room.Register("caller", r.state.Caller.Owner, p.Track); err != nil {
		return Producer{}, err
	}
	r.room, r.producer = room, p
	return p, nil
}

// Audio consumes an authenticated envelope even if the inner frame is
// stale. The room checks source, format and replay before measurement.
func (r *Receiver) Audio(packet circuit.Packet, slots uint64) (media.Measurement, error) {
	if packet.From != r.state.Caller.Number {
		return media.Measurement{}, circuit.ErrInvalid
	}
	frames, next, err := comlink.OpenFrames(r.state, r.key, packet)
	if err != nil {
		return media.Measurement{}, err
	}
	r.state = next
	if len(frames) != 1 || len(frames[0].PayloadBytes) != Samples*2 {
		return media.Measurement{}, media.ErrInvalid
	}
	if frames[0].Seq >= slots {
		return media.Measurement{}, media.ErrOutside
	}
	if err := r.room.Publish("caller", frames[0]); err != nil {
		return media.Measurement{}, err
	}
	frame, ok := r.room.Read("reader", "caller")
	if !ok {
		return media.Measurement{}, media.ErrInvalid
	}
	var level uint64
	for i := 0; i < len(frame.PayloadBytes); i += 2 {
		x := int32(int16(binary.LittleEndian.Uint16(frame.PayloadBytes[i:])))
		level += uint64(max(x, -x))
	}
	start := frame.Seq * Samples
	return media.Measurement{
		Epoch: r.producer.Epoch, Seq: frame.Seq + 1, Ref: frame.StreamID,
		Interval: media.Interval{Start: int64(start), End: int64(start + Samples)},
		Audio:    &media.AudioInfo{Rate: Rate, Channels: 1, Frames: Samples, Layout: "mono", Origin: start},
		Bytes:    Samples * 2, Value: level / Samples,
	}, nil
}

// Data receives a separate encrypted say packet on the same circuit as PCM.
func (r *Receiver) Data(packet circuit.Packet) ([]byte, error) {
	if packet.From != r.state.Caller.Number || packet.Type != "say" {
		return nil, circuit.ErrInvalid
	}
	next, err := circuit.Apply(r.state, packet)
	if err != nil {
		return nil, err
	}
	data, err := circuit.Unseal(r.key, packet, r.state.Caller.Owner)
	if err != nil {
		return nil, err
	}
	r.state = next
	return data, nil
}

type Caller struct {
	endpoint
	owner nex.Identity
}

// Dial creates two local identities and a signed dial and answer. Each
// endpoint derives its own session key independently.
func Dial() (*Caller, circuit.State, *ecdh.PrivateKey, error) {
	root, err := circuit.NewIdentity()
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	makeParty := func(digit string) (nex.Identity, circuit.Credential, error) {
		id, err := nex.NewIdentity()
		if err != nil {
			return id, circuit.Credential{}, err
		}
		pub, err := id.Public()
		if err != nil {
			return id, circuit.Credential{}, err
		}
		cred, err := circuit.Mint(root, strings.Repeat(digit, 128), pub)
		return id, cred, err
	}
	speaker, a, err := makeParty("1")
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	listener, b, err := makeParty("2")
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	x, err := circuit.Ephemeral()
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	y, err := circuit.Ephemeral()
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	dial := circuit.Packet{
		Kind: "comlink.circuit", Type: "dial", Call: circuit.RandomID(), Epoch: circuit.RandomID(),
		From: a.Number, To: b.Number, Seq: 1, Key: x.PublicKey().Bytes(),
	}
	dial.Sign(speaker)
	ringing, err := circuit.Open(a, b, dial)
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	answer := circuit.Packet{
		Kind: dial.Kind, Type: "answer", Call: dial.Call, Epoch: dial.Epoch, Previous: ringing.Head,
		From: b.Number, To: a.Number, Seq: 1, Key: y.PublicKey().Bytes(),
	}
	answer.Sign(listener)
	state, err := circuit.Apply(ringing, answer)
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	key, err := circuit.Key(x, answer.Key, state)
	if err != nil {
		return nil, circuit.State{}, nil, err
	}
	return &Caller{endpoint{state, key}, speaker}, state, y, nil
}

func (c *Caller) Audio(p Producer, seq uint64, pcm []byte) (circuit.Packet, error) {
	frame, err := nex.SignAudioFrame(c.owner, p.Track, seq, pcm, time.Now())
	if err != nil {
		return circuit.Packet{}, err
	}
	packet, next, err := comlink.SealFrames(c.state, c.key, c.owner, []nex.SignedPacket{frame})
	if err == nil {
		c.state = next
	}
	return packet, err
}

func (c *Caller) Data(body []byte) (circuit.Packet, error) {
	s := c.state
	p := circuit.Packet{
		Kind: "comlink.circuit", Type: "say", Call: s.ID, Epoch: s.Dial.Epoch,
		From: s.Caller.Number, To: s.Callee.Number, Previous: s.Head, Seq: s.Sequences[s.Caller.Number] + 1,
	}
	if err := circuit.Seal(c.key, body, &p, c.owner); err != nil {
		return circuit.Packet{}, err
	}
	next, err := circuit.Apply(s, p)
	if err != nil {
		return circuit.Packet{}, err
	}
	c.state = next
	return p, nil
}
