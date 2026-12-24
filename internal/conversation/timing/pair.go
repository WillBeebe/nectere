// Package timing runs a generated Fari 5 conversation over a pair of live
// local Comlink endpoints. No input image, caption or audio is recorded.
package timing

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fari/wire/fari4/media"
	rt "github.com/WillBeebe/fari/wire/fari5/runtime"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
	"github.com/WillBeebe/nexum/v3/circuit"
)

// Binding names the call, its signed answer receipt, both participants
// and the current producer. A producer restart invalidates the old binding.
type Binding struct {
	CallID, Channel, ProducerID, CallerID, CalleeID string
	Epoch                                           uint64
}

// Evidence has no public constructor. A copy shares the single right to
// present a verified final yes. The host separately verifies authorization.
type Evidence struct {
	binding Binding
	reply   rt.Reply
	spent   *atomic.Bool
}

func (e Evidence) Binding() Binding { return e.binding }
func (e Evidence) Reply() rt.Reply  { return e.reply }
func (e Evidence) FinalYes() bool {
	return e.spent != nil && e.reply.Status == "final" && e.reply.Verdict == "yes" &&
		e.reply.Receipt != 0 && e.reply.Pending == 0 && e.reply.Gaps == 0 && e.reply.Dropped == 0
}

func (e Evidence) Consume(current Binding) bool {
	return e.FinalYes() && e.binding == current && e.spent.CompareAndSwap(false, true)
}

const (
	Width  = 64
	Height = 36
	slots  = 2
	end    = slots * answered.DurationMS
)

// Pair owns both local endpoints. The read grant is scoped to one answer
// receipt and one live window. All four sources deny recording.
type Pair struct{ *endpoints }

type endpoints struct {
	mu         sync.Mutex
	tx         *answered.Caller
	rx         *answered.Receiver
	binding    Binding
	producer   answered.Producer
	window     *rt.Session
	spent      *atomic.Bool
	deadline   time.Time
	authorized bool
	// Hold at most one derived audio measurement for an out-of-order block.
	later    *media.Measurement
	speech   uint64
	still    bool
	frames   [slots]bool
	captions uint64
}

func NewPair() (*Pair, error) {
	tx, state, callee, err := answered.Dial()
	if err != nil {
		return nil, err
	}
	rx, err := answered.Accept(state, callee)
	if err != nil {
		tx.Close()
		return nil, err
	}
	p := &Pair{&endpoints{tx: tx, rx: rx, binding: Binding{
		CallID: state.ID, Channel: state.Head, CallerID: state.Caller.Owner.ID(), CalleeID: state.Callee.Owner.ID(),
	}}}
	if err := p.begin(); err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

func (p *Pair) Binding() Binding {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.binding
}

func (p *Pair) begin() error {
	producer, err := p.rx.Begin()
	if err != nil {
		return err
	}
	s, err := Open(rt.Binding{
		Scope: p.binding.Channel, Epoch: producer.Epoch, Audience: "reader",
		Clock: media.Clock{ID: "pts", Num: 1, Den: 1000}, Interval: media.Interval{End: end},
		Sources: map[string]media.Track{
			"comlink": {Kind: media.Audio, Clock: media.Clock{ID: "pcm", Num: 1, Den: answered.Rate}, Mapping: &media.Mapping{}},
			"prompt":  {Kind: media.Text}, "reference": {Kind: media.Image}, "clip": {Kind: media.Video},
		},
	})
	if err != nil {
		return err
	}
	p.binding.ProducerID, p.binding.Epoch = producer.Track.Track, producer.Epoch
	p.window, p.producer, p.spent = s, producer, new(atomic.Bool)
	p.authorized = false
	p.deadline = time.Now().Add(time.Duration(Contract().DeadlineMS) * time.Millisecond)
	p.speech, p.captions, p.still, p.frames = 0, 0, false, [slots]bool{}
	return nil
}

func (p *Pair) retire() {
	if p.window != nil {
		p.window.Cancel()
		p.window = nil
	}
	p.later = nil
}

func (p *Pair) Restart() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rx == nil {
		return media.ErrClosed
	}
	p.spent.Store(true)
	p.retire()
	return p.begin()
}

func (p *Pair) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rx != nil {
		p.retire()
		p.tx.Close()
		p.rx.Close()
		p.tx, p.rx = nil, nil
		if p.spent != nil {
			p.spent.Store(true)
		}
	}
}

func (p *Pair) check(b Binding) error {
	if p.window == nil {
		return media.ErrClosed
	}
	if b != p.binding {
		return media.ErrEpoch
	}
	if _, closed := p.window.Terminal(); closed {
		p.retire()
		return media.ErrClosed
	}
	return nil
}

func (p *Pair) result(reply rt.Reply, err error) (Evidence, error) {
	if err != nil {
		return Evidence{}, err
	}
	return Evidence{binding: p.binding, reply: reply}, nil
}

// Audio signs and transports a single PCM16LE block. Sequence numbers
// start at zero. Delivery order and presentation time may differ.
func (p *Pair) Audio(b Binding, seq uint64, pcm []byte) (Evidence, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(b); err != nil {
		return Evidence{}, err
	}
	packet, err := p.tx.Audio(p.producer, seq, pcm)
	if err != nil {
		return Evidence{}, err
	}
	return p.receiveAudio(packet)
}

func (p *Pair) receiveAudio(packet circuit.Packet) (Evidence, error) {
	m, err := p.rx.Audio(packet, slots)
	if err != nil {
		return Evidence{}, err
	}
	if m.Seq > p.speech+1 {
		p.later = &m
		return Evidence{}, nil
	}
	r, err := p.window.Observe("speech", m)
	if err != nil {
		return Evidence{}, err
	}
	p.speech++
	if p.later != nil {
		r, err = p.flushLater()
	}
	return p.result(r, err)
}

func (p *Pair) flushLater() (rt.Reply, error) {
	r, err := p.window.Observe("speech", *p.later)
	if err == nil {
		p.speech++
		p.later = nil
	}
	return r, err
}

// A signed and encrypted say carries the source, generation and PTS
// together with the raw gray8 samples or caption. Only this call's
// answering endpoint turns those bytes into window measurements.
type observation struct {
	ProducerID string
	Epoch      uint64
	Track      string
	Span       media.Interval
	Gray       []byte
	Text       string
	Revision   uint64
	Partial    bool
}

func (p *Pair) Still(b Binding, gray []byte) (Evidence, error) {
	return p.send(b, observation{Track: "still", Span: media.Interval{End: end}, Gray: gray})
}

func (p *Pair) Video(b Binding, span media.Interval, gray []byte) (Evidence, error) {
	return p.send(b, observation{Track: "frames", Span: span, Gray: gray})
}

func (p *Pair) Caption(b Binding, revision uint64, text string, partial bool) (Evidence, error) {
	return p.send(b, observation{Track: "caption", Span: media.Interval{End: end}, Revision: revision, Text: text, Partial: partial})
}

const (
	obsWireVersion  = 1
	obsTrackStill   = 1
	obsTrackFrames  = 2
	obsTrackCaption = 3
)

func marshalObservation(o observation) ([]byte, error) {
	var trackCode byte
	var payload []byte
	switch o.Track {
	case "still":
		trackCode = obsTrackStill
		payload = o.Gray
	case "frames":
		trackCode = obsTrackFrames
		payload = o.Gray
	case "caption":
		trackCode = obsTrackCaption
		payload = []byte(o.Text)
	default:
		return nil, media.ErrPermit
	}
	if len(o.ProducerID) > 255 || len(payload) > Width*Height {
		return nil, media.ErrInvalid
	}
	// Fixed compact binary layout (eliminates double JSON+base64 of 2,304B gray8 frames):
	// [1B ver][1B track][1B flags][1B prodLen][prodID][8B epoch][8B start][8B end][8B rev][4B payloadLen][payload]
	out := make([]byte, 4+len(o.ProducerID)+36+len(payload))
	out[0] = obsWireVersion
	out[1] = trackCode
	if o.Partial {
		out[2] = 1
	}
	out[3] = byte(len(o.ProducerID))
	pos := 4
	pos += copy(out[pos:], o.ProducerID)
	binary.LittleEndian.PutUint64(out[pos:], o.Epoch)
	pos += 8
	binary.LittleEndian.PutUint64(out[pos:], uint64(o.Span.Start))
	pos += 8
	binary.LittleEndian.PutUint64(out[pos:], uint64(o.Span.End))
	pos += 8
	binary.LittleEndian.PutUint64(out[pos:], o.Revision)
	pos += 8
	binary.LittleEndian.PutUint32(out[pos:], uint32(len(payload)))
	pos += 4
	copy(out[pos:], payload)
	return out, nil
}

func unmarshalObservation(body []byte) (observation, error) {
	if len(body) < 40 || body[0] != obsWireVersion {
		return observation{}, media.ErrInvalid
	}
	prodLen := int(body[3])
	if len(body) < 4+prodLen+36 {
		return observation{}, media.ErrInvalid
	}
	var o observation
	switch body[1] {
	case obsTrackStill:
		o.Track = "still"
	case obsTrackFrames:
		o.Track = "frames"
	case obsTrackCaption:
		o.Track = "caption"
	default:
		return observation{}, media.ErrPermit
	}
	if body[2]&^1 != 0 {
		return observation{}, media.ErrInvalid
	}
	o.Partial = body[2]&1 != 0
	pos := 4
	o.ProducerID = string(body[pos : pos+prodLen])
	pos += prodLen
	o.Epoch = binary.LittleEndian.Uint64(body[pos:])
	pos += 8
	o.Span.Start = int64(binary.LittleEndian.Uint64(body[pos:]))
	pos += 8
	o.Span.End = int64(binary.LittleEndian.Uint64(body[pos:]))
	pos += 8
	o.Revision = binary.LittleEndian.Uint64(body[pos:])
	pos += 8
	payloadLen := int(binary.LittleEndian.Uint32(body[pos:]))
	pos += 4
	if payloadLen < 0 || pos+payloadLen != len(body) {
		return observation{}, media.ErrInvalid
	}
	payload := body[pos:]
	if o.Track == "caption" {
		if !utf8.Valid(payload) {
			return observation{}, media.ErrInvalid
		}
		o.Text = string(payload)
	} else {
		o.Gray = append([]byte(nil), payload...)
	}
	return o, nil
}

func (p *Pair) send(b Binding, o observation) (Evidence, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(b); err != nil {
		return Evidence{}, err
	}
	if len(o.Gray) > Width*Height || len(o.Text) > 16 || !utf8.ValidString(o.Text) {
		return Evidence{}, media.ErrInvalid
	}
	o.ProducerID, o.Epoch = b.ProducerID, b.Epoch
	body, err := marshalObservation(o)
	if err != nil {
		return Evidence{}, err
	}
	packet, err := p.tx.Data(body)
	if err != nil {
		return Evidence{}, err
	}
	return p.receiveData(packet)
}

func (p *Pair) receiveData(packet circuit.Packet) (Evidence, error) {
	body, err := p.rx.Data(packet)
	if err != nil {
		return Evidence{}, err
	}
	o, err := unmarshalObservation(body)
	if err != nil {
		return Evidence{}, err
	}
	if o.ProducerID != p.binding.ProducerID || o.Epoch != p.binding.Epoch {
		return Evidence{}, media.ErrEpoch
	}
	m := media.Measurement{Epoch: o.Epoch, Ref: packet.Hash(), Interval: o.Span}
	if o.Track == "caption" {
		if len(o.Gray) != 0 || o.Span != (media.Interval{End: end}) {
			return Evidence{}, media.ErrInvalid
		}
		m.Seq = p.captions + 1
		m.Text = &media.TextInfo{UTF8: o.Text, Revision: o.Revision, Partial: o.Partial}
		r, err := p.window.Observe(o.Track, m)
		if err == nil {
			p.captions++
		}
		return p.result(r, err)
	}
	if len(o.Gray) != Width*Height || o.Revision != 0 || o.Partial || o.Text != "" {
		return Evidence{}, media.ErrInvalid
	}
	for _, px := range o.Gray {
		m.Value += uint64(px)
	}
	m.Bytes = uint64(len(o.Gray))
	img := media.ImageInfo{Width: Width, Height: Height, ColorSpace: "gray8", Orientation: 1}
	switch o.Track {
	case "still":
		if o.Span != (media.Interval{End: end}) {
			return Evidence{}, media.ErrOutside
		}
		m.Image, m.Seq = &img, 1
		r, err := p.window.Observe(o.Track, m)
		if err == nil {
			p.still = true
		}
		return p.result(r, err)
	case "frames":
		index := o.Span.Start / answered.DurationMS
		if index < 0 || index >= slots || o.Span != block(index, answered.DurationMS) {
			return Evidence{}, media.ErrOutside
		}
		if p.frames[index] {
			return Evidence{}, media.ErrDuplicate
		}
		m.Seq = 1
		if p.frames[0] || p.frames[1] {
			m.Seq++
		}
		m.Video = &media.VideoInfo{Frame: img, DecodeOrder: m.Seq}
		r, err := p.window.Observe(o.Track, m)
		if err == nil {
			p.frames[index] = true
		}
		return p.result(r, err)
	default:
		return Evidence{}, media.ErrPermit
	}
}

func block(index, size int64) media.Interval {
	return media.Interval{Start: index * size, End: (index + 1) * size}
}

func (p *Pair) Cancel() (Evidence, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(p.binding); err != nil {
		return Evidence{}, err
	}
	p.later = nil
	r, err := p.window.Cancel()
	p.window = nil
	return p.result(r, err)
}

// Finish certifies all four watermarks. Gaps cannot become silence or a
// valid answer. Only the actual terminal reply can acquire a spend token.
func (p *Pair) Finish() (Evidence, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.check(p.binding); err != nil {
		return Evidence{}, err
	}
	defer p.retire()
	epoch := p.binding.Epoch
	gap := func(track string, seq uint64, span media.Interval) error {
		_, err := p.window.Gap(track, epoch, seq, span)
		return err
	}
	for p.speech < slots {
		if p.later != nil && p.speech+1 == p.later.Seq {
			if _, err := p.flushLater(); err != nil {
				return Evidence{}, err
			}
		} else {
			if err := gap("speech", p.speech+1, block(int64(p.speech), answered.Samples)); err != nil {
				return Evidence{}, err
			}
			p.speech++
		}
	}
	if !p.still {
		if err := gap("still", 1, media.Interval{End: end}); err != nil {
			return Evidence{}, err
		}
	}
	if p.captions == 0 {
		if err := gap("caption", 1, media.Interval{End: end}); err != nil {
			return Evidence{}, err
		}
	}
	seq := uint64(1)
	if p.frames[0] || p.frames[1] {
		seq++
	}
	for i, present := range p.frames {
		if !present {
			if err := gap("frames", seq, block(int64(i), answered.DurationMS)); err != nil {
				return Evidence{}, err
			}
			seq++
		}
	}
	var reply rt.Reply
	for _, id := range []string{"speech", "frames", "still", "caption"} {
		through := int64(end)
		if id == "speech" {
			through = slots * answered.Samples
		}
		var err error
		reply, err = p.window.Advance(id, epoch, through)
		if err != nil {
			return Evidence{}, err
		}
	}
	terminal, ok := p.window.Terminal()
	if !ok || terminal != reply {
		return Evidence{}, media.ErrInvalid
	}
	return Evidence{binding: p.binding, reply: reply, spent: p.spent}, nil
}

// Preview sends the deterministic two-slot scene through the live circuit.
func (p *Pair) Preview() (Evidence, error) {
	b := p.Binding()
	bright := bytes.Repeat([]byte{255}, Width*Height)
	if _, err := p.Still(b, bright); err != nil {
		return Evidence{}, err
	}
	if _, err := p.Video(b, block(0, answered.DurationMS), make([]byte, Width*Height)); err != nil {
		return Evidence{}, err
	}
	if _, err := p.Video(b, block(1, answered.DurationMS), bright); err != nil {
		return Evidence{}, err
	}
	if _, err := p.Audio(b, 0, make([]byte, 2*answered.Samples)); err != nil {
		return Evidence{}, err
	}
	loud := bytes.Repeat([]byte{0, 1, 0, 255}, answered.Samples/2)
	if _, err := p.Audio(b, 1, loud); err != nil {
		return Evidence{}, err
	}
	return p.Caption(b, 1, "apart", true)
}

func (p *Pair) Correct() (Evidence, error) {
	return p.Caption(p.Binding(), 2, "together", false)
}
