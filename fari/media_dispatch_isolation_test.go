//go:build !google3

package fari_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/comlink/delivery"
	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/fari/wire/million"
	"github.com/WillBeebe/fari/wire/picture"
	"github.com/WillBeebe/fari/wire/spectral"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

type callChannel struct {
	mu      sync.Mutex
	peer    nex.Public
	closed  bool
	packets [][]byte
}

func (c *callChannel) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed
}

func (c *callChannel) SendData(_ context.Context, data []byte) (delivery.Envelope, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return delivery.Envelope{}, endpoint.ErrDataChannelClosed
	}
	c.packets = append(c.packets, slices.Clone(data))
	return delivery.Envelope{}, nil
}

func (c *callChannel) takePackets() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.packets
	c.packets = nil
	return out
}

type multiCallPhone struct {
	mu    sync.Mutex
	calls map[string]*callChannel
}

func newMultiCallPhone() *multiCallPhone {
	return &multiCallPhone{calls: make(map[string]*callChannel)}
}

func (p *multiCallPhone) registerCall(call string, peer nex.Public) *callChannel {
	p.mu.Lock()
	defer p.mu.Unlock()
	ch := &callChannel{peer: peer}
	p.calls[call] = ch
	return ch
}

func (p *multiCallPhone) BindBinaryCall(call string, peer nex.Public, enable bool) (endpoint.BinaryCall, error) {
	p.mu.Lock()
	ch := p.calls[call]
	p.mu.Unlock()
	if ch == nil || enable || ch.peer.ID() != peer.ID() || !ch.Ready() {
		return nil, endpoint.ErrDataChannelClosed
	}
	return ch, nil
}

// callMediaRouter models the owning Comlink/phone dispatch layer documented in
// nectere/fari/README.md: dispatch by call ID and prefix BEFORE invoking any
// bound MediaRoute DataHandler so cross-call traffic never reaches or retires
// an unrelated call's segment.
type callMediaRouter struct {
	mu       sync.RWMutex
	handlers map[string]map[string]endpoint.DataHandler // callID -> prefix -> handler
}

func newCallMediaRouter() *callMediaRouter {
	return &callMediaRouter{handlers: make(map[string]map[string]endpoint.DataHandler)}
}

func (r *callMediaRouter) register(call, prefix string, h endpoint.DataHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handlers[call] == nil {
		r.handlers[call] = make(map[string]endpoint.DataHandler)
	}
	r.handlers[call][prefix] = h
}

var errUnknownCallRoute = errors.New("dispatch: unknown call or prefix")

func (r *callMediaRouter) dispatch(call string, from nex.Public, data []byte) (string, error) {
	var prefix string
	switch {
	case bytes.HasPrefix(data, []byte(fari.AudioPrefix)):
		prefix = fari.AudioPrefix
	case bytes.HasPrefix(data, []byte(fari.VideoPrefix)):
		prefix = fari.VideoPrefix
	default:
		return "", errUnknownCallRoute
	}
	r.mu.RLock()
	var h endpoint.DataHandler
	if byPrefix := r.handlers[call]; byPrefix != nil {
		h = byPrefix[prefix]
	}
	r.mu.RUnlock()
	if h == nil {
		return "", errUnknownCallRoute
	}
	return h(call, from, data)
}

type mediaCallEndpoint struct {
	key        nex.Identity
	txRoute    fari.MediaRoute
	rxRoute    fari.MediaRoute
	txCh       *callChannel
	audioSend  fari.SendObservation[million.Word]
	videoSend  fari.SendObservation[picture.Words]
	audioRecv  endpoint.DataHandler
	videoRecv  endpoint.DataHandler
	mu         sync.Mutex
	audioWords []million.Word
	videoTiles []picture.Words
}

func bindIsolatedCall(t *testing.T, callID, segID string, txPhone, rxPhone *multiCallPhone, router *callMediaRouter) *mediaCallEndpoint {
	t.Helper()
	auth, phones := newPair(t), newPair(t)
	ep := &mediaCallEndpoint{
		key: auth.keys[0],
		txRoute: fari.MediaRoute{
			Call:      callID,
			Segment:   segID,
			PeerPhone: phones.pubs[1],
			Sender:    auth.pubs[0],
			Receiver:  auth.pubs[1],
		},
		rxRoute: fari.MediaRoute{
			Call:      callID,
			Segment:   segID,
			PeerPhone: phones.pubs[0],
			Sender:    auth.pubs[0],
			Receiver:  auth.pubs[1],
		},
	}
	ep.txCh = txPhone.registerCall(callID, ep.txRoute.PeerPhone)
	rxPhone.registerCall(callID, ep.rxRoute.PeerPhone)

	var err error
	ep.audioSend, err = ep.txRoute.BindAudioSender(txPhone)
	if err != nil {
		t.Fatalf("BindAudioSender(%s) failed: %v", callID, err)
	}
	ep.videoSend, err = ep.txRoute.BindVideoSender(txPhone)
	if err != nil {
		t.Fatalf("BindVideoSender(%s) failed: %v", callID, err)
	}
	ep.audioRecv, err = ep.rxRoute.BindAudioReceiver(rxPhone, func(w million.Word) {
		ep.mu.Lock()
		ep.audioWords = append(ep.audioWords, w)
		ep.mu.Unlock()
	})
	if err != nil {
		t.Fatalf("BindAudioReceiver(%s) failed: %v", callID, err)
	}
	ep.videoRecv, err = ep.rxRoute.BindVideoReceiver(rxPhone, func(f picture.Words) {
		ep.mu.Lock()
		ep.videoTiles = append(ep.videoTiles, f)
		ep.mu.Unlock()
	})
	if err != nil {
		t.Fatalf("BindVideoReceiver(%s) failed: %v", callID, err)
	}
	router.register(callID, fari.AudioPrefix, ep.audioRecv)
	router.register(callID, fari.VideoPrefix, ep.videoRecv)
	return ep
}

func makePictureFrame(tag million.ID) picture.Words {
	var f picture.Words
	for i := range f {
		f[i] = million.Word{tag, million.ID(i), 10, 20, 30, 40, 50, 60}
	}
	return f
}

func TestMediaMultiCallDispatchIsolation(t *testing.T) {
	txPhone := newMultiCallPhone()
	rxPhone := newMultiCallPhone()
	router := newCallMediaRouter()

	alpha := bindIsolatedCall(t, "call-alpha", "seg-alpha/0", txPhone, rxPhone, router)
	beta := bindIsolatedCall(t, "call-beta", "seg-beta/0", txPhone, rxPhone, router)

	// Step 1: Concurrent interleaved audio and video traffic across both calls stays strictly isolated.
	alphaWord0 := million.Word{100, 1, 2, 3, 4, 5, 6, 7}
	betaWord0 := million.Word{200, 1, 2, 3, 4, 5, 6, 7}
	alphaFrame0 := makePictureFrame(100)
	betaFrame0 := makePictureFrame(200)

	if err := alpha.audioSend(t.Context(), alpha.key, alphaWord0); err != nil {
		t.Fatalf("alpha.audioSend(0) failed: %v", err)
	}
	if err := alpha.videoSend(t.Context(), alpha.key, alphaFrame0); err != nil {
		t.Fatalf("alpha.videoSend(0) failed: %v", err)
	}
	if err := beta.audioSend(t.Context(), beta.key, betaWord0); err != nil {
		t.Fatalf("beta.audioSend(0) failed: %v", err)
	}
	if err := beta.videoSend(t.Context(), beta.key, betaFrame0); err != nil {
		t.Fatalf("beta.videoSend(0) failed: %v", err)
	}

	alphaPkts := alpha.txCh.takePackets()
	betaPkts := beta.txCh.takePackets()

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	deliver := func(ep *mediaCallEndpoint, pkts [][]byte) {
		defer wg.Done()
		for _, pkt := range pkts {
			if _, err := router.dispatch(ep.rxRoute.Call, ep.rxRoute.PeerPhone, pkt); err != nil {
				errCh <- err
				return
			}
		}
	}
	wg.Add(2)
	go deliver(alpha, alphaPkts)
	go deliver(beta, betaPkts)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent initial dispatch failed: %v", err)
	}

	// Step 2: Unknown call traffic is rejected by owning dispatcher without retiring alpha or beta.
	if _, err := router.dispatch("call-unknown", alpha.rxRoute.PeerPhone, alphaPkts[0]); !errors.Is(err, errUnknownCallRoute) {
		t.Fatalf("router.dispatch(call-unknown) = %v, want %v", err, errUnknownCallRoute)
	}

	// Step 3: Faulting call-beta (wrong peer on audio, corrupt payload on video) retires ONLY call-beta.
	if _, err := router.dispatch(beta.rxRoute.Call, alpha.rxRoute.PeerPhone, betaPkts[0]); err == nil {
		t.Fatalf("router.dispatch(beta audio with alpha peer) = nil, want error")
	}
	corruptBetaVideo := slices.Clone(betaPkts[1])
	corruptBetaVideo[len(corruptBetaVideo)-1] ^= 0xff
	if _, err := router.dispatch(beta.rxRoute.Call, beta.rxRoute.PeerPhone, corruptBetaVideo); err == nil {
		t.Fatalf("router.dispatch(corrupt beta video) = nil, want error")
	}

	// Verify call-beta is permanently retired for subsequent valid frames.
	betaWord1 := million.Word{201, 1, 2, 3, 4, 5, 6, 7}
	betaFrame1 := makePictureFrame(201)
	if err := beta.audioSend(t.Context(), beta.key, betaWord1); err != nil {
		t.Fatalf("beta.audioSend(1) failed: %v", err)
	}
	if err := beta.videoSend(t.Context(), beta.key, betaFrame1); err != nil {
		t.Fatalf("beta.videoSend(1) failed: %v", err)
	}
	betaPkts1 := beta.txCh.takePackets()
	if _, err := router.dispatch(beta.rxRoute.Call, beta.rxRoute.PeerPhone, betaPkts1[0]); !errors.Is(err, spectral.ErrClosed) {
		t.Fatalf("router.dispatch(beta audio after retirement) = %v, want %v", err, spectral.ErrClosed)
	}
	if _, err := router.dispatch(beta.rxRoute.Call, beta.rxRoute.PeerPhone, betaPkts1[1]); !errors.Is(err, picture.ErrClosed) {
		t.Fatalf("router.dispatch(beta video after retirement) = %v, want %v", err, picture.ErrClosed)
	}

	// Step 4: call-alpha remains completely healthy and continues receiving ordered audio and video.
	alphaWord1 := million.Word{101, 9, 8, 7, 6, 5, 4, 3}
	alphaFrame1 := makePictureFrame(101)
	if err := alpha.audioSend(t.Context(), alpha.key, alphaWord1); err != nil {
		t.Fatalf("alpha.audioSend(1) failed: %v", err)
	}
	if err := alpha.videoSend(t.Context(), alpha.key, alphaFrame1); err != nil {
		t.Fatalf("alpha.videoSend(1) failed: %v", err)
	}
	for i, pkt := range alpha.txCh.takePackets() {
		if _, err := router.dispatch(alpha.rxRoute.Call, alpha.rxRoute.PeerPhone, pkt); err != nil {
			t.Fatalf("router.dispatch(alpha post-beta-failure[%d]) failed: %v", i, err)
		}
	}

	wantAlphaAudio := []million.Word{alphaWord0, alphaWord1}
	wantAlphaVideo := []picture.Words{alphaFrame0, alphaFrame1}
	wantBetaAudio := []million.Word{betaWord0}
	wantBetaVideo := []picture.Words{betaFrame0}
	if !slices.Equal(alpha.audioWords, wantAlphaAudio) || !slices.Equal(alpha.videoTiles, wantAlphaVideo) {
		t.Fatalf("alpha received (audio=%d, video=%d), want (2, 2) matching exact observations", len(alpha.audioWords), len(alpha.videoTiles))
	}
	if !slices.Equal(beta.audioWords, wantBetaAudio) || !slices.Equal(beta.videoTiles, wantBetaVideo) {
		t.Fatalf("beta received (audio=%d, video=%d), want (1, 1) with no post-retirement release", len(beta.audioWords), len(beta.videoTiles))
	}
}

func TestMediaBoundStreamFailClosedOnMisroutedCall(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mismatch  string
		wantVideo bool
	}{
		{name: "audio_wrong_call", mismatch: "call"},
		{name: "audio_wrong_peer", mismatch: "peer"},
		{name: "audio_wrong_prefix", mismatch: "prefix"},
		{name: "video_wrong_call", mismatch: "call", wantVideo: true},
		{name: "video_wrong_peer", mismatch: "peer", wantVideo: true},
		{name: "video_wrong_prefix", mismatch: "prefix", wantVideo: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txPhone := newMultiCallPhone()
			rxPhone := newMultiCallPhone()
			router := newCallMediaRouter()
			ep := bindIsolatedCall(t, "bound-call", "bound-seg/0", txPhone, rxPhone, router)
			otherPeer := newPair(t).pubs[0]

			if err := ep.audioSend(t.Context(), ep.key, million.Word{7}); err != nil {
				t.Fatalf("audioSend() failed: %v", err)
			}
			if err := ep.videoSend(t.Context(), ep.key, makePictureFrame(7)); err != nil {
				t.Fatalf("videoSend() failed: %v", err)
			}
			pkts := ep.txCh.takePackets()
			validAudio, validVideo := pkts[0], pkts[1]

			handler := ep.audioRecv
			validPkt := validAudio
			wrongPrefixPkt := validVideo
			wantClosedErr := spectral.ErrClosed
			if tc.wantVideo {
				handler = ep.videoRecv
				validPkt = validVideo
				wrongPrefixPkt = validAudio
				wantClosedErr = picture.ErrClosed
			}

			callArg := ep.rxRoute.Call
			peerArg := ep.rxRoute.PeerPhone
			pktArg := validPkt
			switch tc.mismatch {
			case "call":
				callArg = "other-call"
			case "peer":
				peerArg = otherPeer
			case "prefix":
				pktArg = wrongPrefixPkt
			}

			// Direct misrouted invocation on a bound handler MUST fail closed and retire the segment.
			if _, err := handler(callArg, peerArg, pktArg); err == nil {
				t.Fatalf("bound handler(%s) = nil, want error", tc.name)
			}
			if _, err := handler(ep.rxRoute.Call, ep.rxRoute.PeerPhone, validPkt); !errors.Is(err, wantClosedErr) {
				t.Fatalf("bound handler(valid frame after %s) = %v, want %v", tc.name, err, wantClosedErr)
			}
			if len(ep.audioWords) != 0 || len(ep.videoTiles) != 0 {
				t.Fatalf("misrouted bound stream released observations: audio=%d video=%d", len(ep.audioWords), len(ep.videoTiles))
			}
		})
	}
}
