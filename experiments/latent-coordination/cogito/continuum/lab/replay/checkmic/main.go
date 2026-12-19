// Command checkmic replays synthetic fixtures or LibriSpeech against a voice lab.
// It follows the microphone packet protocol without opening a device or pacing
// requests. Audio offsets are not wall-clock or end-to-end latency measurements.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	bytesPerMS = 32 // 16 kHz mono signed little-endian PCM16
	packet     = 80 * bytesPerMS
)

// The four lab fixtures are canonical 24 kHz PCM WAVs, with no extra chunks.
// Integrating each 16 kHz interval as in web/pcm.js gives weights 2:1 then
// 1:2 for each three adjacent input samples. Ignore the last partial interval.
func pcm16(wav []byte) ([]byte, error) {
	le := binary.LittleEndian
	if len(wav) <= 44 || len(wav)%2 != 0 || string(wav[:4]) != "RIFF" ||
		int(le.Uint32(wav[4:])) != len(wav)-8 || string(wav[8:16]) != "WAVEfmt " ||
		le.Uint32(wav[16:]) != 16 || le.Uint16(wav[20:]) != 1 || le.Uint16(wav[22:]) != 1 ||
		le.Uint32(wav[24:]) != 24000 || le.Uint16(wav[32:]) != 2 || le.Uint16(wav[34:]) != 16 ||
		string(wav[36:40]) != "data" || int(le.Uint32(wav[40:])) != len(wav)-44 {
		return nil, errors.New("expected a lab fixture with a 44-byte header and 24 kHz mono PCM16")
	}
	raw := wav[44:]
	out := make([]byte, 0, len(raw)/3*2)
	sample := func(i int) int { return int(int16(le.Uint16(raw[i:]))) }
	blend := func(a, b int) uint16 {
		return uint16(int16(math.Round(float64(2*a+b) / 3)))
	}
	for i := 0; i+4 <= len(raw); i += 6 {
		out = le.AppendUint16(out, blend(sample(i), sample(i+2)))
		if i+6 <= len(raw) {
			out = le.AppendUint16(out, blend(sample(i+4), sample(i+2)))
		}
	}
	return out, nil
}

func attenuate(pcm []byte, db int) []byte {
	gain := math.Pow(10, float64(db)/20)
	out := slices.Clone(pcm)
	for i := 0; i < len(out); i += 2 {
		v := int16(binary.LittleEndian.Uint16(out[i:]))
		binary.LittleEndian.PutUint16(out[i:], uint16(int16(math.Round(float64(v)*gain))))
	}
	return out
}

type reaction struct {
	Mind   string `json:"mind"`
	Op     string `json:"op"`
	Answer string `json:"answer"`
	Count  int    `json:"count"`
}

type probe struct {
	clip, words string
	want        []reaction
}

const green = "The keys are in the green bag."
const car = "The green bag is in the car."

var story = []probe{
	{"sample0", "my keys are in the green bag", []reaction{{"atlas", "save", green, 1}, {"lumen", "save", green, 1}}},
	{"car", "actually the bag is in the car", []reaction{{"atlas", "save", car, 2}}},
	{"sample2", "where are my keys", []reaction{{"atlas", "where", green + " " + car, 2}, {"lumen", "where", green, 1}, {"nova", "unknown", "I don't know that yet.", 0}}},
	{"sample1", "my keys are in the red box", []reaction{{"nova", "save", "The keys are in the red box.", 1}}},
}

func normalize(text string) string {
	return strings.Join(strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	}), " ")
}

type update struct {
	Voiced     bool       `json:"voiced"`
	Quiet      int        `json:"quiet"`
	Final      bool       `json:"final"`
	AudioMS    int        `json:"audioMs"`
	Recognizer string     `json:"recognizer,omitempty"`
	Transcript string     `json:"transcript"`
	Reactions  []reaction `json:"reactions,omitempty"`
	finishTime time.Duration
}

type lab struct {
	client *http.Client
	origin string
	pause  int
}

func originFor(raw string) (string, error) {
	origin := strings.TrimSuffix(raw, "/")
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || origin != u.Scheme+"://"+u.Host ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return "", errors.New("use a bare HTTPS or loopback HTTP origin without credentials")
	}
	return origin, nil
}

func (l lab) post(path, room, stream, targets string, seq int, body []byte, dst any) error {
	req, err := http.NewRequest(http.MethodPost, l.origin+"/"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Origin", l.origin)
	req.Header.Set("X-Continuum", "1")
	if room != "" {
		req.Header.Set("X-Room", room)
	}
	if path == "start" {
		req.Header.Set("X-Targets", targets)
		req.Header.Set("X-Input", "microphone")
		req.Header.Set("X-Recognition", "local")
	}
	if stream != "" {
		req.Header.Set("X-Stream", stream)
		req.Header.Set("X-Sequence", strconv.Itoa(seq))
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	resp, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s returned HTTP %d", path, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(dst)
}

// Match web/capture.js with no network backlog. The original 160 ms
// baseline ended even on a blank partial. Keep that comparison explicit.
func endpoint(p update, pause int) bool {
	if pause != 160 && strings.TrimSpace(p.Transcript) == "" {
		pause = max(pause, 1200)
	}
	return p.Voiced && p.Quiet >= pause
}

func (l lab) turn(room, targets string, pcm []byte) (update, error) {
	var start struct{ Stream string }
	if err := l.post("start", room, "", targets, 0, nil, &start); err != nil {
		return update{}, err
	}
	if start.Stream == "" {
		return update{}, errors.New("missing stream")
	}
	// Append enough silence for an automatic endpoint. If no voice was
	// detected, explicitly finish the turn as the manual control would.
	tail := l.pause
	if tail != 160 {
		tail = max(tail, 1200)
	}
	input := make([]byte, ((len(pcm)+(tail+400)*bytesPerMS+packet-1)/packet)*packet)
	copy(input, pcm)
	seq := 0
	for len(input) > 0 {
		var p update
		if err := l.post("chunk", room, start.Stream, "", seq, input[:packet], &p); err != nil {
			return update{}, err
		}
		seq++
		if p.Final || p.AudioMS != seq*80 {
			return update{}, errors.New("unexpected chunk progression")
		}
		if endpoint(p, l.pause) {
			break
		}
		input = input[packet:]
	}
	var p update
	started := time.Now()
	if err := l.post("finish", room, start.Stream, "", seq, nil, &p); err != nil {
		return update{}, err
	}
	p.finishTime = time.Since(started)
	if !p.Final || p.AudioMS != seq*80 {
		return update{}, errors.New("missing or incomplete final response")
	}
	return p, nil
}

type outcome struct {
	Condition string `json:"condition"`
	Clip      string `json:"clip"`
	Exact     bool   `json:"exact"`
	Correct   bool   `json:"correct"`
	update
}

type report struct {
	PauseMS       int       `json:"pauseMs"`
	Speech        int       `json:"speech"`
	Exact         int       `json:"exact"`
	Correct       int       `json:"correct"`
	Chains        int       `json:"chains"`
	CorrectChains int       `json:"correctChains"`
	Controls      int       `json:"controls"`
	Rejected      int       `json:"rejected"`
	Turns         []outcome `json:"turns"`
}

func (l lab) replay(r *report, condition string, checks []probe, audio map[string][]byte) (err error) {
	var session struct{ Room string }
	if err = l.post("open", "", "", "", 0, nil, &session); err != nil {
		return err
	}
	if session.Room == "" {
		return errors.New("missing room")
	}
	defer func() {
		err = errors.Join(err, l.post("close", session.Room, "", "", 0, nil, &struct{}{}))
	}()
	for _, check := range checks {
		targets := "atlas,lumen,nova"
		if len(check.want) > 0 {
			var ids []string
			for _, v := range check.want {
				ids = append(ids, v.Mind)
			}
			targets = strings.Join(ids, ",")
		}
		p, err := l.turn(session.Room, targets, audio[check.clip])
		if err != nil {
			return fmt.Errorf("%s/%s: %w", condition, check.clip, err)
		}
		exact := normalize(p.Transcript) == check.words
		correct := slices.Equal(p.Reactions, check.want)
		if check.words == "" {
			r.Controls++
			correct = correct && !p.Voiced && p.Transcript == ""
			if correct {
				r.Rejected++
			}
		} else {
			r.Speech++
			if exact {
				r.Exact++
			}
			if correct {
				r.Correct++
			}
			if check.clip == "sample2" {
				r.Chains++
				if correct {
					r.CorrectChains++
				}
			}
		}
		r.Turns = append(r.Turns, outcome{condition, check.clip, exact, correct, p})
	}
	return nil
}

func (l lab) run(web string) (report, error) {
	r := report{PauseMS: l.pause}
	clean := make(map[string][]byte)
	for _, p := range story {
		wav, err := os.ReadFile(filepath.Join(web, p.clip+".wav"))
		if err != nil {
			return r, err
		}
		clean[p.clip], err = pcm16(wav)
		if err != nil {
			return r, fmt.Errorf("%s: %w", p.clip, err)
		}
	}
	for _, db := range []int{0, -30, -36} {
		condition := "clean"
		if db != 0 {
			condition = strconv.Itoa(db) + "dB"
		}
		audio := make(map[string][]byte)
		for name, pcm := range clean {
			audio[name] = attenuate(pcm, db)
		}
		if err := l.replay(&r, condition, story, audio); err != nil {
			return r, err
		}
	}
	// Insert the gap at the quiet point after "actually", not inside a word.
	const cut = 730 * bytesPerMS
	if len(clean["car"]) <= cut {
		return r, errors.New("short car fixture")
	}
	paused := slices.Insert(slices.Clone(clean["car"]), cut, make([]byte, 400*bytesPerMS)...)
	gap := []probe{{"car", story[1].words, []reaction{{"atlas", "save", "The bag is in the car.", 1}}}}
	if err := l.replay(&r, "pause400", gap, map[string][]byte{"car": paused}); err != nil {
		return r, err
	}

	rng := rand.New(rand.NewPCG(7, 19))
	noise := make([]byte, 2000*bytesPerMS)
	for i := 0; i < len(noise); i += 2 {
		binary.LittleEndian.PutUint16(noise[i:], uint16(int16(math.Round(64*rng.NormFloat64()))))
	}
	controls := []probe{{"silence", "", nil}, {"noise", "", nil}}
	err := l.replay(&r, "controls", controls, map[string][]byte{"silence": make([]byte, len(noise)), "noise": noise})
	return r, err
}

func main() {
	_, source, _, _ := runtime.Caller(0)
	web := flag.String("web", filepath.Join(filepath.Dir(source), "..", "..", "web"), "path to the four synthetic lab WAVs")
	index := flag.Int("utterance", 1, "one-based lexical utterance index for each test-clean speaker")
	testClean := flag.String("test-clean", "", "LibriSpeech/test-clean directory, one utterance per speaker (loopback only, requires ffmpeg)")
	raw := flag.String("origin", "http://127.0.0.1:8179", "lab HTTPS or loopback origin")
	pause := flag.Int("pause", 1600, "end after this many ms of quiet (legacy 160)")
	flag.Parse()
	origin, err := originFor(*raw)
	if err != nil {
		log.Fatal(err)
	}
	if *pause < 20 || *pause > 3000 || flag.NArg() != 0 {
		log.Fatal("expected flags and a pause between 20 and 3000 ms")
	}
	client := &http.Client{Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	l := lab{client, origin, *pause}
	var result any
	if *testClean != "" {
		result, err = l.readSpeech(*testClean, *index)
	} else {
		result, err = l.run(*web)
	}
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		log.Fatal(err)
	}
}
