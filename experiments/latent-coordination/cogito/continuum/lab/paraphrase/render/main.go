// Command render sends each JSONL utterance through the voice lab's natural
// synthesizer and local microphone recognizer. Only audio crosses into ASR.
// Packets run unpaced. This measures transcripts, not conversational latency.
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	packetBytes = 80 * 32 // 80 ms, mono 16 kHz PCM16
	quietMS     = 1600
)

type result struct {
	Index      int    `json:"index"`
	Text       string `json:"text"`
	Recognizer string `json:"recognizer"`
}

type lab struct {
	origin, mind string
	client       *http.Client
}

func newLab(origin, mind string) (lab, error) {
	origin = strings.TrimSuffix(origin, "/")
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || origin != u.Scheme+"://"+u.Host ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return lab{}, errors.New("use a bare HTTPS or loopback HTTP origin without credentials")
	}
	if mind != "atlas" && mind != "lumen" && mind != "nova" {
		return lab{}, errors.New("use atlas, lumen or nova")
	}
	return lab{origin, mind, &http.Client{
		Timeout:       60 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (l lab) post(path, room, stream string, seq int, body []byte, dst any) error {
	req, err := http.NewRequest(http.MethodPost, l.origin+"/"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Origin", l.origin)
	req.Header.Set("X-Continuum", "1")
	if room != "" {
		req.Header.Set("X-Room", room)
	}
	switch path {
	case "speak":
		req.Header.Set("Content-Type", "application/json")
	case "start":
		req.Header.Set("X-Targets", l.mind)
		req.Header.Set("X-Input", "microphone")
		req.Header.Set("X-Recognition", "local")
	case "chunk", "finish":
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("X-Stream", stream)
		req.Header.Set("X-Sequence", strconv.Itoa(seq))
	}
	resp, err := l.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned HTTP %d", path, resp.StatusCode)
	}
	if wav, ok := dst.(*[]byte); ok {
		*wav, err = io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		return err
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(dst)
}

// Match checkmic and web/pcm.js. Each three 24 kHz input samples contribute
// two 16 kHz samples with weights 2:1 and 1:2 respectively.
func microphone(wav []byte) ([]byte, error) {
	le := binary.LittleEndian
	if len(wav) < 48 || len(wav)%2 != 0 || string(wav[:4]) != "RIFF" ||
		int(le.Uint32(wav[4:])) != len(wav)-8 || string(wav[8:16]) != "WAVEfmt " ||
		le.Uint32(wav[16:]) != 16 || le.Uint16(wav[20:]) != 1 || le.Uint16(wav[22:]) != 1 ||
		le.Uint32(wav[24:]) != 24000 || le.Uint16(wav[32:]) != 2 || le.Uint16(wav[34:]) != 16 ||
		string(wav[36:40]) != "data" || int(le.Uint32(wav[40:])) != len(wav)-44 {
		return nil, errors.New("expected a canonical 24 kHz mono PCM16 WAV")
	}
	raw := wav[44:]
	// Allow up to two seconds of trailing silence for VAD to finish.
	packets := ((len(raw)/3)*2 + 2000*32 + packetBytes - 1) / packetBytes
	if packets*80 > 60000 {
		return nil, errors.New("utterance too long for a single turn")
	}
	pcm := make([]byte, packets*packetBytes)
	sample := func(i int) int { return int(int16(le.Uint16(raw[i:]))) }
	for i, j := 0, 0; i+4 <= len(raw); i, j = i+6, j+4 {
		mid := sample(i + 2)
		le.PutUint16(pcm[j:], uint16(int16(math.Round(float64(2*sample(i)+mid)/3))))
		if i+6 <= len(raw) {
			le.PutUint16(pcm[j+2:], uint16(int16(math.Round(float64(2*sample(i+4)+mid)/3))))
		}
	}
	return pcm, nil
}

func (l lab) render(index int, text string) (out result, err error) {
	var session struct{ Room string }
	if err = l.post("open", "", "", 0, nil, &session); err != nil {
		return out, err
	}
	if session.Room == "" {
		return out, errors.New("missing room")
	}
	defer func() {
		err = errors.Join(err, l.post("close", session.Room, "", 0, nil, &struct{}{}))
	}()
	request, err := json.Marshal(map[string]any{"text": text, "mind": l.mind, "natural": true})
	if err != nil {
		return out, err
	}
	var wav []byte
	if err = l.post("speak", session.Room, "", 0, request, &wav); err != nil {
		return out, err
	}
	pcm, err := microphone(wav)
	if err != nil {
		return out, err
	}
	var start struct{ Stream string }
	if err = l.post("start", session.Room, "", 0, nil, &start); err != nil {
		return out, err
	}
	if start.Stream == "" {
		return out, errors.New("missing stream")
	}
	type update struct {
		Voiced, Final          bool
		Quiet, AudioMS         int
		Transcript, Recognizer string
	}
	seq := 0
	for len(pcm) > 0 {
		var p update
		if err = l.post("chunk", session.Room, start.Stream, seq, pcm[:packetBytes], &p); err != nil {
			return out, err
		}
		seq++
		if p.Final || p.AudioMS != seq*80 {
			return out, errors.New("unexpected chunk progression")
		}
		if p.Voiced && p.Quiet >= quietMS {
			break
		}
		pcm = pcm[packetBytes:]
	}
	var final update
	if err = l.post("finish", session.Room, start.Stream, seq, nil, &final); err != nil {
		return out, err
	}
	if !final.Final || final.AudioMS != seq*80 || final.Recognizer == "" {
		return out, errors.New("incomplete final response")
	}
	return result{index, final.Transcript, final.Recognizer}, nil
}

func (l lab) run(input io.Reader, output io.Writer) error {
	scan := bufio.NewScanner(input)
	enc := json.NewEncoder(output)
	for index := 1; scan.Scan(); index++ {
		var row struct{ Text string }
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil || strings.TrimSpace(row.Text) == "" {
			return fmt.Errorf("row %d: expected an object with non-empty text", index)
		}
		out, err := l.render(index, row.Text)
		if err != nil {
			return fmt.Errorf("row %d: %w", index, err)
		}
		if err := enc.Encode(out); err != nil {
			return err
		}
	}
	return scan.Err()
}

func main() {
	origin := flag.String("origin", "http://127.0.0.1:8179", "voice lab HTTPS or loopback HTTP origin")
	input := flag.String("input", "", "JSONL with a text field per utterance")
	mind := flag.String("mind", "atlas", "natural voice and listener")
	flag.Parse()
	if *input == "" || flag.NArg() != 0 {
		log.Fatal("supply -input and no positional arguments")
	}
	l, err := newLab(*origin, *mind)
	if err != nil {
		log.Fatal(err)
	}
	f, err := os.Open(*input)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	if err := l.run(f, os.Stdout); err != nil {
		log.Fatal(err)
	}
}
