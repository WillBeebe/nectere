// Package transcriber sends a completed speech turn to an explicitly configured
// transcription service. Only the lab server should hold the bearer token.
package transcriber

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/netip"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	sampleRate  = 16000
	maxPCM      = 60 * sampleRate * 2
	maxResponse = 64 << 10
	maxText     = 1024 // The conversation panel accepts UTF-8 bytes.
)

var (
	errConfig = errors.New("invalid transcription configuration")
	errAudio  = errors.New("expected up to 60 seconds of mono PCM16 at 16 kHz")
	errRemote = errors.New("transcription unavailable")
)

// Client is safe for concurrent turns. It keeps no audio or transcript history.
type Client struct {
	endpoint string
	token    string
	model    string
	http     *http.Client
}

// New takes a complete multipart transcription endpoint, without adding a path.
// Use HTTPS except for local development. Omit model to use the service default.
func New(endpoint, token, model string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(endpoint, "?#") || !printable(endpoint) ||
		strings.HasSuffix(u.Host, ":") || token == "" || !printable(token) || !printable(model) {
		return nil, errConfig
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return nil, errConfig
		}
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	local := strings.EqualFold(u.Hostname(), "localhost") || ip.IsLoopback()
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return nil, errConfig
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 8
	tr.DisableCompression = true
	return &Client{
		endpoint: endpoint, token: token, model: model,
		http: &http.Client{
			Timeout:   15 * time.Second,
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func printable(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool { return r < '!' || r > '~' }) == -1
}

// Transcribe accepts little-endian mono signed PCM16 at 16 kHz. Each non-silent
// turn makes one request. An empty transcript means no speech was recognized.
func (c *Client) Transcribe(ctx context.Context, pcm []byte) (string, error) {
	if len(pcm) == 0 || len(pcm)%2 != 0 || len(pcm) > maxPCM {
		return "", errAudio
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	silent := true
	for _, b := range pcm {
		if b != 0 {
			silent = false
			break
		}
	}
	if silent {
		return "", nil
	}
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if form.WriteField("language", "en") != nil || form.WriteField("response_format", "json") != nil ||
		(c.model != "" && form.WriteField("model", c.model) != nil) {
		return "", errRemote
	}
	part, err := form.CreatePart(textproto.MIMEHeader{
		"Content-Disposition": {`form-data; name="file"; filename="turn.wav"`},
		"Content-Type":        {"audio/wav"},
	})
	if err != nil {
		return "", errRemote
	}
	header := waveHeader(uint32(len(pcm)))
	if _, err := part.Write(header[:]); err != nil {
		return "", errRemote
	}
	if _, err := part.Write(pcm); err != nil || form.Close() != nil {
		return "", errRemote
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, &body)
	if err != nil {
		return "", errRemote
	}
	req.GetBody = nil // This metered upload must not be replayed.
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", errRemote
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", errRemote
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil || len(raw) > maxResponse || !utf8.Valid(raw) {
		return "", errRemote
	}
	var result struct {
		Text *string `json:"text"`
	}
	if json.Unmarshal(raw, &result) != nil || result.Text == nil {
		return "", errRemote
	}
	text := strings.Join(strings.Fields(*result.Text), " ")
	if len(text) > maxText || strings.ContainsRune(text, utf8.RuneError) || strings.IndexFunc(text, unicode.IsControl) >= 0 {
		return "", errRemote
	}
	return text, nil
}

func waveHeader(size uint32) (h [44]byte) {
	le := binary.LittleEndian
	copy(h[:], "RIFF")
	le.PutUint32(h[4:], size+36)
	copy(h[8:], "WAVEfmt ")
	le.PutUint32(h[16:], 16)
	le.PutUint16(h[20:], 1) // Linear PCM
	le.PutUint16(h[22:], 1) // Mono
	le.PutUint32(h[24:], sampleRate)
	le.PutUint32(h[28:], sampleRate*2)
	le.PutUint16(h[32:], 2)
	le.PutUint16(h[34:], 16)
	copy(h[36:], "data")
	le.PutUint32(h[40:], size)
	return h
}
