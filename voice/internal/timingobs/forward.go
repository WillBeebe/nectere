package timingobs

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	"github.com/WillBeebe/nectere/v2/voicecli"
)

// EncodeNDJSON serializes neutral timing observation steps as NDJSON suitable
// for Nectere's public voicecli.RunTiming / voicecli.RunTimingEndpoint client.
func EncodeNDJSON(steps []Step) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, s := range steps {
		if err := enc.Encode(s); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// ForwardEndpoint encodes steps as NDJSON and streams them through Nectere's
// public voicecli.RunTimingEndpoint client (refusing redirects and preserving
// single-implementation continuation and checkpoint handling).
func ForwardEndpoint(ctx context.Context, hc *http.Client, endpointURL, token, task string, steps []Step, out io.Writer) error {
	raw, err := EncodeNDJSON(steps)
	if err != nil {
		return err
	}
	return voicecli.RunTimingEndpoint(ctx, hc, endpointURL, token, task, bytes.NewReader(raw), out)
}

// Forward encodes steps as NDJSON and streams them through Nectere's public
// voicecli.RunTiming client against {baseURL}/api/swarms/{swarmID}/voice-timing.
func Forward(ctx context.Context, hc *http.Client, baseURL, swarmID, token, task string, steps []Step, out io.Writer) error {
	raw, err := EncodeNDJSON(steps)
	if err != nil {
		return err
	}
	return voicecli.RunTiming(ctx, hc, baseURL, swarmID, token, task, bytes.NewReader(raw), out)
}
