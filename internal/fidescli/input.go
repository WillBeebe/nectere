package fidescli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidesjson"
	"github.com/WillBeebe/nexum/v3/nex"
)

type budget int64

func (b *budget) read(path string, dst any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, int64(*b)+1))
	if err != nil {
		return err
	}
	*b -= budget(len(raw))
	if *b < 0 {
		return errors.New("combined input exceeds 32 MiB")
	}
	return decode(raw, dst)
}

func decode(data []byte, dst any) error {
	switch dst.(type) {
	case *fides.Standing, *fides.Publication, *fides.IdentityBinding, *fides.CompletenessAttestation:
		return fidesjson.Decode(data, dst)
	}
	if err := fidesjson.Validate(data); err != nil {
		return err
	}
	if batch, ok := dst.(*handoffs); ok {
		return batch.parse(data)
	}
	return strictObject(data, dst)
}

func strictObject(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) || d.Decode(dst) != nil {
		return errors.New("expected a JSON object with known fields")
	}
	return nil
}

type handoffs []nex.TaskHandoffV3

// A Nexum handoff, nex_proof_export's structured content and dag-ctl swarm
// verify --raw carry the same signed object in different wrappers. Never
// import pins, verification flags or child swarms from the wrapper.
func (hs *handoffs) parse(data []byte) error {
	var src struct {
		Task     json.RawMessage `json:"task"`
		Handoffs []struct {
			Handoff json.RawMessage `json:"handoff"`
		} `json:"task_handoffs"`
		Items []struct {
			Kind   string `json:"kind"`
			Export string `json:"export_json"`
		} `json:"items"`
	}
	if json.Unmarshal(data, &src) != nil || (src.Handoffs != nil && src.Items != nil) {
		return errors.New("invalid proof export")
	}
	if src.Task != nil {
		var h nex.TaskHandoffV3
		if err := strictObject(data, &h); err != nil {
			return err
		}
		*hs = append(*hs, h)
		return nil
	}
	for _, item := range src.Handoffs {
		var h nex.TaskHandoffV3
		if err := strictObject(item.Handoff, &h); err != nil {
			return err
		}
		*hs = append(*hs, h)
	}
	for _, item := range src.Items {
		if item.Kind != "task_handoff" && item.Kind != "task_handoff_v3" {
			continue
		}
		var h nex.TaskHandoffV3
		if err := decode([]byte(item.Export), &h); err != nil {
			return errors.New("invalid or missing handoff export_json; use swarm verify --raw")
		}
		*hs = append(*hs, h)
	}
	if len(*hs) == 0 {
		return errors.New("expected a Nexum handoff or a Nectere export with top-level handoffs")
	}
	return nil
}
