package modelguide

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nexum/v3/nex"
)

const EvidenceDomain = "nectere/model-guide/outcome/v1"

// Observation is a projection of a committed lease. Neither prompts, answers,
// paths, task titles, nor provider-specific account identities are retained.
type Observation struct {
	Head        string `json:"head"`
	Generation  uint64 `json:"generation"`
	Guide       string `json:"guide"`
	Revision    string `json:"revision"`
	Work        Work   `json:"work"`
	Score       int    `json:"score"`
	BriefDigest string `json:"brief_sha256"`
	Outcome     string `json:"outcome"`
	Completed   bool   `json:"completed"`
	Mixed       bool   `json:"mixed_model,omitempty"`
}

type Evidence struct {
	Author    nex.Public  `json:"author"`
	Record    Observation `json:"record"`
	Signature []byte      `json:"signature"`
}

type Signer interface {
	SignDomain(string, any) ([]byte, error)
}

func (e Evidence) Verify() error {
	r := e.Record
	if r.Head == "" || r.Generation == 0 || !policy.ValidID(r.Guide) || len(r.Revision) != 64 || len(r.BriefDigest) != 64 || !r.Work.Valid() || r.Score < 0 || r.Score > 100 {
		return fmt.Errorf("invalid guide observation")
	}
	switch r.Outcome {
	case "accept", "reject", "incomplete", "breach", "approve", "dissent":
	default:
		return fmt.Errorf("invalid resolution %q", r.Outcome)
	}
	return nex.Verify(e.Author, EvidenceDomain, r, e.Signature)
}

// Record publishes a complete, immutable receipt. Journal recovery can retry
// the same publication. A second opinion about the same head cannot replace it.
func Record(root string, r Observation, author nex.Public, sign Signer) error {
	sig, err := sign.SignDomain(EvidenceDomain, r)
	if err != nil {
		return err
	}
	e := Evidence{author, r, sig}
	if err = e.Verify(); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	dir := filepath.Join(root, "model-guides")
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file := filepath.Join(dir, policy.Digest(r.Head)+".guide.json")
	tmp, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	ce := tmp.Close()
	if err != nil {
		return err
	}
	if ce != nil {
		return ce
	}
	if err = os.Link(tmp.Name(), file); os.IsExist(err) {
		prev, readErr := os.ReadFile(file)
		if readErr != nil {
			return readErr
		}
		var saved Evidence
		if json.Unmarshal(prev, &saved) == nil && saved.Author.ID() == author.ID() && saved.Record.Head == r.Head && saved.Verify() == nil {
			return nil
		}
		return fmt.Errorf("invalid existing observation for %s", r.Head)
	}
	return err
}

// WalkEvidence only considers dedicated receipts. Pin is a trusted coordinator
// ID when importing another operator's evidence. An unpinned input directory
// must be controlled by the local operator.
func WalkEvidence(root, pin string, visit func(Observation) error) error {
	seen := make(map[string]string)
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".guide.json") || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() > 16384 {
			return fmt.Errorf("%s: oversized evidence", path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var e Evidence
		if err := json.Unmarshal(data, &e); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if err := e.Verify(); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if pin != "" && e.Author.ID() != pin {
			return fmt.Errorf("%s: unexpected coordinator identity", path)
		}
		digest := nex.Hash(e)
		if prev, ok := seen[e.Record.Head]; ok {
			if prev != digest {
				return fmt.Errorf("%s: conflicting observation", path)
			}
			return nil
		}
		seen[e.Record.Head] = digest
		return visit(e.Record)
	})
}
