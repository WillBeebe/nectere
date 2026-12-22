package replay

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

type pin struct{ Room, First, Version string }
type sample struct {
	Reached, Retained int
	Rooms             []pin
}

func decide(root fs.FS, game string, data sample, refs map[string][]memoria.Forecast) ([9]int, error) {
	var policy [9]int
	if len(data.Rooms) != 3 || data.Retained != data.Reached/12*12 {
		return policy, fmt.Errorf("incomplete %s data", game)
	}
	var arms [3]*memoria.Reader
	for i, label := range actions {
		p := data.Rooms[i]
		if p.Room != "branch_v1_"+game+"_"+label || p.Version == p.First {
			return policy, fmt.Errorf("unexpected %s pin", label)
		}
		for j, id := range []string{p.First, p.Version} {
			r, err := memoria.Open(root, p.Room, id)
			if err != nil {
				return policy, err
			}
			writers := data.Retained / 12
			if j == 0 {
				writers /= 2
			}
			for k := range 9 {
				q, err := r.Query(k/3, k%3)
				if err != nil {
					return policy, err
				}
				if len(refs[id]) != 9 || q.Writers != writers || q.Counts != refs[id][k].Counts || q.Probabilities != refs[id][k].Probabilities {
					return policy, fmt.Errorf("Fari and Go disagree for %s context %d", id, k)
				}
			}
			if j == 1 {
				arms[i] = r
			}
		}
		if i > 0 {
			if err := arms[0].Matched(arms[i]); err != nil {
				return policy, err
			}
		}
	}

	for k := range 9 {
		var support uint64
		var points [3]uint64
		for i, arm := range arms {
			q, err := arm.Query(k/3, k%3)
			if err != nil {
				return policy, err
			}
			support = uint64(q.Evidence) // Matched checked equal support above.
			points[i] = uint64(2*q.Counts[2] + q.Counts[1])
		}
		position, err := NewPosition(support, points[0], points[1], points[2])
		if err != nil {
			return policy, err
		}
		action, err := SelectBranch(position)
		if err != nil {
			return policy, err
		}
		policy[k] = int(action - ActionKeep)
	}
	return policy, nil
}

// Each writer names the same 12 observations in all three action rooms.
// Recreate the two historical publications without writing to the originals.
func publish(dir string, rows []row, data sample) error {
	if len(rows) != data.Reached || len(rows)/12*12 != data.Retained || data.Retained < 24 || len(data.Rooms) != 3 {
		return fmt.Errorf("training sample disagrees with pins")
	}
	batches := make([]memoria.Batch, len(rows)/12)
	for j := range batches {
		var keys [12][4]int
		for i := range keys {
			keys[i] = rows[12*j+i].key
		}
		raw, err := json.Marshal(keys)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(raw)
		batches[j].ID = fmt.Sprintf("batch_%x", digest[:24])
	}
	for a, p := range data.Rooms {
		for j := range batches {
			for i := range batches[j].Events {
				r := rows[12*j+i]
				batches[j].Events[i] = memoria.Event{A: r.key[2], B: r.key[3], Outcome: r.result[a] + 1}
			}
		}
		cut := len(batches) / 2
		previous := ""
		for j, span := range [][]memoria.Batch{batches[:cut], batches[cut:]} {
			version, err := memoria.Publish(dir, p.Room, previous, span)
			if err != nil {
				return err
			}
			if version != [2]string{p.First, p.Version}[j] {
				return fmt.Errorf("%s publication %d disagrees with pinned version", p.Room, j+1)
			}
			previous = version
		}
	}
	return nil
}

func readJSON(dir, name string, dst any) error {
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return err
	}
	if err = json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

// Decisions freezes both sets of actions before any evaluation log is read.
// When refit is true, reproduce the contributor registries from training data.
func Decisions(dir string, logs Logs, refit bool) (map[string][9]int, error) {
	var pins map[string]sample
	var refs map[string][]memoria.Forecast
	if err := readJSON(dir, "pins.json", &pins); err != nil {
		return nil, err
	}
	if err := readJSON(dir, "fari.json", &refs); err != nil {
		return nil, err
	}
	if len(pins) != len(games) || len(refs) != 12 {
		return nil, fmt.Errorf("expected two domains and twelve Fari snapshots")
	}
	rooms := filepath.Join(dir, "rooms")
	if refit {
		tmp, err := os.MkdirTemp("", "branch-replay-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(tmp)
		for i, game := range games {
			rows, err := logs.read(dir, i, true)
			if err != nil {
				return nil, err
			}
			if err := publish(tmp, rows, pins[game]); err != nil {
				return nil, fmt.Errorf("%s: %w", game, err)
			}
		}
		// Open the regenerated rooms and the archived rooms independently.
		for _, game := range games {
			if _, err := decide(os.DirFS(tmp), game, pins[game], refs); err != nil {
				return nil, err
			}
		}
	}
	out := map[string][9]int{}
	for _, game := range games {
		p, err := decide(os.DirFS(rooms), game, pins[game], refs)
		if err != nil {
			return nil, err
		}
		out[game] = p
	}
	return out, nil
}

func frozen(dir string, logs Logs) (map[string][9]int, error) {
	choices, err := Decisions(dir, logs, true)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(choices)
	if err != nil {
		return nil, err
	}
	saved, err := os.ReadFile(filepath.Join(dir, "decisions.json"))
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(append(data, '\n'), saved) {
		return nil, fmt.Errorf("branch decisions changed")
	}
	return choices, nil
}
