// Package replay verifies the branch study using the saved Fari forecasts.
package replay

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var games = [...]string{"chess", "checkers"}
var actions = [...]string{"base", "leader", "runner"}
var stages = [...]string{"early", "middle", "late"}

const (
	attempts  = 12000
	capVisits = 4096
	critical  = 2.65
)

type row struct {
	key                           [4]int // seed, seat, stage, tactical signal
	result, extra, capped         [3]int
	full, probe, reference, other int
}

func parse(line string, previous, limit int) (row, error) {
	var v [15]int
	fields := strings.Fields(line)
	if len(fields) != len(v) {
		return row{}, fmt.Errorf("expected 15 fields")
	}
	for i, s := range fields {
		x, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return row{}, err
		}
		v[i] = int(x)
	}
	r := row{
		key: [4]int(v[:4]), result: [3]int(v[4:7]), full: v[7],
		extra: [3]int{0, v[8], v[9]}, capped: [3]int{0, v[10], v[11]},
		probe: v[12], reference: v[13], other: v[14],
	}
	if v[0] <= previous || v[0] >= limit || uint(v[1]) > 1 || uint(v[2]) > 2 || uint(v[3]) > 2 {
		return row{}, fmt.Errorf("invalid or unordered key %v", r.key)
	}
	if r.probe < 2 || r.reference < 2 || uint(r.full+1) > 2 || uint(r.other+1) > 2 || uint(r.result[0]+1) > 2 {
		return row{}, fmt.Errorf("invalid cost or outcome")
	}
	for i := 1; i <= 2; i++ {
		if r.result[i] != r.result[0] && r.result[i] != r.other || r.extra[i] < 1 || r.extra[i] > capVisits || uint(r.capped[i]) > 1 ||
			r.capped[i] == 1 && (r.extra[i] != capVisits || r.result[i] != r.result[0]) {
			return row{}, fmt.Errorf("invalid %s extension", actions[i])
		}
	}
	return r, nil
}

// Logs contains the fresh simulator output directory, or is empty for frozen gzip inputs.
type Logs string

func (logs Logs) read(dir string, index int, training bool) ([]row, error) {
	name, start, n := "test", 4300000, attempts
	if training {
		name, start, n = "train", 4100000, 20000
	}
	start += 1000000 * index
	file := name + strconv.Itoa(index)
	if logs == "" {
		file = filepath.Join(dir, file+".txt.gz")
	} else {
		file = filepath.Join(string(logs), file)
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var src io.Reader = f
	if logs == "" {
		zr, err := gzip.NewReader(f)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		src = zr
	}
	lines := bufio.NewScanner(src)
	out := make([]row, 0, n)
	last := start - 1
	for lines.Scan() {
		r, err := parse(lines.Text(), last, start+n)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", file, len(out)+1, err)
		}
		last = r.key[0]
		out = append(out, r)
	}
	if err := lines.Err(); err != nil {
		return nil, err
	}
	if len(out) < 2 {
		return nil, fmt.Errorf("%s: too few pairs", file)
	}
	return out, nil
}
