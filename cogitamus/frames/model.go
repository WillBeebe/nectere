// Package frames runs a frozen token-shift network for operation and span
// prediction. Callers own the vocabulary, label mapping and decision policy.
package frames

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

const (
	magic     = 0x31474f43 // COG1, little endian
	classes   = 15
	roles     = 5
	maxTokens = 32
	maxParams = 64 << 20
)

var dilations = [...]int{1, 1, 2, 4, 1, 2, 4, 8}

type linear struct {
	weights, bias []float32 // weights are row-major [output, input]
}

type block struct {
	up, down linear
}

// Model is immutable after Load and safe for concurrent prediction.
type Model struct {
	width, hidden, count int
	embedding            []float32
	blocks               [len(dilations)]block
	op, tag              linear
}

// Load reads a COG1 checkpoint. Its eight little-endian uint32 fields are
// magic, vocabulary size, width, hidden size, layers, classes, roles and
// max tokens. The remaining bytes are float32 embeddings, block projections,
// operation head and tag head. Each projection includes its own bias.
func Load(path string) (*Model, error) {
	return load(path, false)
}

// LoadBillion opts into the 529-token, 3584-wide COG1 network with a hidden
// width of 17408. It requires a 64-bit process and approximately 4 GB of RAM
// for the weights. Other architectures must use Load and its smaller limit.
func LoadBillion(path string) (*Model, error) {
	return load(path, true)
}

// Validate the complete header and file size before allocating the weights.
func parameterCount(header [8]uint32, size int64, billion bool) (int64, error) {
	vocab, d, h := int64(header[1]), int64(header[2]), int64(header[3])
	if header[0] != magic || header[4] != uint32(len(dilations)) || header[5] != classes ||
		header[6] != roles || header[7] != maxTokens {
		return 0, errors.New("frames: unsupported checkpoint header")
	}
	// Bound each dimension before multiplication.
	if vocab < 2 || vocab > maxParams || d < 4 || d%4 != 0 || d > maxParams || h < 1 || h > maxParams {
		return 0, errors.New("frames: invalid model dimensions")
	}
	n := vocab*d + int64(len(dilations))*(2*d*h+h+d) + (classes+roles)*(d+1)
	if billion {
		if vocab != 529 || d != 3584 || h != 17408 || n != 1_000_379_924 {
			return 0, errors.New("frames: unsupported billion-parameter architecture")
		}
	} else if n > maxParams {
		return 0, errors.New("frames: invalid checkpoint size")
	}
	if size != int64(binary.Size(header))+4*n || 4*n > math.MaxInt {
		return 0, errors.New("frames: invalid checkpoint size")
	}
	return n, nil
}

func load(path string, billion bool) (*Model, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	var header [8]uint32
	if err := binary.Read(f, binary.LittleEndian, &header); err != nil {
		return nil, fmt.Errorf("frames: reading header: %w", err)
	}
	n, err := parameterCount(header, info.Size(), billion)
	if err != nil {
		return nil, err
	}
	vocab, d, h := int64(header[1]), int64(header[2]), int64(header[3])
	data := make([]float32, n)
	var buf [64 << 10]byte
	for offset := 0; offset < len(data); {
		chunk := buf[:min(len(buf), (len(data)-offset)*4)]
		if _, err := io.ReadFull(f, chunk); err != nil {
			return nil, fmt.Errorf("frames: reading parameters: %w", err)
		}
		for len(chunk) > 0 {
			bits := binary.LittleEndian.Uint32(chunk)
			if bits&0x7f800000 == 0x7f800000 {
				return nil, fmt.Errorf("frames: non-finite parameter %d", offset)
			}
			data[offset] = math.Float32frombits(bits)
			offset++
			chunk = chunk[4:]
		}
	}
	take := func(size int64) []float32 {
		part := data[:size:size]
		data = data[size:]
		return part
	}
	projection := func(in, out int64) linear {
		return linear{weights: take(in * out), bias: take(out)}
	}
	m := &Model{width: int(d), hidden: int(h), count: int(n), embedding: take(vocab * d)}
	for i := range m.blocks {
		m.blocks[i] = block{up: projection(d, h), down: projection(h, d)}
	}
	m.op = projection(d, classes)
	m.tag = projection(d, roles)
	return m, nil
}

// Parameters counts every stored scalar, including the reserved padding row.
func (m *Model) Parameters() int { return m.count }

// Predict takes 1–32 unpadded vocabulary IDs. It returns an operation index,
// one role index per token and the winning operation's softmax score.
// Confidence does not include uncertainty in the selected spans.
func (m *Model) Predict(ids []int) (op int, tags []int, confidence float64, err error) {
	if m == nil || m.width == 0 || len(ids) < 1 || len(ids) > maxTokens {
		return 0, nil, 0, errors.New("frames: invalid model or token count")
	}
	n, d := len(ids), m.width
	x := make([]float32, n*d)
	for i, id := range ids {
		if id < 1 || id >= len(m.embedding)/d {
			return 0, nil, 0, fmt.Errorf("frames: invalid token ID at position %d", i)
		}
		copy(x[i*d:], m.embedding[id*d:(id+1)*d])
	}
	z := make([]float32, len(x))
	shifted := make([]float32, len(x))
	hidden := make([]float32, n*m.hidden)
	for i, gap := range dilations {
		normalize(z, x, d)
		// Move a quarter of the channels in each direction. Each call
		// resets both boundaries so shorter utterances never wrap around.
		clear(shifted)
		q := d / 4
		for t := range n {
			row := shifted[t*d : (t+1)*d]
			if t >= gap {
				copy(row[:q], z[(t-gap)*d:])
			}
			if t+gap < n {
				copy(row[q:2*q], z[(t+gap)*d+q:])
			}
			copy(row[2*q:], z[t*d+2*q:])
		}
		m.blocks[i].up.apply(hidden, shifted, d)
		for j, v := range hidden {
			hidden[j] = max(0, v)
		}
		m.blocks[i].down.apply(z, hidden, m.hidden)
		for j, v := range z {
			x[j] += v
		}
	}
	normalize(z, x, d)
	mean := make([]float32, d)
	for t := range n {
		for j, v := range z[t*d : (t+1)*d] {
			mean[j] += v
		}
	}
	for i := range mean {
		mean[i] /= float32(n)
	}
	var logits [classes]float32
	m.op.apply(logits[:], mean, d)
	op, err = argmax(logits[:])
	if err != nil {
		return 0, nil, 0, err
	}
	var sum float64
	for _, v := range logits {
		sum += math.Exp(float64(v) - float64(logits[op]))
	}
	scores := make([]float32, n*roles)
	m.tag.apply(scores, z, d)
	tags = make([]int, n)
	for i := range n {
		tags[i], err = argmax(scores[i*roles : (i+1)*roles])
		if err != nil {
			return 0, nil, 0, err
		}
	}
	return op, tags, 1 / sum, nil
}

func normalize(dst, x []float32, d int) {
	for pos := 0; pos < len(x); pos += d {
		row := x[pos : pos+d]
		var sum float64
		for _, v := range row {
			sum += float64(v) * float64(v)
		}
		scale := float32(1 / math.Sqrt(sum/float64(d)+1e-5))
		for j, v := range row {
			dst[pos+j] = scale * v
		}
	}
}

func argmax(scores []float32) (int, error) {
	best := 0
	for i, v := range scores {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return 0, errors.New("frames: non-finite prediction")
		}
		if v > scores[best] {
			best = i
		}
	}
	return best, nil
}

func (l linear) apply(dst, x []float32, in int) {
	// Reuse each weight row across the sequence while it is cache-resident.
	for i, bias := range l.bias {
		w := l.weights[i*in : (i+1)*in]
		for j, k := 0, i; j < len(x); j, k = j+in, k+len(l.bias) {
			dst[k] = dot(w, x[j:j+in]) + bias
		}
	}
}

func dot(w, x []float32) float32 {
	// Independent accumulators shorten the dependency chain in each row.
	var a, b, c, d, e, f, g, h float32
	for len(w) >= 8 {
		_ = x[7]
		a += w[0] * x[0]
		b += w[1] * x[1]
		c += w[2] * x[2]
		d += w[3] * x[3]
		e += w[4] * x[4]
		f += w[5] * x[5]
		g += w[6] * x[6]
		h += w[7] * x[7]
		w, x = w[8:], x[8:]
	}
	for j, v := range w {
		a += v * x[j]
	}
	return ((a + b) + (c + d)) + ((e + f) + (g + h))
}
