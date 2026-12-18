package farirecord

import (
	"bytes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

// A fixed authenticated header precedes a sparse index of end offsets and
// individually sealed JSON frames. This allows polling a busy recording
// without decrypting the entire conversation on every request.
type header struct {
	Magic [4]byte
	Salt  [16]byte
	ID    [16]byte // separate recordings even if a client reuses its salt
	Count uint32
	Size  uint32
	Flags byte
}

const (
	writing           = 1
	full              = 2
	failed            = 4
	magic             = "NFR1"
	privateDir        = "fari-recordings"
	headerBytes       = 4 + 16 + 16 + 4 + 4 + 1
	onDiskHeader      = headerBytes + 12 + 32 + 16 // GCM nonce, encrypted tip, tag over header and tip
	dataStart         = onDiskHeader + 4*maxFrames
	verifyBatchFrames = 64
	maxPooledBuf      = 2 * pageBytes
)

var (
	digestPrefix      = []byte("nectere/fari-record/v1\n")
	tokensArrayPrefix = []byte(`"tokens":[`)
	readBufPool       sync.Pool // *[]byte
	jsonBufPool       sync.Pool // *bytes.Buffer
)

func getReadBuf(n int) (*[]byte, []byte) {
	if n <= 0 {
		return nil, nil
	}
	if p, ok := readBufPool.Get().(*[]byte); ok {
		if cap(*p) >= n {
			return p, (*p)[:n]
		}
		// Keep discarding undersized buffers without mutating unrelated pools.
	}
	b := make([]byte, n)
	return &b, b
}

func putReadBuf(p *[]byte) {
	if p == nil {
		return
	}
	b := *p
	clear(b[:cap(b)])
	if cap(b) <= maxPooledBuf {
		*p = b[:cap(b)]
		readBufPool.Put(p)
	}
}

func getJSONBuf() *bytes.Buffer {
	if buf, ok := jsonBufPool.Get().(*bytes.Buffer); ok {
		buf.Reset()
		return buf
	}
	return new(bytes.Buffer)
}

func putJSONBuf(buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	b := buf.Bytes()
	clear(b[:cap(b)])
	buf.Reset()
	if buf.Cap() <= maxPooledBuf {
		jsonBufPool.Put(buf)
	}
}

func appendHeader(dst []byte, h header) []byte {
	dst = append(dst, h.Magic[:]...)
	dst = append(dst, h.Salt[:]...)
	dst = append(dst, h.ID[:]...)
	dst = binary.BigEndian.AppendUint32(dst, h.Count)
	dst = binary.BigEndian.AppendUint32(dst, h.Size)
	return append(dst, h.Flags)
}

func decodeHeader(raw []byte) header {
	var h header
	copy(h.Magic[:], raw[0:4])
	copy(h.Salt[:], raw[4:20])
	copy(h.ID[:], raw[20:36])
	h.Count = binary.BigEndian.Uint32(raw[36:40])
	h.Size = binary.BigEndian.Uint32(raw[40:44])
	h.Flags = raw[44]
	return h
}

type logFile struct {
	f        *os.File
	swarm    [32]byte
	header   header
	tip      [32]byte
	dev      uint64
	ino      uint64
	fileSize int64
	hash     hash.Hash
}

// Use directory descriptors for every operation inside the configured data
// directory, including removal. Reject links, special files and shared modes.
func (r *Recorder) directory(create bool) (int, error) {
	if r.dir == "" {
		return -1, ErrUnavailable
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	base, err := unix.Open(r.dir, flags, 0)
	if err != nil {
		return -1, ErrUnavailable
	}
	defer unix.Close(base)
	if create {
		if err := unix.Mkdirat(base, privateDir, 0700); err != nil && err != unix.EEXIST {
			return -1, ErrUnavailable
		}
	}
	dir, err := unix.Openat(base, privateDir, flags, 0)
	if err == unix.ENOENT {
		return -1, os.ErrNotExist
	}
	if err != nil {
		return -1, ErrUnavailable
	}
	var st unix.Stat_t
	if unix.Fstat(dir, &st) != nil || int(st.Uid) != os.Geteuid() || st.Mode&0777 != 0700 {
		unix.Close(dir)
		return -1, ErrUnavailable
	}
	return dir, nil
}

func name(id string) string { return fmt.Sprintf("%x.nfr", sha256.Sum256([]byte(id))) }

func (r *Recorder) file(id string, mode int) (*logFile, error) {
	if id == "" {
		return nil, ErrUnavailable
	}
	dir, err := r.directory(mode&unix.O_CREAT != 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	fd, err := unix.Openat(dir, name(id), mode|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if err == unix.ENOENT {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, ErrUnavailable
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0777 != 0600 || int(st.Uid) != os.Geteuid() || st.Nlink != 1 {
		unix.Close(fd)
		return nil, ErrUnavailable
	}
	if mode&unix.O_RDWR != 0 && unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil {
		unix.Close(fd)
		return nil, ErrActive
	}
	return &logFile{
		f:        os.NewFile(uintptr(fd), name(id)),
		swarm:    sha256.Sum256([]byte(id)),
		dev:      uint64(st.Dev),
		ino:      uint64(st.Ino),
		fileSize: st.Size,
	}, nil
}

func (r *Recorder) unlink(id string, f *os.File) error {
	dir, err := r.directory(false)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	var a, b unix.Stat_t
	if unix.Fstat(int(f.Fd()), &a) != nil || unix.Fstatat(dir, name(id), &b, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		a.Dev != b.Dev || a.Ino != b.Ino || unix.Unlinkat(dir, name(id), 0) != nil {
		return ErrUnavailable
	}
	return nil
}

func (l *logFile) save(a cipher.AEAD) error {
	var rawBuf [onDiskHeader]byte
	var aadBuf [32 + headerBytes]byte
	raw := appendHeader(rawBuf[:0], l.header)
	aad := append(append(aadBuf[:0], l.swarm[:]...), raw...)
	raw = a.Seal(raw, nil, l.tip[:], aad)
	if _, err := l.f.WriteAt(raw, 0); err != nil {
		return ErrUnavailable
	}
	return nil
}

func (r *Recorder) open(id string, a cipher.AEAD, exclusive bool) (*logFile, error) {
	mode := unix.O_RDONLY
	if exclusive {
		mode = unix.O_RDWR
	}
	l, err := r.file(id, mode)
	if err != nil {
		return nil, err
	}
	var raw [onDiskHeader]byte
	_, err = l.f.ReadAt(raw[:], 0)
	if err == nil && a != nil {
		var aadBuf [32 + headerBytes]byte
		aad := append(append(aadBuf[:0], l.swarm[:]...), raw[:headerBytes]...)
		_, err = a.Open(l.tip[:0], nil, raw[headerBytes:], aad)
	}
	if err == nil {
		l.header = decodeHeader(raw[:])
	}
	h := l.header
	if err != nil || string(h.Magic[:]) != magic || h.Count > maxFrames || h.Size > maxBytes ||
		h.Flags&^(writing|failed|full) != 0 || l.fileSize != dataStart+int64(h.Size) {
		l.f.Close()
		return nil, ErrLocked
	}
	return l, nil
}

// checkSnapshot re-verifies inode identity, permissions, and append-only header
// progression while Verify holds lk.disk.RLock between batches.
func (l *logFile) checkSnapshot(a cipher.AEAD, snap header) error {
	var st unix.Stat_t
	if unix.Fstat(int(l.f.Fd()), &st) != nil ||
		uint64(st.Dev) != l.dev || uint64(st.Ino) != l.ino ||
		st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0777 != 0600 ||
		int(st.Uid) != os.Geteuid() || st.Nlink != 1 {
		return ErrLocked
	}
	var raw [onDiskHeader]byte
	if _, err := l.f.ReadAt(raw[:], 0); err != nil {
		return ErrLocked
	}
	var aadBuf [32 + headerBytes]byte
	aad := append(append(aadBuf[:0], l.swarm[:]...), raw[:headerBytes]...)
	var tip [32]byte
	if _, err := a.Open(tip[:0], nil, raw[headerBytes:], aad); err != nil {
		return ErrLocked
	}
	cur := decodeHeader(raw[:])
	if string(cur.Magic[:]) != magic || cur.ID != snap.ID || cur.Salt != snap.Salt ||
		cur.Count > maxFrames || cur.Size > maxBytes || cur.Flags&^(writing|failed|full) != 0 ||
		cur.Count < snap.Count || cur.Size < snap.Size ||
		st.Size != dataStart+int64(cur.Size) {
		return ErrLocked
	}
	return nil
}

// startLogLocked opens or creates the recording log. When it returns err == nil,
// lk.disk is write-locked so the caller can publish r.sessions[id] before
// Status/Read can observe Flags=writing.
func (r *Recorder) startLogLocked(id string, lk *idLock, a cipher.AEAD, salt []byte, context *Frame) (*logFile, error) {
	lk.disk.Lock()
	l, err := r.open(id, a, true)
	if errors.Is(err, os.ErrNotExist) {
		l, err = r.file(id, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL)
		if err != nil {
			lk.disk.Unlock()
			return nil, err
		}
		copy(l.header.Magic[:], magic)
		copy(l.header.Salt[:], salt)
		rand.Read(l.header.ID[:])
		if l.f.Truncate(dataStart) != nil {
			l.f.Close()
			lk.disk.Unlock()
			return nil, ErrUnavailable
		}
	} else if err != nil {
		lk.disk.Unlock()
		return nil, err
	} else if !bytes.Equal(l.header.Salt[:], salt) {
		err = ErrLocked
	} else if l.header.Flags&full != 0 {
		err = ErrFull
	} else if l.header.Flags != 0 {
		err = ErrFailed
	} else {
		// Never append to a damaged prefix. Release lk.disk during verification;
		// lk.control and LOCK_EX prevent any concurrent mutation of id.
		lk.disk.Unlock()
		err = l.verify(a)
		lk.disk.Lock()
	}
	if err == nil {
		l.header.Flags = writing
		if context != nil {
			var rec record
			rec, err = l.encode(a, *context)
			if err == nil {
				err = l.appendNoSave(rec)
			}
			if err != nil {
				l.header.Flags = failed
				if errors.Is(err, ErrFull) {
					l.header.Flags = full
				}
			}
		}
		if l.save(a) != nil || l.f.Sync() != nil {
			err = ErrUnavailable
		}
	}
	if err != nil {
		l.f.Close()
		lk.disk.Unlock()
		return nil, err
	}
	return l, nil
}

// Bind a frame to its recording and one-based position. The 0xff marker
// separates this associated data from any valid header.
func (l *logFile) appendAAD(dst []byte, n uint32) []byte {
	h := l.header
	h.Count, h.Size, h.Flags = n, 0, 0xff
	dst = append(dst, l.swarm[:]...)
	return appendHeader(dst, h)
}

func marshalFrameInto(buf *bytes.Buffer, f Frame) ([]byte, error) {
	buf.Reset()
	// Keep default EscapeHTML=true so the encoded bytes match json.Marshal
	// identically once the single trailing newline written by Encode is stripped.
	if err := json.NewEncoder(buf).Encode(f); err != nil {
		b := buf.Bytes()
		clear(b[:cap(b)])
		buf.Reset()
		return nil, err
	}
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return b, nil
}

// Frame commitments use Go's encoding/json spelling, with Hash omitted.
// Sequence starts at one and Previous is 64 lowercase hex digits (all
// zeroes for genesis). The swarm component is a fixed-width binary digest.
func (l *logFile) digestWith(h hash.Hash, buf *bytes.Buffer, f Frame) [32]byte {
	f.Hash = ""
	raw, _ := marshalFrameInto(buf, f)
	h.Reset()
	h.Write(digestPrefix)
	h.Write(l.swarm[:])
	h.Write(raw)
	clear(raw)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

func (l *logFile) digest(f Frame) [32]byte {
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	return l.digestWith(sha256.New(), buf, f)
}

type record struct {
	body []byte
	tip  [32]byte
}

func (l *logFile) encode(a cipher.AEAD, f Frame) (record, error) {
	if l.hash == nil {
		l.hash = sha256.New()
	}
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	f.Sequence = int(l.header.Count) + 1
	var hexBuf [64]byte
	hex.Encode(hexBuf[:], l.tip[:])
	f.Previous = string(hexBuf[:])
	tip := l.digestWith(l.hash, buf, f)
	hex.Encode(hexBuf[:], tip[:])
	f.Hash = string(hexBuf[:])
	data, err := marshalFrameInto(buf, f)
	if err != nil || len(data) > 2*pageBytes {
		return record{}, ErrFailed
	}
	var aadBuf [32 + headerBytes]byte
	body := a.Seal(nil, nil, data, l.appendAAD(aadBuf[:0], l.header.Count+1))
	clear(data)
	return record{body, tip}, nil
}

func (l *logFile) appendNoSave(rec record) error {
	h := l.header
	if h.Count >= maxFrames || len(rec.body) > maxBytes-int(h.Size) {
		return ErrFull
	}
	if _, err := l.f.WriteAt(rec.body, dataStart+int64(h.Size)); err != nil {
		return ErrUnavailable
	}
	h.Size += uint32(len(rec.body))
	var idxBuf [4]byte
	binary.BigEndian.PutUint32(idxBuf[:], h.Size)
	if _, err := l.f.WriteAt(idxBuf[:], onDiskHeader+4*int64(h.Count)); err != nil {
		return ErrUnavailable
	}
	h.Count++
	l.header = h
	l.tip = rec.tip
	if h.Count == maxFrames || h.Size == maxBytes {
		return ErrFull
	}
	return nil
}

type pageBatch struct {
	ends       [4 * (pageFrames + 2)]byte
	first      int
	after      int
	count      int
	n          int
	want       int
	batchStart uint32
	batchEnd   uint32
	buf        *[]byte
	data       []byte
}

func clampLimit(limit int) int {
	if limit == 0 {
		return pageFrames
	}
	if limit < 1 {
		return 1
	}
	if limit > pageFrames {
		return pageFrames
	}
	return limit
}

// readBatch reads index entries and a single coalesced ciphertext range for up
// to limit frames (plus the preceding boundary frame when needBoundary is true).
func (l *logFile) readBatch(a cipher.AEAD, after, limit int, needBoundary bool) (pageBatch, error) {
	count := int(l.header.Count)
	if after < 0 || after > count {
		return pageBatch{}, ErrLocked
	}
	if after == count {
		return pageBatch{}, nil
	}
	limit = clampLimit(limit)
	first := after
	if needBoundary {
		first = max(0, after-1)
	}
	n := min(limit, count-after) + after - first
	var b pageBatch
	skip := max(0, first-1)
	idx := 4 * (1 + skip - first)
	if _, err := l.f.ReadAt(b.ends[idx:4*(n+1)], onDiskHeader+int64(4*skip)); err != nil {
		return pageBatch{}, ErrLocked
	}
	batchStart := binary.BigEndian.Uint32(b.ends[:4])
	start := batchStart
	pageStart := batchStart
	wantCount := 0
	accepted := 0
	overhead := a.Overhead()
	for i := range n {
		seq := first + i + 1
		end := binary.BigEndian.Uint32(b.ends[4*(i+1):])
		size := int(end) - int(start)
		if end < start || end > l.header.Size || size < overhead || size > 2*pageBytes+overhead || seq == count && end != l.header.Size {
			return pageBatch{}, ErrLocked
		}
		if wantCount > 0 && end-pageStart > pageBytes {
			break
		}
		if seq > after {
			wantCount++
		} else {
			pageStart = end
		}
		start = end
		accepted++
	}
	if start > batchStart {
		b.buf, b.data = getReadBuf(int(start - batchStart))
		if _, err := l.f.ReadAt(b.data, dataStart+int64(batchStart)); err != nil {
			putReadBuf(b.buf)
			return pageBatch{}, ErrLocked
		}
	}
	b.first = first
	b.after = after
	b.count = count
	b.n = accepted
	b.want = wantCount
	b.batchStart = batchStart
	b.batchEnd = start
	return b, nil
}

func (l *logFile) decodePageBatch(a cipher.AEAD, b pageBatch) ([]Frame, bool, error) {
	if b.n == 0 {
		putReadBuf(b.buf)
		return nil, false, nil
	}
	defer putReadBuf(b.buf)
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	h := sha256.New()
	frames := make([]Frame, 0, b.want)
	var parent [32]byte
	var aadBuf [32 + headerBytes]byte
	var hexBuf [64]byte
	start := b.batchStart
	ok := false
	defer func() {
		if !ok {
			for i := range frames {
				clear(frames[i].Tokens)
			}
		}
	}()
	for i := range b.n {
		seq := b.first + i + 1
		end := binary.BigEndian.Uint32(b.ends[4*(i+1):])
		chunk := b.data[start-b.batchStart : end-b.batchStart]
		raw, err := a.Open(chunk[:0], nil, chunk, l.appendAAD(aadBuf[:0], uint32(seq)))
		var f Frame
		if err != nil || json.Unmarshal(raw, &f) != nil {
			clear(raw)
			clear(f.Tokens)
			return nil, false, ErrLocked
		}
		clear(raw)
		hex.Encode(hexBuf[:], parent[:])
		if f.Sequence != seq || (seq == 1 || i > 0) && string(hexBuf[:]) != f.Previous {
			clear(f.Tokens)
			return nil, false, ErrLocked
		}
		parent = l.digestWith(h, buf, f)
		hex.Encode(hexBuf[:], parent[:])
		if string(hexBuf[:]) != f.Hash || seq == b.count && parent != l.tip {
			clear(f.Tokens)
			return nil, false, ErrLocked
		}
		if seq > b.after {
			frames = append(frames, f)
		} else {
			clear(f.Tokens)
		}
		start = end
	}
	ok = true
	return frames, b.after+len(frames) < b.count, nil
}

func (l *logFile) verifyBatch(a cipher.AEAD, h hash.Hash, buf *bytes.Buffer, b pageBatch, parent [32]byte, reuseTokens []uint16) ([32]byte, []uint16, error) {
	defer putReadBuf(b.buf)
	var aadBuf [32 + headerBytes]byte
	var hexBuf [64]byte
	start := b.batchStart
	for i := range b.n {
		seq := b.first + i + 1
		end := binary.BigEndian.Uint32(b.ends[4*(i+1):])
		chunk := b.data[start-b.batchStart : end-b.batchStart]
		raw, err := a.Open(chunk[:0], nil, chunk, l.appendAAD(aadBuf[:0], uint32(seq)))
		if err != nil {
			clear(raw)
			return [32]byte{}, reuseTokens, ErrLocked
		}
		var f Frame
		if cap(reuseTokens) > 0 && bytes.Contains(raw, tokensArrayPrefix) {
			clear(reuseTokens[:cap(reuseTokens)])
			f.Tokens = reuseTokens[:0]
		}
		err = json.Unmarshal(raw, &f)
		clear(raw)
		if f.Tokens != nil {
			reuseTokens = f.Tokens[:0]
		}
		if err != nil {
			return [32]byte{}, reuseTokens, ErrLocked
		}
		hex.Encode(hexBuf[:], parent[:])
		if f.Sequence != seq || string(hexBuf[:]) != f.Previous {
			return [32]byte{}, reuseTokens, ErrLocked
		}
		parent = l.digestWith(h, buf, f)
		hex.Encode(hexBuf[:], parent[:])
		if string(hexBuf[:]) != f.Hash || seq == b.count && parent != l.tip {
			return [32]byte{}, reuseTokens, ErrLocked
		}
		start = end
	}
	return parent, reuseTokens, nil
}

func (l *logFile) verify(a cipher.AEAD) error {
	count := int(l.header.Count)
	if count == 0 {
		if l.tip != [32]byte{} {
			return ErrLocked
		}
		return nil
	}
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	h := sha256.New()
	var parent [32]byte
	var reuseTokens []uint16
	defer func() { clear(reuseTokens[:cap(reuseTokens)]) }()
	for after := 0; after < count; {
		b, err := l.readBatch(a, after, verifyBatchFrames, false)
		if err != nil {
			return err
		}
		parent, reuseTokens, err = l.verifyBatch(a, h, buf, b, parent, reuseTokens)
		if err != nil {
			return err
		}
		after += b.n
	}
	if parent != l.tip {
		return ErrLocked
	}
	return nil
}

func (l *logFile) page(a cipher.AEAD, after, limit int) ([]Frame, bool, error) {
	count := int(l.header.Count)
	if after < 0 || after > count {
		return nil, false, ErrLocked
	}
	if after == count {
		return nil, false, nil
	}
	b, err := l.readBatch(a, after, limit, true)
	if err != nil {
		return nil, false, err
	}
	return l.decodePageBatch(a, b)
}
