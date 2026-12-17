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
	"os"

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
	writing      = 1
	full         = 2
	failed       = 4
	magic        = "NFR1"
	privateDir   = "fari-recordings"
	headerBytes  = 4 + 16 + 16 + 4 + 4 + 1
	onDiskHeader = headerBytes + 12 + 32 + 16 // GCM nonce, encrypted tip, tag over header and tip
	dataStart    = onDiskHeader + 4*maxFrames
)

type logFile struct {
	f      *os.File
	swarm  [32]byte
	header header
	tip    [32]byte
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
	return &logFile{f: os.NewFile(uintptr(fd), name(id)), swarm: sha256.Sum256([]byte(id))}, nil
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
	raw, _ := binary.Append(nil, binary.BigEndian, l.header)
	raw = a.Seal(raw, nil, l.tip[:], append(l.swarm[:], raw...))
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
	raw := make([]byte, onDiskHeader)
	info, err := l.f.Stat()
	if err == nil {
		_, err = l.f.ReadAt(raw, 0)
	}
	if err == nil && a != nil {
		_, err = a.Open(l.tip[:0], nil, raw[headerBytes:], append(l.swarm[:], raw[:headerBytes]...))
	}
	if err == nil {
		_, err = binary.Decode(raw, binary.BigEndian, &l.header)
	}
	h := l.header
	if err != nil || string(h.Magic[:]) != magic || h.Count > maxFrames || h.Size > maxBytes ||
		h.Flags&^(writing|failed|full) != 0 || info.Size() != dataStart+int64(h.Size) {
		l.f.Close()
		return nil, ErrLocked
	}
	return l, nil
}

func (r *Recorder) startLog(id string, a cipher.AEAD, salt []byte, context *Frame) (*logFile, error) {
	l, err := r.open(id, a, true)
	if errors.Is(err, os.ErrNotExist) {
		l, err = r.file(id, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL)
		if err != nil {
			return nil, err
		}
		copy(l.header.Magic[:], magic)
		copy(l.header.Salt[:], salt)
		rand.Read(l.header.ID[:])
		err = l.f.Truncate(dataStart)
	} else if err != nil {
		return nil, err
	} else if !bytes.Equal(l.header.Salt[:], salt) {
		err = ErrLocked
	} else if l.header.Flags&full != 0 {
		err = ErrFull
	} else if l.header.Flags != 0 {
		err = ErrFailed
	} else {
		// Never append to a damaged prefix.
		err = l.verify(a)
	}
	if err == nil {
		l.header.Flags = writing
		if context != nil {
			var rec record
			rec, err = l.encode(a, *context)
			if err == nil {
				err = l.append(a, rec)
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
		return nil, err
	}
	return l, nil
}

// Bind a frame to its recording and one-based position. The 0xff marker
// separates this associated data from any valid header.
func (l *logFile) aad(n uint32) []byte {
	h := l.header
	h.Count, h.Size, h.Flags = n, 0, 0xff
	raw, _ := binary.Append(l.swarm[:], binary.BigEndian, h)
	return raw
}

// Frame commitments use Go's encoding/json spelling, with Hash omitted.
// Sequence starts at one and Previous is 64 lowercase hex digits (all
// zeroes for genesis). The swarm component is a fixed-width binary digest.
func (l *logFile) digest(f Frame) [32]byte {
	f.Hash = ""
	raw, _ := json.Marshal(f)
	defer clear(raw)
	h := sha256.New()
	h.Write([]byte("nectere/fari-record/v1\n"))
	h.Write(l.swarm[:])
	h.Write(raw)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

type record struct {
	body []byte
	tip  [32]byte
}

func (l *logFile) encode(a cipher.AEAD, f Frame) (record, error) {
	f.Sequence = int(l.header.Count) + 1
	f.Previous = hex.EncodeToString(l.tip[:])
	tip := l.digest(f)
	f.Hash = hex.EncodeToString(tip[:])
	data, err := json.Marshal(f)
	if err != nil || len(data) > 2*pageBytes {
		return record{}, ErrFailed
	}
	defer clear(data)
	return record{a.Seal(nil, nil, data, l.aad(l.header.Count+1)), tip}, nil
}

func (l *logFile) append(a cipher.AEAD, rec record) error {
	h := l.header
	if h.Count >= maxFrames || len(rec.body) > maxBytes-int(h.Size) {
		return ErrFull
	}
	if _, err := l.f.WriteAt(rec.body, dataStart+int64(h.Size)); err != nil {
		return ErrUnavailable
	}
	h.Size += uint32(len(rec.body))
	if _, err := l.f.WriteAt(binary.BigEndian.AppendUint32(nil, h.Size), onDiskHeader+4*int64(h.Count)); err != nil {
		return ErrUnavailable
	}
	h.Count++
	l.header = h
	l.tip = rec.tip
	if err := l.save(a); err != nil {
		return err
	}
	if h.Count == maxFrames || h.Size == maxBytes {
		return ErrFull
	}
	return nil
}

func (l *logFile) verify(a cipher.AEAD) error {
	for after := 0; ; {
		frames, more, err := l.page(a, after)
		if err != nil || !more {
			return err
		}
		after += len(frames)
	}
}

func (l *logFile) page(a cipher.AEAD, after int) ([]Frame, bool, error) {
	count := int(l.header.Count)
	if after < 0 || after > count {
		return nil, false, ErrLocked
	}
	// Include the preceding authenticated record at a page boundary so the
	// first frame returned to the caller also has its Previous checked.
	first := max(0, after-1)
	n := min(pageFrames, count-after) + after - first
	frames := make([]Frame, 0, n)
	ends := make([]byte, 4*(n+1))
	skip := max(0, first-1)
	idx := 4 * (1 + skip - first)
	if _, err := l.f.ReadAt(ends[idx:], onDiskHeader+int64(4*skip)); err != nil {
		return nil, false, ErrLocked
	}
	start := binary.BigEndian.Uint32(ends)
	parent := [32]byte{}
	pageStart := start
	for i := range n {
		seq := first + i + 1
		end := binary.BigEndian.Uint32(ends[4*(i+1):])
		size := int(end) - int(start)
		if end > l.header.Size || size < a.Overhead() || size > 2*pageBytes+a.Overhead() || seq == count && end != l.header.Size {
			return nil, false, ErrLocked
		}
		if len(frames) > 0 && end-pageStart > pageBytes {
			break
		}
		record := make([]byte, size)
		if _, err := l.f.ReadAt(record, dataStart+int64(start)); err != nil {
			return nil, false, ErrLocked
		}
		raw, err := a.Open(record[:0], nil, record, l.aad(uint32(seq)))
		var f Frame
		if err != nil || json.Unmarshal(raw, &f) != nil {
			return nil, false, ErrLocked
		}
		clear(raw)
		if f.Sequence != seq || (seq == 1 || i > 0) && f.Previous != hex.EncodeToString(parent[:]) {
			return nil, false, ErrLocked
		}
		parent = l.digest(f)
		if f.Hash != hex.EncodeToString(parent[:]) || seq == count && parent != l.tip {
			return nil, false, ErrLocked
		}
		if seq > after {
			frames = append(frames, f)
		} else {
			pageStart = end
		}
		start = end
	}
	return frames, after+len(frames) < count, nil
}
