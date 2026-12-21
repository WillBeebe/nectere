package swarm

import (
	"bufio"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// EnvFariDurable controls whether the daemon keeps private threads between two
// local members across a restart. Unset or 1 keeps them on disk (the default);
// 0 keeps every thread in memory.
const EnvFariDurable = "NECTERE_FARI_DURABLE"

const (
	fariThreadDir      = "fari-threads"
	fariThreadExt      = ".fari"
	fariCursorExt      = ".ack"
	fariThreadRejected = ".rejected"
	fariThreadVersion  = 1
	fariThreadDomain   = "nectere/fari-thread/v1"
	fariThreadMagic    = "NFARIT1\n"
	fariThreadNonce    = 16
	// A v1 packet is at most a 32 KiB envelope, stored as base64 in JSON.
	maxFariThreadRecord = 1 << 20
)

// The setting a swarm last applied to its stored threads.
const (
	fariThreadsUnknown int32 = iota
	fariThreadsOff
	fariThreadsOn
)

var errFariThreadEmpty = errors.New("no published turn")

// The file ends inside a record. A crash stopped the append, which returns
// only after a whole record is synced, so that turn was never acknowledged.
var errFariThreadTorn = errors.New("incomplete trailing record")

// Like the operation journal setting, an unrecognized value stops startup
// instead of silently choosing either behavior.
func fariDurableFromEnv() (bool, error) {
	switch strings.TrimSpace(os.Getenv(EnvFariDurable)) {
	case "", "1":
		return true, nil
	case "0":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be 0 or 1", EnvFariDurable)
	}
}

// SetFariDurable overrides NECTERE_FARI_DURABLE for this manager. Each live
// swarm applies a change on its next Fari call.
func (m *Manager) SetFariDurable(on bool) { m.fariDurable.Store(on) }

type fariThreadHeader struct {
	Version  int       `json:"version"`
	Swarm    string    `json:"swarm"`
	Writers  [2]string `json:"writers"`
	Decision string    `json:"decision,omitempty"`
	Names    [2]string `json:"names"`
	Protocol string    `json:"protocol"`
	Call     string    `json:"call"`
	Bundle   string    `json:"bundle"`
}

// Packet holds the exact bytes the receiving replica opened.
type fariThreadPacket struct {
	Sender string `json:"sender"`
	Packet []byte `json:"packet"`
}

// fariThreadCursor is the small file beside a thread that holds, per side,
// how many frames that member has confirmed reading.
type fariThreadCursor struct {
	Acked [2]int `json:"acked"`
}

func fariThreadKey(scope fariScope) string {
	sum := sha256.Sum256([]byte(scope.Writers[0] + "\x00" + scope.Writers[1] + "\x00" + scope.Decision))
	return hex.EncodeToString(sum[:])
}

// The store key never touches the disk. It is derived from the vault key that
// already protects this swarm's member keys, separately for every swarm.
func fariThreadAEAD(vaultKey []byte, swarmID string) (cipher.AEAD, error) {
	key, err := hkdf.Key(sha256.New, vaultKey, nil, fariThreadDomain+":"+swarmID, 32)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return getOrNewVaultAEAD(key)
}

// Every record is bound to its swarm, thread, file and position, so it
// cannot be reordered or moved into another thread's file.
func fariThreadAAD(swarmID, key string, nonce []byte) string {
	return fmt.Sprintf("%s:%d:%s:%s:%x", fariThreadDomain, len(swarmID), swarmID, key, nonce)
}

func fariRecordAAD(aad string, n uint64) []byte {
	return []byte(aad + ":" + strconv.FormatUint(n, 10))
}

func sealFariThreadRecord(aead cipher.AEAD, aad string, n uint64, v any) ([]byte, error) {
	plain, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	defer clear(plain)
	size := aead.NonceSize() + len(plain) + aead.Overhead()
	if size > maxFariThreadRecord {
		return nil, errors.New("fari: thread record exceeds size limit")
	}
	out := make([]byte, 4+aead.NonceSize(), 4+size)
	binary.BigEndian.PutUint32(out, uint32(size))
	if _, err := rand.Read(out[4:]); err != nil {
		return nil, err
	}
	return aead.Seal(out, out[4:], plain, fariRecordAAD(aad, n)), nil
}

func syncFariDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// fariThreadLog appends one thread's signed packets to its own encrypted
// file. The conversation lock guards it, except for the cursor state.
type fariThreadLog struct {
	path string
	key  string
	aead cipher.AEAD
	aad  string
	keep *atomic.Bool // a stopping daemon leaves the file for the next start
	head fariThreadHeader
	open []byte // preamble and sealed header, written with the first packet
	n    uint64 // records in the file, counting the header

	ackMu   sync.Mutex // orders cursor writes; may be taken under ls.mu, never the reverse
	retired bool       // the conversation closed or stopped storing its turns
}

func (m *Manager) newFariThreadLog(ls *liveSwarm, aead cipher.AEAD, scope fariScope, names [2]string) *fariThreadLog {
	key := fariThreadKey(scope)
	return &fariThreadLog{
		path: filepath.Join(ls.dir, fariThreadDir, key+fariThreadExt), key: key, aead: aead, keep: &m.closing,
		head: fariThreadHeader{Version: fariThreadVersion, Swarm: ls.swarmID, Writers: scope.Writers, Decision: scope.Decision, Names: names, Protocol: fari.ProtocolV1},
	}
}

// begin fixes the call the new replicas pin. Nothing reaches the disk before
// the first packet, so a call that never opens a turn leaves no file.
func (l *fariThreadLog) begin(call, bundle string) error {
	nonce := make([]byte, fariThreadNonce)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	l.head.Call, l.head.Bundle = call, bundle
	l.aad = fariThreadAAD(l.head.Swarm, l.key, nonce)
	header, err := sealFariThreadRecord(l.aead, l.aad, 0, l.head)
	if err != nil {
		return err
	}
	l.open, l.n = append(append([]byte(fariThreadMagic), nonce...), header...), 1
	return nil
}

// append returns once the packet is on disk. After any failure the file can
// no longer be trusted to match the replicas, so the caller closes the call.
// The file is opened for each turn. A thread holds no descriptor while idle,
// and a file removed behind the daemon fails the turn instead of hiding it.
func (l *fariThreadLog) append(sender string, packet []byte) error {
	record, err := sealFariThreadRecord(l.aead, l.aad, l.n, fariThreadPacket{Sender: sender, Packet: packet})
	if err != nil {
		return err
	}
	flags, first := os.O_WRONLY|os.O_APPEND, l.open != nil
	if first {
		dir := filepath.Dir(l.path)
		if err := os.Mkdir(dir, 0o700); err == nil {
			if err := syncFariDir(filepath.Dir(dir)); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrExist) {
			return err
		}
		// A leftover at this path belongs to a call that already ended.
		flags |= os.O_CREATE | os.O_TRUNC
		record = append(l.open, record...)
		_ = os.Remove(l.cursorPath())
	}
	f, err := os.OpenFile(l.path, flags, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(record); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if first {
		if err := syncFariDir(filepath.Dir(l.path)); err != nil {
			return err
		}
		l.open = nil
	}
	l.n++
	return nil
}

// release runs once the conversation has dropped the log. A closed call keeps
// nothing on disk unless the daemon is stopping and will reopen the thread.
func (l *fariThreadLog) release() {
	l.ackMu.Lock()
	defer l.ackMu.Unlock()
	l.retired = true
	if l.keep != nil && l.keep.Load() {
		return
	}
	// The cursor goes first. A crash in between restores the thread unread.
	for _, path := range []string{l.cursorPath(), l.path} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("[swarm] fari: remove stored thread %s: %v", filepath.Base(path), err)
		}
	}
}

// retire stops cursor writes without touching the files.
func (l *fariThreadLog) retire() {
	l.ackMu.Lock()
	l.retired = true
	l.ackMu.Unlock()
}

func (l *fariThreadLog) cursorPath() string {
	return strings.TrimSuffix(l.path, fariThreadExt) + fariCursorExt
}

// saveAcked replaces the cursor file without syncing it. A cursor that falls
// back after a power loss only shows a reader frames it has already seen.
func (l *fariThreadLog) saveAcked(acked *[2]atomic.Int64) {
	l.ackMu.Lock()
	defer l.ackMu.Unlock()
	if l.retired {
		return
	}
	cursor := fariThreadCursor{Acked: [2]int{int(acked[0].Load()), int(acked[1].Load())}}
	if err := writeSealedVaultJSON(l.aead, nil, []byte(l.aad+":acked"), l.cursorPath(), cursor); err != nil {
		log.Printf("[swarm] fari: store read cursor of thread %s: %v", filepath.Base(l.path), err)
	}
}

// loadAcked restores the cursors of a verified thread. They only advise a
// reader where to resume, so an unreadable file resets them to zero instead
// of rejecting the thread.
func (l *fariThreadLog) loadAcked(acked *[2]atomic.Int64, count int) {
	var cursor fariThreadCursor
	found, err := readSealedVaultJSON(l.aead, nil, []byte(l.aad+":acked"), l.cursorPath(), &cursor)
	if err != nil {
		log.Printf("[swarm] fari: read cursor of stored thread %s was unreadable and is reset: %v", filepath.Base(l.path), err)
		_ = os.Remove(l.cursorPath())
		return
	}
	if !found {
		return
	}
	for i, n := range cursor.Acked {
		acked[i].Store(int64(max(0, min(n, count))))
	}
}

type fariThreadReader struct {
	r    *bufio.Reader
	aead cipher.AEAD
	aad  string
	n    uint64
	off  int64 // file bytes covered by the preamble and every whole record
}

// next opens the following record. io.EOF means the file ended between two
// records and errFariThreadTorn that it ended inside one. Any other error
// stops the whole thread from loading.
func (r *fariThreadReader) next(dest any) error {
	var size [4]byte
	if _, err := io.ReadFull(r.r, size[:]); err != nil {
		switch err {
		case io.EOF:
			return io.EOF
		case io.ErrUnexpectedEOF:
			return errFariThreadTorn
		}
		return fmt.Errorf("record %d is unreadable", r.n)
	}
	length := binary.BigEndian.Uint32(size[:])
	if length < uint32(r.aead.NonceSize()+r.aead.Overhead()) || length > maxFariThreadRecord {
		return fmt.Errorf("record %d has an invalid length", r.n)
	}
	sealed := make([]byte, length)
	if _, err := io.ReadFull(r.r, sealed); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return errFariThreadTorn
		}
		return fmt.Errorf("record %d is unreadable", r.n)
	}
	plain, err := r.aead.Open(nil, sealed[:r.aead.NonceSize()], sealed[r.aead.NonceSize():], fariRecordAAD(r.aad, r.n))
	if err != nil {
		return fmt.Errorf("record %d failed authentication", r.n)
	}
	defer clear(plain)
	// Do not repeat a decoder error. It can quote private plaintext.
	if json.Unmarshal(plain, dest) != nil {
		return fmt.Errorf("record %d is malformed", r.n)
	}
	r.n++
	r.off += int64(len(size)) + int64(length)
	return nil
}

// dropFariThreadTail cuts a stored thread back to its last whole record, so
// the next append follows it.
func dropFariThreadTail(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if err = f.Truncate(size); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// Both writers must still be the active local members the thread was stored
// for, holding the same enrollment keys.
func (ls *liveSwarm) fariStoredPairLocked(bridge fariSessionBridge, head *fariThreadHeader) ([2]nex.Public, error) {
	var pubs [2]nex.Public
	for i, name := range head.Names {
		mem := ls.aggregate.Member(name)
		session, ok := ls.fariParticipantLocked(bridge, mem)
		if !ok || session.SessionID != "" || mem.PublicID != head.Writers[i] {
			return pubs, fmt.Errorf("member %q is no longer the same active local participant", name)
		}
		pub, ok, err := ls.memberVaultLocked(name).PublicKey(name)
		if err != nil || !ok || pub.ID() != head.Writers[i] {
			return pubs, fmt.Errorf("member %q no longer holds the stored key", name)
		}
		pubs[i] = pub
	}
	return pubs, nil
}

// loadFariThread rebuilds a conversation by opening every stored packet, in
// order, on two fresh replicas. It returns nothing unless every whole record
// verifies. A record cut short at the end of the file is dropped.
func (m *Manager) loadFariThread(ls *liveSwarm, bridge fariSessionBridge, aead cipher.AEAD, path string) (fariScope, *conversation, error) {
	var scope fariScope
	f, err := os.Open(path)
	if err != nil {
		return scope, nil, err
	}
	defer f.Close()
	key := strings.TrimSuffix(filepath.Base(path), fariThreadExt)
	r := &fariThreadReader{r: bufio.NewReader(f), aead: aead}
	preamble := make([]byte, len(fariThreadMagic)+fariThreadNonce)
	if _, err := io.ReadFull(r.r, preamble); err != nil {
		// The first write carries the preamble, the header and the first
		// packet. A file this short never stored a turn.
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return scope, nil, errFariThreadEmpty
		}
		return scope, nil, errors.New("file is unreadable")
	}
	if string(preamble[:len(fariThreadMagic)]) != fariThreadMagic {
		return scope, nil, errors.New("not a Fari thread file")
	}
	r.aad, r.off = fariThreadAAD(ls.swarmID, key, preamble[len(fariThreadMagic):]), int64(len(preamble))
	var head fariThreadHeader
	if err := r.next(&head); err != nil {
		if err == io.EOF || err == errFariThreadTorn {
			return scope, nil, errFariThreadEmpty
		}
		return scope, nil, err
	}
	scope = fariScope{Writers: head.Writers, Decision: head.Decision}
	if head.Version != fariThreadVersion || head.Swarm != ls.swarmID || fariThreadKey(scope) != key || head.Writers[0] >= head.Writers[1] ||
		head.Protocol != fari.ProtocolV1 || head.Call == "" || head.Bundle != scope.Bundle(ls.swarmID) {
		return scope, nil, errors.New("header does not match this swarm, thread or protocol")
	}
	ls.mu.Lock()
	pubs, err := ls.fariStoredPairLocked(bridge, &head)
	ls.mu.Unlock()
	if err != nil {
		return scope, nil, err
	}
	c := &conversation{names: head.Names}
	for i := range c.stream {
		if c.stream[i], err = fari.NewV1(head.Call, head.Bundle, pubs[0], pubs[1]); err != nil {
			return scope, nil, err
		}
	}
	torn := false
	for {
		var packet fariThreadPacket
		if err := r.next(&packet); err == io.EOF {
			break
		} else if err == errFariThreadTorn {
			torn = true
			break
		} else if err != nil {
			return scope, nil, err
		}
		var frame fari.Frame
		for _, replica := range c.stream {
			if frame, err = replica.Open(packet.Sender, packet.Packet); err != nil {
				return scope, nil, fmt.Errorf("record %d does not continue the signed ledger: %w", r.n-1, err)
			}
		}
		if frame.Seq != len(c.ids)+1 || frame.Root != c.stream[0].Root() || frame.Root != c.stream[1].Root() {
			return scope, nil, fmt.Errorf("record %d left the replicas apart", r.n-1)
		}
		c.ids, c.root = append(c.ids, frame.ID), frame.Root
		if packet.Sender == scope.Writers[0] {
			c.lastPeerSeq[1] = frame.Seq
		} else if packet.Sender == scope.Writers[1] {
			c.lastPeerSeq[0] = frame.Seq
		}
	}
	if len(c.ids) == 0 {
		return scope, nil, errFariThreadEmpty
	}
	if torn {
		// Dropping an unacknowledged turn loses nothing a sender was told
		// succeeded, and gives up no more than a cut between two records.
		if err := dropFariThreadTail(path, r.off); err != nil {
			return scope, nil, fmt.Errorf("drop the incomplete trailing record: %w", err)
		}
		log.Printf("[swarm] fari: stored thread %s of swarm %s ended inside a record, dropped that unacknowledged turn", filepath.Base(path), ls.swarmID)
	}
	c.log = m.newFariThreadLog(ls, aead, scope, head.Names)
	c.log.aad, c.log.head, c.log.n = r.aad, head, r.n
	c.log.loadAcked(&c.acked, len(c.ids))
	return scope, c, nil
}

// restoreFariThreads loads each stored thread on its own. One that fails any
// check is set aside whole and the others still load.
func (m *Manager) restoreFariThreads(ls *liveSwarm, aead cipher.AEAD, dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("[swarm] fari: read stored threads of swarm %s: %v", ls.swarmID, err)
		}
		return
	}
	bridge := m.fariSessionBridge()
	restored := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), fariThreadExt) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		scope, c, err := m.loadFariThread(ls, bridge, aead, path)
		if err == nil {
			err = ls.adoptFariThread(bridge, scope, c)
		}
		if err != nil {
			// A cursor means nothing without its thread.
			_ = os.Remove(strings.TrimSuffix(path, fariThreadExt) + fariCursorExt)
		}
		switch {
		case err == nil:
			restored++
		case errors.Is(err, errFariThreadEmpty):
			// The daemon stopped before the first turn was stored.
			_ = os.Remove(path)
		default:
			if renameErr := os.Rename(path, path+fariThreadRejected); renameErr != nil {
				_ = os.Remove(path)
			}
			log.Printf("[swarm] fari: stored thread %s of swarm %s was not restored and is set aside: %v", entry.Name(), ls.swarmID, err)
		}
	}
	if restored > 0 {
		log.Printf("[swarm] fari: restored %d stored thread(s) of swarm %s", restored, ls.swarmID)
	}
}

// adoptFariThread publishes a rebuilt conversation under the same limits as
// a live one. Membership is checked again because the replay ran unlocked.
func (ls *liveSwarm) adoptFariThread(bridge fariSessionBridge, scope fariScope, c *conversation) error {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if !ls.active.Load() {
		return errors.New("swarm is no longer active")
	}
	if _, err := ls.fariStoredPairLocked(bridge, &c.log.head); err != nil {
		return err
	}
	if ls.fari[scope] != nil {
		return errors.New("a newer conversation between these members is already open")
	}
	total := ls.fariReserved + len(c.ids)
	for _, th := range ls.fari {
		total += len(th.ids)
	}
	if total > MaxFariFrames || len(ls.fari) >= MaxFariThreads {
		return errors.New("swarm conversation limits reached")
	}
	ls.fariSeq++
	c.id = ls.fariSeq
	if ls.fari == nil {
		ls.fari = make(map[fariScope]*conversation)
	}
	ls.fari[scope] = c
	return nil
}

func removeFariThreads(swarmID, dir, reason string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		err = os.RemoveAll(dir)
	}
	if err != nil {
		log.Printf("[swarm] fari: remove stored threads of swarm %s: %v", swarmID, err)
		return err
	}
	if len(entries) > 0 {
		log.Printf("[swarm] fari: %s, removed %d stored thread file(s) of swarm %s", reason, len(entries), swarmID)
	}
	return nil
}

// syncFariThreads applies the daemon-wide setting to one live swarm before a
// Fari call reaches its threads. The first call after a start restores the
// stored threads, or removes them when the setting is off.
func (m *Manager) syncFariThreads(ls *liveSwarm) error {
	want := fariThreadsOff
	if m.fariDurable.Load() {
		want = fariThreadsOn
	}
	if ls.fariSynced.Load() == want {
		return nil
	}
	ls.fariSyncMu.Lock()
	defer ls.fariSyncMu.Unlock()
	if ls.fariSynced.Load() == want || ls.dir == "" || m.closing.Load() || !ls.active.Load() {
		return nil
	}
	dir := filepath.Join(ls.dir, fariThreadDir)
	if want == fariThreadsOff {
		// Off retains nothing, including files from an earlier enabled run.
		ls.mu.Lock()
		ls.fariAEAD = nil
		for _, c := range ls.fari {
			c.forgetLog()
		}
		ls.mu.Unlock()
		if removeFariThreads(ls.swarmID, dir, "durable threads are off") == nil {
			ls.fariSynced.Store(want)
		}
		return nil
	}
	aead, err := fariThreadAEAD(m.vaultKey, ls.swarmID)
	if err != nil {
		return fmt.Errorf("fari: durable thread key: %w", err)
	}
	m.restoreFariThreads(ls, aead, dir)
	ls.mu.Lock()
	ls.fariAEAD = aead
	ls.mu.Unlock()
	ls.fariSynced.Store(want)
	return nil
}
