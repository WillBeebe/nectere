package workspace

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

var workspaceLogTmpSeq atomic.Uint64

// --- Room Hydration & JSONL Disk Persistence ---

func (wb *workspaceBus) roomLogPath(wsKey string) (dir, logPath string) {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" || norm == "" {
		return "", ""
	}
	sum := sha256.Sum256([]byte(norm))
	return filepath.Join(wb.pluginDataDir, "workspaces"), filepath.Join(wb.pluginDataDir, "workspaces", hex.EncodeToString(sum[:])+".jsonl")
}

func (wb *workspaceBus) ensureRoomLocked(wsKey string) *workspaceRoom {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" {
		return nil
	}
	if r := wb.rooms[norm]; r != nil {
		return r
	}
	now, seedVer := wb.now(), uint64(0)
	if um := now.UnixMicro(); um > 0 {
		seedVer = uint64(um)
	}
	r := &workspaceRoom{
		wsKey: norm, version: seedVer, updatedAt: now,
		localSwarms: make(map[string]struct{}), solos: make(map[string]*WorkspaceSoloSession),
		swarmCursors: make(map[string]uint64), threadTTL: make(map[string]int),
		overlapCooldown: make(map[string]time.Time), soloWakeLog: make(map[string][]time.Time),
		leaseSeqs: make(map[string]uint64), recentTouches: make(map[string]recentPathTouch),
		originMsgIDs: make(map[string]struct{}),
	}
	wb.rooms[norm] = r
	wb.stateEpoch.Add(1)
	return r
}

func (wb *workspaceBus) applyRepoAndEnsureRoomLocked(rHydrated *workspaceRoom, wsKey string, id repoIdentityInfo, now time.Time) *workspaceRoom {
	r := rHydrated
	if r == nil {
		r = wb.ensureRoomLocked(wsKey)
	}
	if r != nil && (id.commonDir != "" || id.fingerprint != "" || id.branch != "") {
		wb.updateRoomRepoIdentityLocked(r, id, now)
	}
	return r
}

// maxRoomLogLineBytes caps a single room-log line, matching the previous
// bufio.Scanner limit.
const maxRoomLogLineBytes = 4 * 1024 * 1024

// readBoundedLine returns the next '\n'-terminated line from br. A line longer
// than max is consumed through its newline without being retained and reported
// as tooLong, so a corrupt log cannot force unbounded allocation. At EOF it
// returns any final unterminated line together with the read error.
func readBoundedLine(br *bufio.Reader, max int) (line []byte, tooLong bool, err error) {
	for {
		chunk, rerr := br.ReadSlice('\n')
		if !tooLong {
			if len(line)+len(chunk) > max {
				tooLong, line = true, nil
			} else {
				line = append(line, chunk...)
			}
		}
		if rerr == bufio.ErrBufferFull {
			continue
		}
		return line, tooLong, rerr
	}
}

// hydrateRoom loads a room's marker and JSONL log strictly outside wb.mu.
func (wb *workspaceBus) hydrateRoom(wsKey string) *workspaceRoom {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if wb == nil || norm == "" || norm == defaultWorkspaceTrieKey {
		return nil
	}
	wb.mu.Lock()
	if r := wb.rooms[norm]; r != nil && r.logLoaded {
		wb.mu.Unlock()
		return r
	}
	wb.mu.Unlock()

	res, _ := wb.logFlight.do(context.Background(), norm, func(context.Context) (*workspaceRoom, error) {
		var seedVer, busSeq uint64
		var lastHash string
		var approxBytes int64
		var events []WorkspaceEvent
		originIDs, threadTTL := make(map[string]struct{}), make(map[string]int)
		if prev, ok, err := activeconv.ReadWorkspaceMarker(wb.pluginDataDir, norm); err == nil && ok {
			seedVer = prev.Version
		}
		if _, p := wb.roomLogPath(norm); p != "" {
			if info, err := os.Lstat(p); err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
				approxBytes = info.Size()
				if f, err := os.Open(p); err == nil {
					// bufio.Scanner stops silently at the first over-long line, which
					// would drop every later event and regress busSeq/lastHash (reusing
					// Seq numbers and forking the hash chain on the next publish). Read
					// line by line, discarding any line over maxRoomLogLineBytes without
					// buffering it, so one oversized/corrupt entry is skipped while the
					// rest of the log is still replayed and memory stays bounded.
					br := bufio.NewReaderSize(f, 64*1024)
					for {
						raw, tooLong, readErr := readBoundedLine(br, maxRoomLogLineBytes)
						if readErr != nil && len(raw) == 0 && !tooLong {
							break
						}
						var ev WorkspaceEvent
						if line := bytes.TrimSpace(raw); !tooLong && len(line) > 0 && json.Unmarshal(line, &ev) == nil {
							busSeq = max(busSeq, ev.Seq)
							lastHash = cmp.Or(ev.EntrySHA256, lastHash)
							if ev.OriginMsgID != "" {
								originIDs[ev.OriginMsgID] = struct{}{}
							}
							if ev.ThreadID != "" {
								threadTTL[ev.ThreadID] = ev.TTLHops
							}
							if ev.Kind != workspaceEventCompactionBoundary {
								events = append(events, ev)
							}
						}
						if readErr != nil {
							break
						}
					}
					_ = f.Close()
				}
			}
		}

		wb.mu.Lock()
		defer wb.mu.Unlock()
		r := wb.ensureRoomLocked(norm)
		r.version = max(r.version, seedVer)
		if !r.logLoaded {
			if len(r.events) == 0 && r.busSeq == 0 {
				r.busSeq, r.lastHash, r.events, r.approxLogBytes = busSeq, lastHash, events, approxBytes
				maps.Copy(r.originMsgIDs, originIDs)
				for tid, ttl := range threadTTL {
					if _, exists := r.threadTTL[tid]; !exists {
						r.threadTTL[tid] = ttl
					}
				}
			} else if len(events) > 0 {
				r.busSeq = max(r.busSeq, busSeq)
				maps.Copy(r.originMsgIDs, originIDs)
				r.events = append(events, r.events...)
			}
			r.logLoaded = true
			wb.stateEpoch.Add(1)
		}
		return r, nil
	})
	return res
}

func (wb *workspaceBus) hydrateRooms(wsKeys []string) {
	for _, wk := range wsKeys {
		_ = wb.hydrateRoom(wk)
	}
}

func (wb *workspaceBus) ensureRoomLogWritable(wsKey string) (dir, logPath string, err error) {
	if dir, logPath = wb.roomLogPath(wsKey); dir == "" || logPath == "" {
		return "", "", nil
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if err = os.MkdirAll(dir, 0o700); err != nil {
			return dir, logPath, err
		}
		_ = os.Chmod(dir, 0o700)
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return dir, logPath, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return dir, logPath, fmt.Errorf("workspaces log dir %q is not a regular directory", dir)
	}
	if fi, err := os.Lstat(logPath); err == nil && (fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular()) {
		return dir, logPath, fmt.Errorf("workspace log %q is not a regular file", logPath)
	}
	return dir, logPath, nil
}

func compactRoomEventsLocked(r *workspaceRoom) []WorkspaceEvent {
	if len(r.events) <= workspaceLogCompactKeep {
		return nil
	}
	kept := slices.Clone(r.events[len(r.events)-workspaceLogCompactKeep:])
	r.events = kept
	var approx int64
	for i := range kept {
		approx += int64(len(kept[i].Body) + len(kept[i].Title) + 256)
	}
	r.approxLogBytes = approx
	return kept
}

func (wb *workspaceBus) appendEventLocked(r *workspaceRoom, ev WorkspaceEvent) (WorkspaceEvent, error) {
	if r == nil {
		return WorkspaceEvent{}, errors.New("workspace room is nil")
	}
	now := wb.now()
	r.busSeq++
	ev = cloneWorkspaceEvent(ev)
	ev.Seq, ev.WSKey = r.busSeq, r.wsKey
	if ev.Timestamp.IsZero() {
		ev.Timestamp = now
	}
	ev.RepoFingerprint = cmp.Or(ev.RepoFingerprint, r.repoFingerprint)
	ev.PrevSHA256 = r.lastHash
	cp := ev
	cp.EntrySHA256 = ""
	ev.EntrySHA256 = sha256JSON(cp)

	r.version++
	r.updatedAt, r.lastHash = now, ev.EntrySHA256
	if ev.OriginMsgID != "" {
		r.originMsgIDs[ev.OriginMsgID] = struct{}{}
	}
	r.events = append(r.events, ev)
	r.approxLogBytes += int64(len(ev.Body) + len(ev.Title) + 256)
	r.pendingDiskEvents = append(r.pendingDiskEvents, ev)
	wb.stateEpoch.Add(1)
	if (len(r.events) > workspaceLogMaxEvents || r.approxLogBytes > workspaceLogMaxBytes) && compactRoomEventsLocked(r) != nil {
		r.pendingDiskCompact, r.pendingDiskEvents = true, nil
	}
	wb.syncRoomMarkerLocked(r, now)
	return ev, nil
}

func (wb *workspaceBus) prepareMarkerLocked(r *workspaceRoom, now time.Time) (remove, changed bool, marker activeconv.WorkspaceMarker) {
	sw, so, rem := len(r.localSwarms), wb.countActiveSolosLocked(r, now), wb.countActiveRemotesForFPLocked(r.repoFingerprint, now)
	if sw == 0 && so == 0 && rem == 0 {
		changed = r.lastMarkerKey != ""
		r.lastMarkerKey = ""
		return true, changed, marker
	}
	key := fmt.Sprintf("%d:%d:%d:%d:%d:%s:%s", r.version, r.busSeq, sw, so, rem, r.gitCommonDir, r.repoFingerprint)
	if key == r.lastMarkerKey {
		return false, false, marker
	}
	r.lastMarkerKey = key
	return false, true, activeconv.WorkspaceMarker{
		WSKey: r.wsKey, GitCommonDir: r.gitCommonDir, RepoFP: r.repoFingerprint,
		Version: r.version, BusSeq: r.busSeq, ActiveSwarms: sw, ActiveSolos: so, ActiveRemotes: rem, UpdatedAt: now,
	}
}

func (wb *workspaceBus) syncRoomMarkerLocked(r *workspaceRoom, now time.Time) {
	if wb == nil || r == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	r.pendingMarker = true
	rm, chg, mk := wb.prepareMarkerLocked(r, now)
	if !chg {
		return
	}
	if rm {
		_ = activeconv.RemoveWorkspaceMarker(wb.pluginDataDir, r.wsKey)
	} else {
		_ = activeconv.WriteWorkspaceMarker(wb.pluginDataDir, r.wsKey, mk)
	}
}

func (wb *workspaceBus) flushRoomDisk(r *workspaceRoom) error {
	if wb == nil || r == nil {
		return nil
	}
	now := wb.now()
	r.fileMu.Lock()
	defer r.fileMu.Unlock()

	var compactNeeded, removeMarker, writeMarkerSet bool
	var keptSnapshot, toAppend []WorkspaceEvent
	var writeMarker activeconv.WorkspaceMarker

	wb.mu.Lock()
	if r.pendingDiskCompact {
		compactNeeded, keptSnapshot = true, slices.Clone(r.events)
		r.pendingDiskCompact, r.pendingDiskEvents = false, nil
	} else if len(r.pendingDiskEvents) > 0 {
		toAppend, r.pendingDiskEvents = r.pendingDiskEvents, nil
	}
	if r.pendingMarker && strings.TrimSpace(wb.pluginDataDir) != "" {
		r.pendingMarker = false
		rm, chg, mk := wb.prepareMarkerLocked(r, now)
		removeMarker, writeMarker, writeMarkerSet = rm && chg, mk, !rm && chg
	}
	wb.mu.Unlock()

	var firstErr error
	if _, p, err := wb.ensureRoomLogWritable(r.wsKey); err != nil {
		firstErr = err
	} else if p != "" && (compactNeeded || len(toAppend) > 0) {
		if compactNeeded && len(keptSnapshot) > 0 {
			firstErr = writeCompactedRoomLog(r.wsKey, p, keptSnapshot, now)
		} else if len(toAppend) > 0 {
			var buf []byte
			for _, ev := range toAppend {
				if line, mErr := json.Marshal(ev); mErr != nil {
					firstErr = cmp.Or(firstErr, mErr)
				} else {
					buf = append(append(buf, line...), '\n')
				}
			}
			if len(buf) > 0 {
				if f, oErr := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); oErr != nil {
					firstErr = oErr
				} else {
					_, wErr := f.Write(buf)
					var fileSize int64
					if st, sErr := f.Stat(); sErr == nil {
						fileSize = st.Size()
					}
					firstErr = cmp.Or(wErr, f.Close())
					_ = os.Chmod(p, 0o600)
					if fileSize > workspaceLogMaxBytes {
						wb.mu.Lock()
						kept := compactRoomEventsLocked(r)
						wb.mu.Unlock()
						if len(kept) > 0 {
							_ = writeCompactedRoomLog(r.wsKey, p, kept, now)
						}
					}
				}
			}
		}
	}
	if removeMarker {
		_ = activeconv.RemoveWorkspaceMarker(wb.pluginDataDir, r.wsKey)
	} else if writeMarkerSet {
		_ = activeconv.WriteWorkspaceMarker(wb.pluginDataDir, r.wsKey, writeMarker)
	}
	return firstErr
}

func writeCompactedRoomLog(wsKey, p string, kept []WorkspaceEvent, now time.Time) error {
	if len(kept) == 0 {
		return nil
	}
	boundary := WorkspaceEvent{
		Seq: max(kept[0].Seq, 1) - 1, Timestamp: now, WSKey: wsKey, Kind: workspaceEventCompactionBoundary,
		FromSession: "system", Body: fmt.Sprintf("compacted earlier workspace events (kept %d)", len(kept)), EntrySHA256: kept[0].PrevSHA256,
	}
	if kept[0].Seq == 0 {
		boundary.Seq = 0
	}
	return atomicWriteStream0600(p, &workspaceLogTmpSeq, func(w io.Writer) error {
		bw := bufio.NewWriterSize(w, 64*1024)
		for _, row := range append([]WorkspaceEvent{boundary}, kept...) {
			b, err := json.Marshal(row)
			if err != nil {
				return err
			}
			if _, err := bw.Write(append(b, '\n')); err != nil {
				return err
			}
		}
		return bw.Flush()
	})
}

func (wb *workspaceBus) ReconcileMarkersOnStartup() {
	if wb == nil || strings.TrimSpace(wb.pluginDataDir) == "" {
		return
	}
	now, activeKeys := wb.now(), make(map[string]struct{})
	wb.mu.Lock()
	for wk, r := range wb.rooms {
		if wb.isRoomActiveLocked(r, now) {
			activeKeys[wk] = struct{}{}
			wb.syncRoomMarkerLocked(r, now)
		}
	}
	wb.mu.Unlock()
	_ = activeconv.ReconcileWorkspaceMarkers(wb.pluginDataDir, activeKeys)
	_ = activeconv.PruneWorkspaceSeen(wb.pluginDataDir, workspaceSeenMaxAge)
}
