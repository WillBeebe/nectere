package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type preparedWorkspaceDigestItem struct {
	announce swarm.RemoteWorkspaceAnnounce
	fp       string
	digest   string
}

var workspaceDigestEmptyFrameLen = func() int {
	sampleID := newMsgID()
	raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkspaceDigest,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        sampleID,
	})
	if err != nil {
		return 128
	}
	return len(raw) + len(`,"workspace_digests":{}`)
}()

func prepareWorkspaceDigestItem(announce swarm.RemoteWorkspaceAnnounce, prefixes []string) preparedWorkspaceDigestItem {
	prepared := FilterWorkspaceAnnounceByPrefixes(announce, prefixes)
	if len(prepared.Sessions) > 16 {
		prepared = SummarizeWorkspaceAnnounce(prepared, defaultMaxPrefixesPerRootTree)
	}
	fp := strings.TrimSpace(prepared.RepoFingerprint)
	digest := ""
	if fp != "" {
		digest = ComputeWorkspaceDigest(prepared)[fp]
	}
	return preparedWorkspaceDigestItem{
		announce: prepared,
		fp:       fp,
		digest:   digest,
	}
}

func prepareWorkspaceDigestItems(announces []swarm.RemoteWorkspaceAnnounce, prefixes []string) []preparedWorkspaceDigestItem {
	if len(announces) == 0 {
		return nil
	}
	items := make([]preparedWorkspaceDigestItem, len(announces))
	for i, ann := range announces {
		items[i] = prepareWorkspaceDigestItem(ann, prefixes)
	}
	return items
}

func jsonStringEncodedLen(s string) int {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			raw, err := json.Marshal(s)
			if err != nil {
				return len(s) + 2
			}
			return len(raw)
		}
	}
	return len(s) + 2
}

// buildWorkspaceDigestFrames packs map-valued workspace_digest entries into one or
// more v2 OpWorkspaceDigest frames, each guaranteed to stay <= maxFrameBytes
// (defaulting to FrameChunkTriggerBytes, strictly below MaxEventTextBytes).
func buildWorkspaceDigestFrames(digests map[string]string, maxFrameBytes int) ([][]byte, error) {
	if len(digests) == 0 {
		return nil, nil
	}
	if maxFrameBytes <= 0 || maxFrameBytes > MaxEventTextBytes {
		maxFrameBytes = FrameChunkTriggerBytes
	}

	keys := slices.Sorted(maps.Keys(digests))
	var frames [][]byte

	var emitBatch func(batchKeys []string) error
	emitBatch = func(batchKeys []string) error {
		if len(batchKeys) == 0 {
			return nil
		}
		batch := make(map[string]string, len(batchKeys))
		for _, k := range batchKeys {
			batch[k] = digests[k]
		}
		raw, err := json.Marshal(remoteOpMessage{
			NectereOp:        OpWorkspaceDigest,
			ProtoVersion:     ComlinkProtoV2,
			MsgID:            newMsgID(),
			WorkspaceDigests: batch,
		})
		if err != nil {
			return err
		}
		if len(raw) <= maxFrameBytes {
			frames = append(frames, raw)
			return nil
		}
		if len(batchKeys) == 1 {
			return fmt.Errorf("%w: workspace_digest frame size %d exceeds %d bytes", ErrFrameTooLarge, len(raw), maxFrameBytes)
		}
		mid := len(batchKeys) / 2
		if err := emitBatch(batchKeys[:mid]); err != nil {
			return err
		}
		return emitBatch(batchKeys[mid:])
	}

	var curKeys []string
	curBytes := workspaceDigestEmptyFrameLen
	for _, rawFP := range keys {
		fp := strings.TrimSpace(rawFP)
		dig := strings.TrimSpace(digests[rawFP])
		if fp == "" || dig == "" {
			continue
		}
		entryBytes := jsonStringEncodedLen(rawFP) + 1 + jsonStringEncodedLen(digests[rawFP])
		if len(curKeys) > 0 {
			entryBytes++ // comma separator
		}
		if len(curKeys) > 0 && curBytes+entryBytes > maxFrameBytes {
			if err := emitBatch(curKeys); err != nil {
				return nil, err
			}
			curKeys = curKeys[:0]
			curBytes = workspaceDigestEmptyFrameLen
			entryBytes = jsonStringEncodedLen(rawFP) + 1 + jsonStringEncodedLen(digests[rawFP])
		}
		curKeys = append(curKeys, rawFP)
		curBytes += entryBytes
	}
	if err := emitBatch(curKeys); err != nil {
		return nil, err
	}
	return frames, nil
}

// SendWorkspaceDigestsIfChanged evaluates a periodic batch of local repository
// announcements for one approved verified v2 workspace peer. Fresh or changed
// repositories are transmitted as intact full workspace_announce frames, while
// current unmodified repositories are packed into bounded map-valued
// workspace_digest frames on the ordered workspace circuit send path.
func (f *PeerSessions) SendWorkspaceDigestsIfChanged(ctx context.Context, peerNum string, announces []swarm.RemoteWorkspaceAnnounce) (sentAnnounces int, sentDigestFrames int, err error) {
	if f == nil {
		return 0, 0, nil
	}
	items := prepareWorkspaceDigestItems(announces, WorkspacePrefixesFromEnv())
	return f.sendPreparedWorkspaceDigestsToPeer(ctx, peerNum, items)
}

func (f *PeerSessions) sendPreparedWorkspaceDigestsToPeer(ctx context.Context, peerNum string, items []preparedWorkspaceDigestItem) (sentAnnounces int, sentDigestFrames int, err error) {
	if f == nil {
		return 0, 0, nil
	}
	f.mu.Lock()
	_, callID, _, _, allowed, online, pinMismatch := f.workspacePeerCircuitLocked(peerNum)
	if !allowed {
		f.mu.Unlock()
		return 0, 0, fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, peerNum)
	}
	if pinMismatch {
		f.mu.Unlock()
		return 0, 0, fmt.Errorf("%w: peer %.16s", ErrPeerKeyPinMismatch, peerNum)
	}
	if !online || len(items) == 0 {
		f.mu.Unlock()
		return 0, 0, nil
	}
	prevByFP := f.lastSentWSDigest[peerNum]

	var (
		fullAnnounces    []swarm.RemoteWorkspaceAnnounce
		unchangedDigests map[string]string
		fullFPs          map[string]struct{}
	)
	for _, item := range items {
		isUnchanged := item.fp != "" && item.digest != "" && prevByFP != nil && prevByFP[item.fp] == item.digest
		if isUnchanged {
			if _, alreadyFull := fullFPs[item.fp]; !alreadyFull {
				if unchangedDigests == nil {
					unchangedDigests = make(map[string]string)
				}
				unchangedDigests[item.fp] = item.digest
				continue
			}
		}
		if item.fp != "" {
			delete(unchangedDigests, item.fp)
			if fullFPs == nil {
				fullFPs = make(map[string]struct{})
			}
			fullFPs[item.fp] = struct{}{}
		}
		fullAnnounces = append(fullAnnounces, item.announce)
	}
	f.mu.Unlock()

	var firstErr error
	for _, ann := range fullAnnounces {
		sent, sErr := f.sendWorkspaceAnnounceToPeer(ctx, peerNum, ann, true)
		if sErr != nil {
			if firstErr == nil {
				firstErr = sErr
			}
			if ctx != nil && ctx.Err() != nil {
				return sentAnnounces, sentDigestFrames, firstErr
			}
			continue
		}
		if !sent {
			// Circuit went offline mid-batch; stop without sending stale digests.
			return sentAnnounces, sentDigestFrames, firstErr
		}
		sentAnnounces++
	}

	if len(unchangedDigests) == 0 {
		return sentAnnounces, sentDigestFrames, firstErr
	}
	frames, mErr := buildWorkspaceDigestFrames(unchangedDigests, FrameChunkTriggerBytes)
	if mErr != nil {
		if firstErr == nil {
			firstErr = mErr
		}
		return sentAnnounces, sentDigestFrames, firstErr
	}
	for _, raw := range frames {
		f.mu.Lock()
		curClient, curCallID, _, _, curAllowed, curOnline, curPinMismatch := f.workspacePeerCircuitLocked(peerNum)
		f.mu.Unlock()
		if !curAllowed {
			if firstErr == nil {
				firstErr = fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, peerNum)
			}
			break
		}
		if curPinMismatch {
			if firstErr == nil {
				firstErr = fmt.Errorf("%w: peer %.16s", ErrPeerKeyPinMismatch, peerNum)
			}
			break
		}
		if !curOnline || curCallID != callID {
			break
		}
		if sErr := f.sendWorkspaceOrderedFrame(ctx, curClient, curCallID, string(raw)); sErr != nil {
			if firstErr == nil {
				firstErr = sErr
			}
			if ctx != nil && ctx.Err() != nil {
				break
			}
			continue
		}
		sentDigestFrames++
	}
	return sentAnnounces, sentDigestFrames, firstErr
}

// BroadcastWorkspaceDigestsIfChanged performs a periodic workspace refresh across
// every online approved verified v2 workspace peer, preparing prefix-filtered
// repository snapshots once and batching only current unmodified repositories per
// peer into bounded map-valued workspace_digest frames.
func (f *PeerSessions) BroadcastWorkspaceDigestsIfChanged(ctx context.Context, announces []swarm.RemoteWorkspaceAnnounce) error {
	if f == nil || len(announces) == 0 || !f.HasOnlineWorkspacePeers() {
		return nil
	}
	f.mu.lockInternal()
	client, targets := f.onlineWorkspaceTargetsLocked()
	f.mu.unlockInternal()
	if client == nil || len(targets) == 0 {
		return nil
	}
	items := prepareWorkspaceDigestItems(announces, WorkspacePrefixesFromEnv())
	var firstErr error
	for _, t := range targets {
		if _, _, err := f.sendPreparedWorkspaceDigestsToPeer(ctx, t.peerNum, items); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
