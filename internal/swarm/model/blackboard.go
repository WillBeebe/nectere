package model

import (
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type BlackboardEntry struct {
	SwarmID        string    `json:"swarm_id"`
	Seq            uint64    `json:"seq"`
	ID             string    `json:"id"`
	Kind           string    `json:"kind"`
	Domain         string    `json:"domain"`
	Files          []string  `json:"files,omitempty"`
	Title          string    `json:"title"`
	Body           string    `json:"body"`
	Status         string    `json:"status"`
	SupersedesID   string    `json:"supersedes_id,omitempty"`
	EvidenceRef    string    `json:"evidence_ref,omitempty"`
	Author         string    `json:"author"`
	CreatedAt      time.Time `json:"created_at"`
	PrevSHA256     string    `json:"prev_sha256"`
	EntrySHA256    string    `json:"entry_sha256"`
	SignerPublicID string    `json:"signer_public_id,omitempty"`
	Signature      []byte    `json:"signature,omitempty"`
}

type BlackboardQuery struct {
	Kind       string `json:"kind,omitempty"`
	Domain     string `json:"domain,omitempty"`
	Status     string `json:"status,omitempty"`
	FilePrefix string `json:"file_prefix,omitempty"`
	SinceSeq   uint64 `json:"since_seq,omitempty"`
	Limit      int    `json:"limit,omitempty"`
}

func NormalizeBlackboardFilePath(p string) string {
	p = filepath.ToSlash(strings.TrimSpace(p))
	for strings.HasPrefix(p, "./") {
		p = strings.TrimPrefix(p, "./")
	}
	return p
}

func CloneBlackboardEntry(e BlackboardEntry) BlackboardEntry {
	e.Files = slices.Clone(e.Files)
	e.Signature = slices.Clone(e.Signature)
	return e
}

func FilterBlackboardEntries(entries []BlackboardEntry, q BlackboardQuery) []BlackboardEntry {
	kindF, domainF := strings.ToLower(strings.TrimSpace(q.Kind)), strings.TrimSpace(q.Domain)
	statusF, filePrefix := strings.ToLower(strings.TrimSpace(q.Status)), NormalizeBlackboardFilePath(q.FilePrefix)
	var out []BlackboardEntry
	for _, e := range entries {
		if (q.SinceSeq > 0 && e.Seq <= q.SinceSeq) || (kindF != "" && e.Kind != kindF) || (domainF != "" && e.Domain != domainF) || (statusF != "" && e.Status != statusF) ||
			(filePrefix != "" && !slices.ContainsFunc(e.Files, func(f string) bool { return strings.HasPrefix(NormalizeBlackboardFilePath(f), filePrefix) })) {
			continue
		}
		out = append(out, CloneBlackboardEntry(e))
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out
}
