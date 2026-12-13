package model

import (
	"encoding/json"
	"github.com/WillBeebe/nexum/v3/nex"
	"strings"
	"time"
)

type PersistedSteerDirective struct {
	Signed    nex.SignedSteerDirective `json:"signed"`
	Content   string                   `json:"content,omitempty"`
	Author    string                   `json:"author,omitempty"`
	CreatedAt time.Time                `json:"created_at"`
}

type ShardedStoreStats struct {
	SwarmID         string                    `json:"swarm_id,omitempty"`
	Enabled         bool                      `json:"enabled"`
	Backend         string                    `json:"backend,omitempty"`
	ShardCount      int                       `json:"shard_count"`
	MaxShardBytes   int64                     `json:"max_shard_bytes"`
	TotalShardBytes int64                     `json:"total_shard_bytes"`
	AvgShardBytes   int64                     `json:"avg_shard_bytes"`
	TotalTasks      int                       `json:"total_tasks"`
	PendingTasks    int                       `json:"pending_tasks"`
	ReadyTasks      int                       `json:"ready_tasks"`
	DequeuedTasks   int                       `json:"dequeued_tasks"`
	CompletedTasks  int                       `json:"completed_tasks"`
	LogAppends      int64                     `json:"log_appends"`
	Compactions     int64                     `json:"compactions"`
	ReadOps         int64                     `json:"read_ops"`
	WriteOps        int64                     `json:"write_ops"`
	PerShardTasks   []int                     `json:"per_shard_tasks,omitempty"`
	PerShardBytes   []int64                   `json:"per_shard_bytes,omitempty"`
	HeapAllocBytes  uint64                    `json:"heap_alloc_bytes"`
	HeapInuseBytes  uint64                    `json:"heap_inuse_bytes"`
	HeapSysBytes    uint64                    `json:"heap_sys_bytes"`
	HeapObjects     uint64                    `json:"heap_objects"`
	CacheBytes      int64                     `json:"cache_bytes"`
	CacheEntries    int64                     `json:"cache_entries"`
	StoreCacheBytes int64                     `json:"store_cache_bytes,omitempty"`
	SQLitePageBytes int64                     `json:"sqlite_page_bytes,omitempty"`
	SQLiteCapBytes  int64                     `json:"sqlite_cap_bytes,omitempty"`
	Raw             nex.ShardedGoalStoreStats `json:"-"`
}

type EvidenceProtocolSpec struct {
	ID                string `json:"id"`
	ProtocolID        string `json:"protocol_id,omitempty"`
	TaskName          string `json:"task_name,omitempty"`
	ExpectedHead      string `json:"expected_head,omitempty"`
	ExpectedAuthority string `json:"expected_authority,omitempty"`
}

type AccordActuationResult struct {
	GateID             string          `json:"gate_id"`
	AccordID           string          `json:"accord_id"`
	Head               string          `json:"head"`
	WinningOptionID    string          `json:"winning_option_id"`
	WinningCommitment  string          `json:"winning_commitment"`
	BindingKind        nex.BindingKind `json:"binding_kind"`
	Disposition        string          `json:"disposition,omitempty"`
	ActionHash         string          `json:"action_hash,omitempty"`
	ParametersHash     string          `json:"parameters_hash,omitempty"`
	Verified           bool            `json:"verified"`
	Actuated           bool            `json:"actuated"`
	CreatedTaskName    string          `json:"created_task_name,omitempty"`
	CreatedTaskID      string          `json:"created_task_id,omitempty"`
	ProtocolIDs        []string        `json:"protocol_ids,omitempty"`
	AffectedTasks      []string        `json:"affected_tasks,omitempty"`
	AppliedDisposition string          `json:"applied_disposition,omitempty"`
	Error              string          `json:"error,omitempty"`
	Summary            string          `json:"summary,omitempty"`
	ActuatedAt         time.Time       `json:"actuated_at"`
}

func (e *EvidenceProtocolSpec) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if len(trimmed) >= 2 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if IsHex64(s) {
			low := strings.ToLower(s)
			e.ProtocolID = low
			e.ID = "proto-" + low[:12]
		} else {
			e.TaskName = SanitizeName(s)
			e.ID = SanitizeName(s)
		}
		return nil
	}
	type alias EvidenceProtocolSpec
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*e = EvidenceProtocolSpec(a)
	return nil
}

func SanitizeName(s string) string {
	// Zero-alloc ASCII fast path for already-sanitized names.
	if n := len(s); n > 0 && n <= 60 && s[0] != '-' && s[n-1] != '-' {
		clean := true
		for i := 0; i < n; i++ {
			c := s[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
				clean = false
				break
			}
		}
		if clean {
			return s
		}
	}
	var b strings.Builder
	b.Grow(min(len(s), 60))
	for _, r := range strings.TrimSpace(s) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 60 {
		out = out[:60]
	}
	return out
}

func IsHex64(s string) bool { return isLowerHexRange(s, 64, 64) }

func isLowerHexRange(s string, minLen, maxLen int) bool {
	if len(s) < minLen || len(s) > maxLen || len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
