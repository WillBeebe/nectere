package coordination

import (
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Operation is the first token of a v1 coordination message. Zero is invalid.
// Both tables are frozen in wire order. A vocabulary change requires a new
// protocol version and bundle. Extension keys are spelled out as field names.
type Operation uint16

var operations = strings.Fields(`
	host_hello host_heartbeat host_capacity repo_sync_probe repo_sync_heads
	task_dispatch task_dispatch_batch review_request task_cancel task_progress
	mid_task_taper mid_task_taper_ack work_report witness_review
	accord_vote_request accord_vote_submit board_delta blackboard_promote
	child_swarm_dispatch child_swarm_prune child_rollup_return
	artifact_chunk artifact_ack artifact_range_req artifact_range_resp backpressure
	workspace_announce workspace_lease_delta workspace_message workspace_blackboard
	workspace_digest workspace_digest_req custody_apply custody_apply_reply custody_status custody_status_reply
	swarm_list swarm_list_resp swarm_init swarm_init_resp swarm_join swarm_join_resp
	swarm_rpc swarm_rpc_resp member_wake operator_read operator_read_resp
	decision_eval decision_eval_resp compute_req compute_resp
	fabrica_reserve fabrica_extend fabrica_release fabrica_capacity fabrica_resp
	packet_manifest packet_data packet_have packet_want packet_ack packet_seal
	fari_request fari_response fari_segment fari_wake
	board_post board_read task_create task_claim task_resolve task_mutate
	worker_spawn worker_manage swarm_status accord_open accord_propose accord_vote
	accord_resolve accord_attest accord_promote blackboard_put blackboard_query
	artifact_read wait steer budget_transfer
`)

var fields = strings.Fields(`
	nectere_proto msg_id operation_id swarm_id member_name task_name task_id generation
	slot content summary outcome dissent assessment attestation purpose acceptance_criteria
	outputs dissent_policy witnesses assignee report_summary artifact_digest artifact_preview
	artifact_transfer_id artifact_sha256 brief agent model_requested model_enum model_label
	cost_tier permission_policy workspace_uris owned_paths read_paths read_only rework_notes
	conv_id dissenter daemon_pub hello_nonce echo_nonce hello_sig target_number capacity
	nexum_version agreement_protocol capabilities sent_at_unix_ms lane_kind lane_index
	batch_ops echo_sent_at_unix_ms heartbeat_ack dual_lane accepts_self repo_fingerprint
	repo_tips probe_id gate_id option_id rationale payload child_swarm_id parent_task_name
	reason delegation_grant_raw rollup_raw blackboard_seed_raw blackboard_entry_raw
	proof_archive_transfer_id proof_archive_sha256 code_sync code_sync_sha256 code_syncs
	code_sync_sha256s chunk ack queue_depth dropped board_delta token_usage usage_detail
	task_progress mid_task_taper mid_task_taper_ack workspace_announce_raw workspace_lease_delta_raw
	workspace_event_raw request_full_sync workspace_digests workspace_prefixes custody_request_id
	custody_payload artifact_packet_ref artifact_pull signed_work_report artifact_range_req
	artifact_range_resp transfer_id kind total_sha256 index total data_b64 received_up_to missing complete
	from to request response action peer decision tokens text reply_to after_seq limit
	root id sender seq frames threads count next_after_seq data sha256 part error
	signing_key encryption_key signature
`)

var vocabulary = nex.Hash([]any{Protocol, operations, fields})

var opIndex = index(operations, 1)
var fieldIndex = index(fields, firstField)

func index(names []string, start byte) map[string]byte {
	out := make(map[string]byte, len(names))
	for i, s := range names {
		out[s] = byte(i) + start
	}
	return out
}

// Lookup returns the exact case-sensitive operation code.
func Lookup(name string) (Operation, bool) {
	code, ok := opIndex[name]
	return Operation(code), ok
}

func (op Operation) String() string {
	if op == 0 || int(op) > len(operations) {
		return ""
	}
	return operations[op-1]
}
