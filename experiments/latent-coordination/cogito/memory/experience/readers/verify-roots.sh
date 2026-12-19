#!/usr/bin/env bash
# Run from the private cohort directory after all its assignments have settled.
set -euo pipefail
umask 077
data="$(cd ../data && pwd -P)"
[[ "$NECTERE_DATA_DIR" = "$data" && "$NECTERE_RUNTIME_FILE" = "$data/runtime.json" && "$NECTERE_AUTO_DAEMON" = 0 ]]
runtime="$NECTERE_RUNTIME_FILE"
port=$(jq -er '.port | select(type=="number" and .==floor and .>0 and .<=65535)' "$runtime")
count=$(jq -er 'length | select(.>0 and .<=100)' assignments.json)
for ((n=1; n<=count; n++)); do
    printf -v dir 'trials/%03d' "$n"
    jq -e '.Ended | startswith("0001") | not' "$dir/observation.json" >/dev/null
    id=$(jq -er '.ID|select(test("^swm-[a-z0-9-]+$"))' "$dir/root.json")
    [[ -f "$data/swarms/$id/nexum.db" ]]
    # The CLI returns nonzero on a negative verification verdict. Preserve
    # negative verdicts, but require a well-formed reply from this exact root.
    { "${DAG_CTL:-dag-ctl}" swarm verify "$id" --raw || true; } |
        jq -ce --arg id "$id" 'select(.swarm_id==$id and (.all_verified|type)=="boolean")
            |{all_verified,goal_plan_verified,total_checked}' > "$dir/verified.tmp"
    mv "$dir/verified.tmp" "$dir/verified.json"
    jq -er --argjson p "$port" 'select(.port==$p)|.token|select(type=="string" and length>0)
        | "X-Sidecar-Token: "+.' "$runtime" |
        curl -q -fsS --noproxy '*' --max-time 12 -H @- "http://127.0.0.1:$port/api/swarms/$id/usage" |
        jq -ce 'select((.total|type)=="object") |
            {input_tokens:.total.input_tokens,output_tokens:.total.output_tokens,
             cache_tokens:.total.cache_read_tokens,model_calls:.total.model_calls,
             items:(.breakdown|length),partial:(.partial//false),conversations,
             direct_seed_count:(.direct_seed_count//0)}' > "$dir/usage.tmp"
    mv "$dir/usage.tmp" "$dir/usage.json"
done
jq -sc '{verified:map(select(.all_verified and .goal_plan_verified))|length,checks:map(.total_checked)|add}' trials/*/verified.json
jq -sc '{observed:length,partial:map(select(.partial))|length,conversations:map(.conversations)|add}' trials/*/usage.json
