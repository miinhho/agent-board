#!/bin/sh
set -eu

rpc() {
    PROBE_TOKEN=$(cat /opt/agent-board/token) \
        grpcurl -max-time 8 -expand-headers -cacert /opt/agent-board/ca.pem -protoset /opt/agent-board/execution.binpb \
        -H 'authorization: bearer ${PROBE_TOKEN}' -d "$2" \
        "$AGENT_BOARD_EXECUTION_ADDRESS" "execution.v1.ExecutionService/$1"
}

run=$(printf '{"runId":"%s"}' "$AGENT_BOARD_RUN_ID")
attempt=$(printf '"runId":"%s","attemptId":"%s"' "$AGENT_BOARD_RUN_ID" "$AGENT_BOARD_ATTEMPT_ID")
checkpoint=$(printf 'sandbox checkpoint' | base64)
signal=$(printf '{"approved":true}' | base64)
state=$(rpc GetRun "$run")
if printf '%s\n' "$state" | grep -q '"checkpoint"'; then
    printf '%s\n' "$state" | grep -F "\"checkpoint\": \"$checkpoint\"" >/dev/null
    printf '%s\n' "$state" | grep -F "\"signalPayload\": \"$signal\"" >/dev/null
    exit 0
fi

rpc SaveCheckpoint "{$attempt,\"checkpoint\":\"$checkpoint\"}" >/dev/null
rpc PrepareWait "{$attempt,\"key\":\"sample-wake\"}" >/dev/null
rpc ParkAttempt "{$attempt,\"key\":\"sample-wake\"}" >/dev/null
