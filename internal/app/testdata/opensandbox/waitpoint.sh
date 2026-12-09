#!/bin/sh
set -eu
token=$(cat /tmp/agent-board-waitpoint-token)

rpc() {
    PROBE_TOKEN=$token \
        grpcurl -max-time 8 -expand-headers -cacert /opt/agent-board/control-ca.pem -protoset /opt/agent-board/execution.binpb \
        -H 'authorization: bearer ${PROBE_TOKEN}' -d "$2" \
        "$AGENT_BOARD_EXECUTION_ADDRESS" "execution.v1.ExecutionService/$1"
}

run=$(printf '{"runId":"%s"}' "$AGENT_BOARD_RUN_ID")
attempt=$(printf '"runId":"%s","attemptId":"%s"' "$AGENT_BOARD_RUN_ID" "$AGENT_BOARD_ATTEMPT_ID")
checkpoint=$(printf 'sandbox checkpoint' | base64)
signal=$(printf '{"approved":true,"run_id":"%s"}' "$AGENT_BOARD_RUN_ID" | base64 -w 0)
state=$(rpc GetRun "$run")
printf '%s\n' "$state" | grep -F "\"id\": \"$AGENT_BOARD_RUN_ID\"" >/dev/null
printf '%s\n' "$state" | grep -F "\"activeAttemptId\": \"$AGENT_BOARD_ATTEMPT_ID\"" >/dev/null
if printf '%s\n' "$state" | grep -q '"checkpoint"'; then
    printf '%s\n' "$state" | grep -F "\"checkpoint\": \"$checkpoint\"" >/dev/null
    printf '%s\n' "$state" | grep -F "\"signalPayload\": \"$signal\"" >/dev/null
    printf '%s %s\n' "$AGENT_BOARD_RUN_ID" "$AGENT_BOARD_ATTEMPT_ID" > /tmp/agent-board-waitpoint-resumed
    exit 0
fi

rpc SaveCheckpoint "{$attempt,\"checkpoint\":\"$checkpoint\"}" >/dev/null
rpc PrepareWait "{$attempt,\"key\":\"sample-wake\"}" >/dev/null
rpc ParkAttempt "{$attempt,\"key\":\"sample-wake\"}" >/dev/null
