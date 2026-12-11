#!/bin/sh
set -eu
token=$(cat /tmp/agent-board-waitpoint-token)
authority=$2

rpc() {
    PROBE_TOKEN=$token \
        grpcurl -max-time 8 -expand-headers -cacert /opt/agent-board/control-ca.pem -protoset /opt/agent-board/execution.binpb \
        -H 'authorization: bearer ${PROBE_TOKEN}' -H "x-agent-board-authority-id: $authority" -d "$2" \
        "$AGENT_BOARD_EXECUTION_ADDRESS" "execution.v1.ExecutionService/$1"
}

run=$(printf '{"namespace":"%s","runId":"%s"}' "$AGENT_BOARD_NAMESPACE" "$AGENT_BOARD_RUN_ID")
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

# The same token is admitted in both namespaces. The original Run and Attempt
# must not resolve in the other namespace, even for their actual owner.
assert_wrong_namespace() {
    method=$1
    if output=$(rpc "$method" "$2" 2>&1); then
        printf 'wrong-namespace %s unexpectedly succeeded\n' "$method" >&2
        exit 1
    fi
    if ! printf '%s\n' "$output" | grep -E '^[[:space:]]*Code: NotFound$' >/dev/null; then
        printf 'wrong-namespace %s: expected NotFound, got:\n%s\n' "$method" "$output" >&2
        exit 1
    fi
}
foreign=$(printf '"namespace":"%s",%s' "$1" "$attempt")
wrong_checkpoint=$(printf 'wrong namespace' | base64)
assert_wrong_namespace SaveCheckpoint "{$foreign,\"checkpoint\":\"$wrong_checkpoint\"}"
assert_wrong_namespace PrepareWait "{$foreign,\"key\":\"sample-wake\"}"
state_after_rejection=$(rpc GetRun "$run")
if printf '%s\n' "$state_after_rejection" | grep -q '"checkpoint"'; then
    echo "rejected SaveCheckpoint changed the original Run" >&2
    exit 1
fi

scope=$(printf '"namespace":"%s",%s' "$AGENT_BOARD_NAMESPACE" "$attempt")
rpc SaveCheckpoint "{$scope,\"checkpoint\":\"$checkpoint\"}" >/dev/null
rpc PrepareWait "{$scope,\"key\":\"sample-wake\"}" >/dev/null
assert_wrong_namespace ParkAttempt "{$foreign,\"key\":\"sample-wake\"}"
rpc ParkAttempt "{$scope,\"key\":\"sample-wake\"}" >/dev/null
