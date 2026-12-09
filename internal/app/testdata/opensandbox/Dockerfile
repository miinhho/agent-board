ARG BASE_IMAGE
FROM ${BASE_IMAGE}
COPY --chmod=0755 grpcurl /usr/local/bin/grpcurl
COPY --chmod=0644 waitpoint.sh control-ca.pem execution.binpb /opt/agent-board/
