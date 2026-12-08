# The published Cube guest supplies its entrypoint, user and tools. Replace only
# envd with the upstream revision that fixed selection among concurrent tags.
FROM golang:1.26.10-bookworm@sha256:5de7c99eb78ca5e515a4c340235d0955ec5964a5071c492c15503d7c267da473 AS builder
WORKDIR /src
RUN git init -q && git fetch --depth=1 https://github.com/e2b-dev/infra.git 67b318240f4b6acc497411aa968b817b338f62e6 && git checkout --detach FETCH_HEAD
WORKDIR /src/packages/envd
RUN CGO_ENABLED=0 GOWORK=off go build -trimpath -ldflags '-s -w -X main.commitSHA=67b318240f4b6acc497411aa968b817b338f62e6' -o /out/envd .

FROM ghcr.io/tencentcloud/cubesandbox-base@sha256:a1dd972a4eef85448f967daed3bda42c6be2b7f42bf64c1f4d38e63b3e935472
COPY --from=builder /out/envd /usr/bin/envd
ENV ENVD_REF=67b318240f4b6acc497411aa968b817b338f62e6
RUN printf '%s\n' "$ENVD_REF" > /etc/cubesandbox-envd-ref
LABEL io.cubesandbox.envd.ref="67b318240f4b6acc497411aa968b817b338f62e6"
