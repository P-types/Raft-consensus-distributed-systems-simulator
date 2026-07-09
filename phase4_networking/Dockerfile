# Multi-stage build. Stage 1 compiles the binary; stage 2 is a minimal
# image that just runs it — the final image doesn't need the Go toolchain
# at all, keeping it small.
#
# No `go mod download` step: this project has ZERO external dependencies
# (see docs/decisions.md — net/rpc instead of gRPC, HTTP polling instead
# of a WebSocket library), so there's nothing to fetch beyond the base
# images themselves.

FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod ./
COPY raft/ ./raft/
COPY cmd/ ./cmd/
RUN CGO_ENABLED=0 GOOS=linux go build -o /node ./cmd/node

FROM alpine:3.19
RUN adduser -D -H raftuser
COPY --from=builder /node /node
USER raftuser
ENTRYPOINT ["/node"]
