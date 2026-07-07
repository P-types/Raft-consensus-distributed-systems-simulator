# Decisions Log

Short entries, written as decisions are made — not reconstructed later.
Format: date, decision, reason.

---

**2026-07-04** — Chose Python (not Go) for Phases 1-3.
Reason: want to get the Raft algorithm itself correct before introducing a
new language + real networking at the same time. Go is a strong candidate
for Phase 4 onward once the logic is proven, since gRPC + goroutines map
naturally onto Raft's concurrent RPC-driven design, and it's what real
implementations (etcd) use.

**2026-07-04** — Phase 1 kept deliberately network-free.
Reason: if the state machine logic (term handling, state transitions) has
bugs, no amount of correct networking code will produce a correct Raft
implementation. Isolate and verify the core logic first.

**2026-07-06** — Implemented the current-term-only commit rule from day one,
not the naive "commit whenever majority replicates" version.
Reason: the naive version has a known correctness bug (Raft paper's Figure 8)
where an old-term entry can get committed then effectively un-committed
after a leader crash. Building it correctly from the start, with a test
proving the rule matters, is a stronger story than fixing it later.

**2026-07-07** — Switched to Go for Phase 4 (as planned since Phase 1), but
used the standard library `net/rpc` instead of gRPC.
Reason: gRPC requires the `protoc` code-generation toolchain and fetching
the external `grpc-go` module — both extra dependencies I could not
pre-verify in the environment this code was written in (no access to the
Go module proxy or protobuf compiler). `net/rpc` is pure standard library,
so `go build` alone compiles it with zero external fetches. Correctness and
"actually compiles on the first try" mattered more here than using the
fully industry-standard RPC framework. Planned as a later upgrade once this
version is confirmed working.
