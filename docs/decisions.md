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
