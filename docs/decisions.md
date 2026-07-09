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

**2026-07-07** — Built Phase 5 (persistence + partition simulation)
directly into the phase4_networking codebase instead of a separate
phase5_fault_tolerance module.
Reason: this isn't new standalone logic — it's safety-critical behavior
bolted onto the SAME nodes and RPC handlers from Phase 4. Duplicating the
whole Go module would mean two divergent copies of the same node logic to
keep in sync, which is a maintenance trap, not a clean phase boundary.
phase5_fault_tolerance/ contains only a README describing test scenarios
that exercise the (now enhanced) phase4_networking code.

**2026-07-07** — Partition simulation blocks by peer ID at the application
layer (RPC handlers + pre-dial checks), not by dropping real packets.
Reason: real packet-level partition simulation (e.g. iptables rules, a
proxy layer) is significantly more infrastructure for the same teaching
value at this stage. The application-layer version still proves the actual
safety property that matters (a partitioned leader can't illegally commit),
which is the point of this phase. Worth naming as a simplification if asked.

**2026-07-08** — Fixed a real bug found by actually running Phase 4: a
sitting leader would spontaneously demote itself back to candidate roughly
every 300-600ms forever, spamming new elections (observed as terms racing
up past 200+ within seconds).
Root cause: the election-timeout timer in main.go only got reset when this
node heard from ANOTHER node (via resetElectionTimer, called inside
HandleRequestVote/HandleAppendEntries) — nothing ever reset it just for
being leader. So a leader's own stale timer kept firing, calling
RunForElection(), which called becomeCandidate() unconditionally — even
when already Leader — silently overwriting its own leadership.
Fix: two layers. (1) main.go's timer loop now checks node.IsLeader() before
calling RunForElection() at all — a leader relies on its heartbeats, not
this timer. (2) RunForElection() itself also checks state defensively and
refuses to proceed if already Leader, so the method is safe to call from
anywhere without relying on the caller to have checked first.
This is a good example of exactly the kind of bug integration testing
catches that unit tests and code review don't: everything about term
handling and vote-granting was correct in isolation (proven by the Phase
2/3 Python tests), but the INTERACTION between "leader" and "election
timer" as two separate concurrent mechanisms was missing a case.

**2026-07-08** — Fixed a real Windows bug found by actually running the
project: persistLocked() was failing every write with "Access is denied"
on os.Rename.
Root cause: the repo lives inside a OneDrive-synced folder
(~/OneDrive/Documents/.../raft-sim). OneDrive's sync agent transiently
opens files to upload/index them, and Windows refuses to rename over a
file that's currently open by another process — this is a normal race
with the sync agent, not a logic bug in the persistence code.
Fix: retry the rename up to 5 times with a short increasing backoff
(20ms, 40ms, 60ms...) before giving up. Tradeoff worth knowing: this retry
happens while holding the node's mutex (since persistLocked is always
called from within a locked section), so a persistently locked file could
block that node for up to ~300ms in the worst case — acceptable for this
project's scale, but a production system would likely want to persist
outside the lock (e.g. a buffered write-behind log) instead. The more
robust real-world fix is simply excluding the repo folder from OneDrive
sync entirely, which avoids the race altogether.

**2026-07-08** — Phase 6 dashboard polls a plain HTTP /status endpoint
every 500ms instead of using real WebSockets.
Reason: same constraint as the gRPC-vs-net/rpc decision in Phase 4 — a
real WebSocket server in Go needs either a third-party library or a
hand-rolled protocol implementation, both risky without compile access.
Polling every 500ms is visually indistinguishable from push at this scale
and keeps the project's zero-external-dependency property intact.

**2026-07-09** — Added HTTP endpoints (POST /propose, /partition, /heal)
specifically to support Phase 7's containerized cluster.
Reason: the interactive terminal CLI from Phase 4/5 assumes a TTY attached
to stdin, which containers run detached typically don't have. Rather than
requiring `docker attach` gymnastics for every command, made the whole
cluster remotely controllable via curl — this also unlocked writing an
actual automated chaos test (phase7_docker/chaos_test.sh) that verifies
safety properties programmatically instead of requiring a human to read
terminal output.

**2026-07-09** — Fixed a real bug surfaced by planning for Docker (before
even running it): main.go's CLI loop blocked on os.Stdin — in a container
with no TTY, stdin closes immediately (EOF), which would make that loop
exit right away and, since it lived directly in main(), take the whole
process down with it seconds after starting.
Fix: moved the CLI into a background goroutine; main() now blocks on an
empty select{} instead, so the process stays alive (serving RPC/HTTP)
regardless of whether a terminal is attached. This is a good example of a
bug FOUND BY REASONING about a new deployment target before running
anything, rather than by trial and error — worth being able to explain the
difference between the two kinds of debugging in an interview.
