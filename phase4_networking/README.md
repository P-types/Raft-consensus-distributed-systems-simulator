# Phase 4 — Real Networking

Same Raft logic as Phases 2-3 (election + log replication), but now every
node is a genuinely separate OS process talking over real TCP — not
function calls standing in for RPCs.

**Important**: this code was written without being able to compile/run it
first (the sandbox it was built in has no access to the Go toolchain or
Go's module proxy). It's a careful, direct translation of the Python logic
we already tested thoroughly in Phases 2-3, but **you're the first one to
actually run it**. If `go build` fails or something behaves oddly, paste
the exact error back and we'll fix it together — that's a normal part of
building distributed systems, not a sign something's fundamentally wrong.

## Why `net/rpc` instead of gRPC

I originally recommended gRPC for this phase. Switched to Go's standard
library `net/rpc` instead, specifically because of the constraint above:
gRPC needs the `protoc` code-generation toolchain plus fetching the
`grpc-go` package, both extra things that could fail in ways I couldn't
pre-check. `net/rpc` is zero-dependency stdlib — `go build` alone compiles
it, nothing to fetch. This is a real engineering tradeoff worth explaining
in an interview: "I used net/rpc for the first working version to minimize
toolchain risk, with gRPC as a planned upgrade" is a perfectly good answer.
(See `docs/decisions.md`.)

## Prerequisites

Install Go if you don't have it: https://go.dev/dl/ (any 1.22+).
Check with:
```
go version
```

## Running a 3-node cluster

Open **3 separate terminals**, one per node, all `cd`'d into
`phase4_networking/`:

**Terminal 1:**
```
go run ./cmd/node --id=A --address=localhost:9001 --peers=localhost:9002,localhost:9003
```

**Terminal 2:**
```
go run ./cmd/node --id=B --address=localhost:9002 --peers=localhost:9001,localhost:9003
```

**Terminal 3:**
```
go run ./cmd/node --id=C --address=localhost:9003 --peers=localhost:9001,localhost:9002
```

Within ~300-600ms one of them will time out, become a candidate, and
(assuming it can reach the others) win an election. You'll see something
like:
```
2026/07/07 12:00:00 [B] timed out -> CANDIDATE for term 1
2026/07/07 12:00:00 [B] WON election for term 1 -> LEADER
```
in that node's terminal.

## Things to try

1. **Submit a command.** In whichever terminal became leader, type:
   ```
   propose SET x=1
   ```
   Then type `status` in each of the 3 terminals — all three logs should
   converge on the same entry within a couple heartbeat intervals (~50ms).

2. **Try proposing on a non-leader.** Type `propose SET y=2` in a follower's
   terminal — it should tell you it's not the leader instead of silently
   failing.

3. **Kill the leader.** Press Ctrl+C in the leader's terminal (or type
   `quit`). Within ~300-600ms, watch the remaining two elect a new leader —
   this is the real payoff of Phase 4: you're watching actual failure
   recovery over a real network, not a simulated one.

4. **Propose on the new leader**, confirm the survivors converge again.

## What's genuinely different from the Python simulation

- Real TCP sockets, real timeouts, real goroutines — a slow or dead peer
  actually has to be timed out (200ms per RPC call here), not just skipped
  in a loop.
- A mutex (`sync.Mutex`) protecting all node state — this didn't exist in
  the single-threaded Python version because nothing could race there.
  Every RPC handler and every background loop touching node state must
  hold it.
- Heartbeats are continuous (every 50ms) rather than triggered once per
  `client_request()` like the Python `Cluster.replicate_once()` — this is
  closer to how real Raft implementations behave.
