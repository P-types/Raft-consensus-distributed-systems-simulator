# Raft Notes

My own working notes on Raft, written as I build each phase. Goal: by the end,
I should be able to explain any of this out loud without looking anything up.

## Phase 1 — Node state

- Every node is always in exactly one of three states: **Follower**,
  **Candidate**, or **Leader**. Nodes start as Followers.
- A **term** is a monotonically increasing counter, incremented every time
  a new election starts. It acts like a logical clock — if node A sees a
  message from a term higher than its own, it knows that message is more
  "current" than anything it knows, and it must defer to it.
- The core safety rule I'll be leaning on constantly: **a node always
  adopts the higher term it sees, and steps down to Follower when it does.**
  This is what prevents two leaders from both thinking they're in charge.
- `voted_for` matters because Raft guarantees at most one vote per node per
  term — this is the mechanism that makes majority votes meaningful (a
  candidate can't just ask the same node twice and count it as 2 votes).

## Phase 2 — Leader election

- Each node runs its own **randomized election timeout** (150-300ms range,
  per the paper). Nobody tells a node to start an election — it just times
  out on its own if it hasn't heard from a leader.
- The randomization is the actual trick that makes elections converge fast:
  if all nodes timed out at once, they'd tie constantly. Random timeouts mean
  one node almost always gets a head start.
- `RequestVote` RPC: candidate sends its term + own id. Voter says yes/no.
- A voter grants a vote if: (a) the candidate's term is >= its own, AND
  (b) it hasn't already voted for someone else in that term.
- Rule (b) is what actually makes "majority" meaningful — without it a
  candidate could ask the same node twice and fake a majority.
- Split votes ARE possible and are NOT a bug — if two candidates tie exactly,
  nobody reaches majority, and the term just... expires. Both go back to
  being followers-ish and re-try with fresh random timeouts next round.
  I proved this deliberately in `demo_split_vote.py` — first attempt
  accidentally showed one candidate sweeping both remaining votes (a bug in
  MY DEMO, not the algorithm — I hadn't interleaved the requests), fixed by
  interleaving so both candidates grab exactly one vote each = true 2-2 tie
  in a 4-node cluster (majority=3).

## Phase 3 — Log replication

- `AppendEntries` RPC carries `prev_log_index`/`prev_log_term` — this is the
  **consistency check**. A follower only accepts new entries if it can prove
  its own log already agrees with the leader up to that point.
- If the check fails, the follower says so and reports how far its log
  actually goes (`match_index`). The leader backs off `next_index` and
  retries — potentially multiple rounds, walking backward until it finds
  the actual point of agreement. I saw this take 3 rounds in
  `demo_diverged_follower.py` for a follower with one stale uncommitted entry.
- **Conflict resolution**: if a follower has an entry at some index but it's
  from a DIFFERENT term than what the leader is sending, the follower
  truncates its log from that point on and takes the leader's version.
  "Leader's log always wins" — followers never get to keep divergent history.
- **The commit rule I almost got wrong**: it's tempting to commit an entry
  the moment a majority has replicated it, period. This is the Figure-8 bug
  in the Raft paper: a leader must ONLY commit-by-counting entries from its
  OWN CURRENT TERM. Older entries get committed as a side effect, indirectly,
  once a current-term entry commits alongside them. Proved this explicitly
  in `test_leader_does_not_commit_old_term_entry_by_count_alone` — a majority
  having an old-term entry is NOT enough on its own.
- Noticed while testing: a follower's `commit_index` always lags the
  leader's by one round, since `leader_commit` only piggybacks on the NEXT
  AppendEntries — not a bug, just how the protocol naturally behaves.

## Phase 4 — Real networking (Go)

- Switched languages here on purpose — see `docs/decisions.md` for why Go,
  and why `net/rpc` instead of gRPC.
- The single biggest change from the Python simulation isn't the RPC
  mechanism, it's **concurrency**: the Python cluster was single-threaded,
  so nothing could race. Real node processes have RPC handlers, election
  timers, and heartbeat loops all touching the same state from different
  goroutines — hence `sync.Mutex` guarding every field.
- Every RPC call now needs an explicit timeout (I used 200ms). Without one,
  a single dead/slow peer would hang the whole election or replication
  round forever — this doesn't come up at all in an in-process simulation,
  which is exactly why Phase 4 matters as its own step.
- Heartbeats are continuous now (leader sends AppendEntries to everyone
  every 50ms, whether or not there's new data) — this is what actually
  keeps followers from timing out during normal operation, not just a
  one-shot replication call.
- I could NOT run/compile this code myself before handing it off (no Go
  toolchain access in the environment I built it in) — this is the first
  phase where the person building this project is doing the actual first
  compile and debug pass, which is realistic: you won't always have your
  tools review code before you run it for real.

## Phase 5 — Fault tolerance (persistence + simulated partitions)

- **Persistence**: CurrentTerm, VotedFor, and Log are the ONLY things that
  must survive a crash (NextIndex/MatchIndex/CommitIndex are volatile —
  they get safely rebuilt after any restart). Writing atomically (temp file
  + rename) matters: a crash mid-write must never leave a half-written,
  corrupt state file behind.
- The whole point of persistence: a restarted node must not vote twice in
  the same term. Without it, a crash+restart could silently break the one
  guarantee that makes majority elections safe.
- **Simulated partitions**: implemented at the application layer
  (BlockPeer/UnblockPeer), checked on both the sending side (skip dialing a
  blocked peer) and the receiving side (reject RPCs whose sender is
  blocked) — a real partition cuts both directions, so the simulation
  needs to as well, not just one side.
- The best proof this all actually works: a leader fully cut off from the
  majority CANNOT advance its commit_index no matter how many client
  requests it accepts locally — meanwhile the majority side elects a new
  leader and keeps making real progress. When the old leader is healed, it
  discovers the higher term via AppendEntries and discards its own
  uncommitted, orphaned entry in favor of the majority's log. That's Raft's
  entire safety argument, observable end to end.

## Phase 6 — Live dashboard

- `/status` on each node is a plain JSON snapshot (state, term,
  commit_index, voted_for, log) — deliberately separate from the Raft RPC
  machinery itself. Mixing "protocol" endpoints with "observability"
  endpoints would make the RPC surface harder to reason about.
- CORS matters here in a way it never has before in this project: the
  dashboard (opened as a local file, or hosted anywhere) is a DIFFERENT
  origin than localhost:9001/9002/9003, so the browser blocks the fetch
  unless the server explicitly allows it (Access-Control-Allow-Origin).
  Newer Chrome versions add another layer (Private Network Access) for
  any page trying to reach a localhost/private address — needed an extra
  header and explicit OPTIONS preflight handling for that.
- The split-brain detector (red banner if 2+ nodes claim LEADER in the same
  term) is the most valuable part of this dashboard, not just decoration —
  it's a LIVE assertion of Raft's core safety property. If my election
  logic had a bug, this is exactly the kind of thing that would catch it
  visually, immediately, instead of buried in interleaved terminal logs
  from 3 separate processes.

## Phase 7 — Containerization

- Inside a container, "localhost" means "this container only" — NOT the
  host machine, and NOT other containers. Peers must be addressed by their
  Docker Compose SERVICE NAME (e.g. "node-b:9002"), which Compose resolves
  via its own internal DNS on the shared network. Binding address also
  changes: ":9001" (all interfaces) instead of "localhost:9001", or other
  containers literally cannot reach this one.
- The stdin/TTY issue was the most interesting bug of this phase, and I
  found it by reasoning about the deployment target BEFORE running
  anything, not by trial and error: a container run without `-it` has
  stdin closed immediately, and my CLI loop lived directly in main() —
  meaning the process would have exited itself seconds after starting.
  Moving the CLI to a goroutine and blocking main() forever fixed it.
- Adding HTTP control endpoints (propose/partition/heal) turned out to be
  worth more than just "Docker compatibility" — it made the whole cluster
  scriptable, which directly enabled the automated chaos test. Manual
  terminal-based fault injection (Phase 5) proves the behavior once, by
  hand; a script that curls the same endpoints and asserts on the results
  proves it EVERY time, automatically, which is a meaningfully stronger
  claim about the implementation's correctness.
