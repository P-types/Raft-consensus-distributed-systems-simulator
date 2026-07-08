# Phase 5 — Fault Tolerance

The code for this phase lives in `../phase4_networking/` — persistence and
partition simulation were added directly to that codebase rather than
duplicated into a separate module. See `docs/decisions.md` for why.

Two new capabilities, two scenarios to actually go test them.

## Scenario 1 — Crash recovery without breaking safety

**The risk this proves**: if a node forgets who it voted for after a crash,
it could vote twice in the same term — breaking the majority guarantee that
makes elections safe at all.

1. Start the 3-node cluster as usual (see `phase4_networking/README.md`).
2. Note who the leader is. In a FOLLOWER's terminal, type `quit`.
3. Notice a `raft-state-<id>.json` file now exists in `phase4_networking/`
   for that node — open it, you'll see its `CurrentTerm`, `VotedFor`, and
   `Log` saved.
4. Restart that same node with the exact same command you used originally.
5. Check the startup log line: `state file: ... (term=X, votedFor="...",
   N log entries restored)` — it remembered exactly where it left off.
6. Type `status` on it — its log should already match the other nodes (it
   may need one heartbeat cycle to fully catch up on anything it missed
   while it was down).

## Scenario 2 — Partition: majority side vs minority side

**The risk this proves**: a leader that gets cut off from the majority must
NOT be able to keep committing new entries — otherwise you could end up
with two different "committed" histories, which is the one thing Raft
exists to prevent.

1. Start the 3-node cluster. Note the leader (say it's `A`).
2. In `A`'s terminal: `partition B` then `partition C` — `A` is now cut off
   from everyone (a full partition of the leader).
3. Try `propose SET x=1` on `A`. It'll accept it locally (it doesn't know
   it's alone yet) — but type `status` a few times over the next second:
   `commit_index` will NOT advance. `A` has no way to reach a majority, so
   this entry is stuck, unconfirmed — correctly so.
4. Meanwhile, watch `B` and `C`'s terminals: within ~300-600ms, one of them
   times out (having stopped hearing from `A`) and starts an election. Since
   `B` and `C` can still reach each other, one of them wins — **a new
   leader emerges on the majority side** even though the old leader `A` is
   still technically running.
5. Propose something on the new leader (`B` or `C`) — it commits normally.
6. Now heal `A`: in `A`'s terminal, `heal B` and `heal C`.
7. Watch `A`'s terminal — it should soon see an `AppendEntries` from the new
   leader with a higher term, and step down to follower, adopting the
   majority's log (its own uncommitted `SET x=1` gets silently discarded —
   check `status` on `A` afterward and confirm its log now matches the
   majority's, not its own stale entry).

If you see step 7 actually happen — a former leader cleanly stepping down
and adopting the correct log — that's the entire point of this project
working end to end.

## Known simplification worth knowing about

Partitioning is done at the application level (`BlockPeer`/`UnblockPeer` —
each node just chooses to ignore a peer, checked in the RPC handlers and
before dialing out) rather than by actually dropping TCP packets. A node's
`match_index` for a peer it just partitioned isn't reset — it stays at
whatever it was before the partition. This doesn't affect the demo above
(new proposals need match_index to reach the NEW index, which a blocked
peer can never do), but it's a simplification worth being able to explain
if asked: "how exactly are you simulating the partition?"
