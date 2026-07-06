"""
Phase 3: Divergent follower log demo.

Scenario: follower D has some UNCOMMITTED entries from an old, stale term
(e.g. it was talking to a leader that crashed before those entries got
replicated anywhere else). A new leader gets elected with a DIFFERENT log.
When the new leader sends AppendEntries, D's stale entries must be
discarded and overwritten — this is what "leader's log always wins"
actually looks like in practice.
"""

from raft_node import RaftNode, AppendEntriesArgs, LogEntry, NodeState

print("=== Setup: leader has a clean, committed log. Follower D has diverged. ===\n")

leader = RaftNode(node_id="LEADER")
leader.state = NodeState.LEADER
leader.current_term = 3
leader.log = [
    LogEntry(term=1, command="SET a=1"),
    LogEntry(term=1, command="SET b=2"),
    LogEntry(term=3, command="SET c=3"),   # leader's current-term entry
]
leader.next_index = {"D": 4}   # optimistic: assumes D is fully caught up (real become_leader() behavior)
leader.match_index = {"D": 0}

follower_d = RaftNode(node_id="D")
follower_d.current_term = 2
follower_d.log = [
    LogEntry(term=1, command="SET a=1"),   # matches leader — good
    LogEntry(term=2, command="SET b=999"), # DIVERGED — leader has a different
                                            # entry at index 2 (term 1, not 2)
]

print(f"Leader's log:   {[(e.term, e.command) for e in leader.log]}")
print(f"Follower D log: {[(e.term, e.command) for e in follower_d.log]}\n")

round_num = 1
while True:
    print(f"=== Round {round_num}: leader sends AppendEntries, next_index[D]={leader.next_index['D']} ===")
    args = leader.build_append_entries_for("D")
    print(f"  prev_log_index={args.prev_log_index}, prev_log_term={args.prev_log_term}, "
          f"entries being sent={[(e.term, e.command) for e in args.entries]}")

    result = follower_d.handle_append_entries(args)
    print(f"  D's response: success={result.success}, match_index={result.match_index}")
    leader.handle_append_entries_response("D", result, total_nodes=2)

    print(f"  D's log now: {[(e.term, e.command) for e in follower_d.log]}\n")

    if result.success:
        break
    round_num += 1
    if round_num > 10:
        print("Something's wrong — too many rounds without converging.")
        break

print(f"\n=== Final check: D's log now matches leader's exactly? "
      f"{[(e.term, e.command) for e in follower_d.log] == [(e.term, e.command) for e in leader.log]} ===")
