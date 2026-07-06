"""
Phase 3: Cluster simulation combining election (Phase 2) + replication.

Flow:
1. Elect a leader (reusing the Phase 2 mechanism)
2. Client submits commands to the leader
3. Leader replicates to followers via AppendEntries
4. commit_index advances once a majority has each entry
5. Followers catch up even if their logs have diverged
"""

import random
from raft_node import RaftNode, RequestVoteArgs, NodeState, LogEntry


ELECTION_TIMEOUT_RANGE = (150, 300)


class Cluster:
    def __init__(self, node_ids: list, seed: int | None = None):
        if seed is not None:
            random.seed(seed)

        self.node_ids = node_ids
        self.nodes = {nid: RaftNode(node_id=nid) for nid in node_ids}
        self.timeouts = {nid: random.randint(*ELECTION_TIMEOUT_RANGE) for nid in node_ids}
        self.leader_id: str | None = None

    def _log(self, msg: str):
        print(msg)

    def reset_timeout(self, node_id: str):
        self.timeouts[node_id] = random.randint(*ELECTION_TIMEOUT_RANGE)

    def elect_leader(self, max_ticks: int = 1000) -> str:
        """Same mechanism as Phase 2, but candidates now call become_leader
        with the full node list so leader/follower index tracking is set up."""
        for _ in range(max_ticks):
            self.timeouts = {nid: t - 1 for nid, t in self.timeouts.items()}
            expired = [nid for nid, t in self.timeouts.items() if t <= 0]

            for candidate_id in expired:
                node = self.nodes[candidate_id]
                if node.state == NodeState.LEADER:
                    continue

                node.become_candidate()
                self.reset_timeout(candidate_id)
                total = len(self.nodes)

                for voter_id, voter in self.nodes.items():
                    if voter_id == candidate_id:
                        continue
                    args = RequestVoteArgs(term=node.current_term, candidate_id=candidate_id)
                    result = voter.handle_request_vote(args)
                    won = node.receive_vote(result, total, voter_id, self.node_ids)
                    if won:
                        self.leader_id = candidate_id
                        self._log(f"Elected leader: {candidate_id} (term {node.current_term})")
                        return candidate_id

        raise RuntimeError("no leader elected within max_ticks")

    def client_request(self, command: str):
        """Client submits a command to the leader, which appends it locally
        then replicates to every follower, advancing commit_index."""
        if self.leader_id is None:
            raise RuntimeError("no leader elected yet")

        leader = self.nodes[self.leader_id]
        leader.client_append(command)
        self._log(f"Leader {self.leader_id} appended '{command}' at index {leader.last_log_index()}")

        self.replicate_once()

    def replicate_once(self):
        """One round of AppendEntries from leader to every follower. In a
        real cluster this happens continuously (heartbeats + on new entries);
        here we trigger it explicitly so the simulation is easy to follow."""
        leader = self.nodes[self.leader_id]
        total = len(self.nodes)

        for follower_id, follower in self.nodes.items():
            if follower_id == self.leader_id:
                continue

            args = leader.build_append_entries_for(follower_id)
            result = follower.handle_append_entries(args)
            advanced = leader.handle_append_entries_response(follower_id, result, total)

            status = "OK" if result.success else "REJECTED (log mismatch, backing up)"
            self._log(f"  {self.leader_id} -> {follower_id}: AppendEntries "
                      f"(prev_idx={args.prev_log_index}, {len(args.entries)} entries) => {status}")

            if advanced:
                self._log(f"  ** commit_index advanced to {leader.commit_index} **")

    def print_logs(self):
        for nid, node in self.nodes.items():
            entries = [f"(t{e.term}:{e.command})" for e in node.log]
            self._log(f"  {nid} [{node.state.value:9s}] commit_index={node.commit_index} log={entries}")


if __name__ == "__main__":
    print("=== Electing leader in a 3-node cluster ===")
    cluster = Cluster(["A", "B", "C"], seed=1)
    cluster.elect_leader()
    cluster.print_logs()

    print("\n=== Client sends 3 commands ===")
    cluster.client_request("SET x=1")
    cluster.client_request("SET y=2")
    cluster.client_request("SET x=3")

    print("\n=== Final state ===")
    cluster.print_logs()
