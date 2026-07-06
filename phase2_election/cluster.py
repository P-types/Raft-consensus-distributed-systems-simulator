"""
Phase 2: Cluster simulation — multiple RaftNodes running an election.

This is a DISCRETE TIME simulation, not real networking (that's Phase 4).
Each node has its own randomized "election timeout". We advance time in
small ticks; whichever node's timeout hits zero first becomes a candidate
and requests votes from everyone else via direct function calls (standing
in for RPCs).

Why randomized timeouts matter: if every node timed out at exactly the same
moment, they'd ALL become candidates simultaneously and split the vote every
single time, forever. Randomization means one node almost always gets there
first and wins before others even try.
"""

import random
from raft_node import RaftNode, RequestVoteArgs, NodeState


ELECTION_TIMEOUT_RANGE = (150, 300)  # ms, same range the Raft paper suggests


class Cluster:
    def __init__(self, node_ids: list[str], seed: int | None = None):
        if seed is not None:
            random.seed(seed)

        self.nodes: dict[str, RaftNode] = {nid: RaftNode(node_id=nid) for nid in node_ids}
        self.timeouts: dict[str, int] = {
            nid: random.randint(*ELECTION_TIMEOUT_RANGE) for nid in node_ids
        }
        self.log_events: list[str] = []

    def _log(self, msg: str):
        self.log_events.append(msg)
        print(msg)

    def reset_timeout(self, node_id: str):
        self.timeouts[node_id] = random.randint(*ELECTION_TIMEOUT_RANGE)

    def run_election_round(self, tick_size: int = 1, max_ticks: int = 1000) -> str | None:
        """Advance the simulation until SOMEONE becomes leader, or we give up.
        Returns the leader's node_id, or None if no leader emerged (e.g. a
        split vote where nobody reached majority before timeouts reset)."""

        for _ in range(max_ticks):
            self.timeouts = {nid: t - tick_size for nid, t in self.timeouts.items()}

            # find nodes whose timeout has expired this tick
            expired = [nid for nid, t in self.timeouts.items() if t <= 0]

            for candidate_id in expired:
                node = self.nodes[candidate_id]
                if node.state == NodeState.LEADER:
                    continue  # leaders don't run for election against themselves

                node.become_candidate()
                self._log(f"[t] {candidate_id} timed out -> CANDIDATE, term={node.current_term}")
                self.reset_timeout(candidate_id)

                won = self._run_election_for(candidate_id)
                if won:
                    self._log(f"[t] {candidate_id} WON election, term={node.current_term} -> LEADER")
                    return candidate_id
                else:
                    self._log(f"[t] {candidate_id} did NOT win term={node.current_term} (split vote or lost)")

        return None

    def _run_election_for(self, candidate_id: str) -> bool:
        """Candidate requests votes from every other node in the cluster."""
        candidate = self.nodes[candidate_id]
        total_nodes = len(self.nodes)

        for voter_id, voter in self.nodes.items():
            if voter_id == candidate_id:
                continue

            args = RequestVoteArgs(term=candidate.current_term, candidate_id=candidate_id)
            result = voter.handle_request_vote(args)

            self._log(
                f"      {candidate_id} -> {voter_id}: RequestVote(term={args.term}) "
                f"=> granted={result.vote_granted}"
            )

            won = candidate.receive_vote(result, total_nodes, voter_id)
            if won:
                return True

        return False


if __name__ == "__main__":
    print("=== Simple election: 3 nodes ===")
    cluster = Cluster(["A", "B", "C"], seed=1)
    leader = cluster.run_election_round()
    print(f"\nResult: leader = {leader}\n")

    print("=== Bigger cluster: 5 nodes ===")
    cluster2 = Cluster(["A", "B", "C", "D", "E"], seed=7)
    leader2 = cluster2.run_election_round()
    print(f"\nResult: leader = {leader2}")
