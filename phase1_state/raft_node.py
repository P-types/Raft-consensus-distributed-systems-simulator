"""
Phase 1: Core Raft node state.

No networking yet — we're just modeling what EVERY Raft node needs to track,
and the state transitions between Follower -> Candidate -> Leader.

Read this file top to bottom; the comments are your notes, not just docs.
"""

from enum import Enum
from dataclasses import dataclass, field


class NodeState(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    """A single command in the replicated log, tagged with the term it was
    created in. The term-tagging is crucial: it's how nodes later figure out
    which entries are 'safe' (committed by a majority) vs which might get
    overwritten."""
    term: int
    command: str


@dataclass
class RaftNode:
    node_id: str

    # --- Persistent state (in real Raft, this MUST survive a crash/restart,
    # written to disk before responding to any RPC. We'll just keep it in
    # memory for now — durability comes later.) ---
    current_term: int = 0          # latest term this node has seen
    voted_for: str | None = None   # who this node voted for in current_term
    log: list[LogEntry] = field(default_factory=list)

    # --- Volatile state (reset on every restart) ---
    state: NodeState = NodeState.FOLLOWER
    commit_index: int = 0          # highest log entry known to be committed
    last_applied: int = 0          # highest log entry applied to state machine

    # --- Volatile state, but ONLY meaningful if this node is a Leader ---
    # (we'll actually use these in Phase 3 when we build log replication)
    next_index: dict = field(default_factory=dict)
    match_index: dict = field(default_factory=dict)

    def become_candidate(self):
        """A follower becomes a candidate when it hasn't heard from a leader
        in a while (its 'election timeout' expires). This is the ONLY way
        a new election starts in Raft."""
        self.state = NodeState.CANDIDATE
        self.current_term += 1       # starting a new term
        self.voted_for = self.node_id  # a candidate always votes for itself

    def become_leader(self):
        self.state = NodeState.LEADER

    def become_follower(self, term: int):
        """A node steps down to follower whenever it sees a term higher than
        its own — this is Raft's core safety rule: higher term always wins,
        no exceptions. We'll lean on this constantly."""
        self.state = NodeState.FOLLOWER
        self.current_term = term
        self.voted_for = None


if __name__ == "__main__":
    # quick manual sanity check — run this file directly to see state transitions
    node = RaftNode(node_id="node-A")
    print(f"Initial: {node.state}, term={node.current_term}")

    node.become_candidate()
    print(f"After become_candidate: {node.state}, term={node.current_term}")

    node.become_leader()
    print(f"After become_leader: {node.state}")

    node.become_follower(term=5)
    print(f"After become_follower(5): {node.state}, term={node.current_term}")
