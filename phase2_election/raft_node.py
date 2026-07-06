"""
Phase 2: RaftNode extended with RequestVote RPC handling.

This is the SAME node from Phase 1, plus the logic for deciding whether to
grant a vote when another node asks for one. This is the entire mechanism
that makes elections safe.
"""

from enum import Enum
from dataclasses import dataclass, field


class NodeState(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    command: str


@dataclass
class RequestVoteArgs:
    """What a candidate sends to every other node when asking for a vote."""
    term: int            # candidate's current term
    candidate_id: str
    # last_log_index / last_log_term will matter from Phase 3 onward, when
    # we start caring whether the candidate's log is at least as up-to-date
    # as the voter's. Ignoring that check for now is fine — with no log
    # entries yet, every node is "equally up-to-date" by definition.


@dataclass
class RequestVoteResult:
    term: int             # the responder's current term (candidate updates itself if this is higher)
    vote_granted: bool


@dataclass
class RaftNode:
    node_id: str

    current_term: int = 0
    voted_for: str | None = None
    log: list[LogEntry] = field(default_factory=list)

    state: NodeState = NodeState.FOLLOWER
    commit_index: int = 0
    last_applied: int = 0

    next_index: dict = field(default_factory=dict)
    match_index: dict = field(default_factory=dict)

    votes_received: set = field(default_factory=set)

    def become_candidate(self):
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}  # vote for yourself immediately

    def become_leader(self):
        self.state = NodeState.LEADER

    def become_follower(self, term: int):
        self.state = NodeState.FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.votes_received = set()

    def handle_request_vote(self, args: RequestVoteArgs) -> RequestVoteResult:
        """This is the core safety logic of Raft elections. Read it carefully —
        there are exactly two reasons to say no:

        1. The candidate's term is stale (we've seen a higher term already) —
           this shouldn't happen normally, but network delays/partitions can
           cause an old candidate's request to arrive late.
        2. We've ALREADY voted for someone else in this term — this is what
           guarantees at most one leader per term: votes are exhaustible.
        """

        # Rule 1: if the candidate's term is higher than ours, we're
        # instantly out of date — adopt their term and become a follower
        # BEFORE even evaluating the vote. This matters: our own stale
        # `voted_for` from an old term is meaningless once we adopt a new one.
        if args.term > self.current_term:
            self.become_follower(args.term)

        # Rule 2: reject anything from a stale or equal-but-already-decided term
        if args.term < self.current_term:
            return RequestVoteResult(term=self.current_term, vote_granted=False)

        # At this point args.term == self.current_term.
        # Grant the vote only if we haven't voted yet, or we already voted
        # for THIS SAME candidate (handles duplicate/retried requests).
        if self.voted_for is None or self.voted_for == args.candidate_id:
            self.voted_for = args.candidate_id
            return RequestVoteResult(term=self.current_term, vote_granted=True)

        return RequestVoteResult(term=self.current_term, vote_granted=False)

    def receive_vote(self, result: RequestVoteResult, total_nodes: int, voter_id: str) -> bool:
        """Candidate calls this after getting a response. Returns True if
        this vote just made it win the election (crossed majority)."""

        if result.term > self.current_term:
            # someone's ahead of us — we lost relevance, step down
            self.become_follower(result.term)
            return False

        if self.state != NodeState.CANDIDATE:
            return False  # already resolved (won, or stepped down) — ignore late responses

        if result.vote_granted:
            self.votes_received.add(voter_id)

        majority = (total_nodes // 2) + 1
        if len(self.votes_received) >= majority:
            self.become_leader()
            return True

        return False
