"""
Phase 3: RaftNode extended with log replication (AppendEntries RPC).

This is the same node from Phases 1-2, plus:
- leader-side: appending client commands, replicating them, tracking
  next_index/match_index per follower, advancing commit_index
- follower-side: the consistency check, conflict resolution (truncating
  divergent entries), and applying the leader's commit_index

Read handle_append_entries() carefully — it's the single most important
method in the whole project. Get this wrong and followers can silently
diverge from the leader.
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
    term: int
    candidate_id: str


@dataclass
class RequestVoteResult:
    term: int
    vote_granted: bool


@dataclass
class AppendEntriesArgs:
    """What a leader sends to a follower — either a heartbeat (entries=[])
    or actual new log entries to replicate."""
    term: int
    leader_id: str
    prev_log_index: int      # index of the log entry immediately before the new ones
    prev_log_term: int       # term of that entry — this is the consistency check
    entries: list            # list[LogEntry] to append (empty = heartbeat)
    leader_commit: int       # leader's commit_index, so followers can catch up


@dataclass
class AppendEntriesResult:
    term: int
    success: bool
    # tells the leader exactly how far this follower's log actually goes,
    # so on failure the leader knows where to retry from instead of
    # blindly decrementing one index at a time
    match_index: int = 0


@dataclass
class RaftNode:
    node_id: str

    current_term: int = 0
    voted_for: str | None = None
    log: list = field(default_factory=list)  # list[LogEntry], 1-indexed conceptually

    state: NodeState = NodeState.FOLLOWER
    commit_index: int = 0
    last_applied: int = 0

    # leader-only: for each follower, the next log index we THINK we should
    # send them, and the highest index we KNOW is replicated on them
    next_index: dict = field(default_factory=dict)
    match_index: dict = field(default_factory=dict)

    votes_received: set = field(default_factory=set)

    # --- helpers for 1-indexed log access (Raft's paper uses 1-indexed logs;
    # index 0 conceptually means "before the log even starts") ---

    def last_log_index(self) -> int:
        return len(self.log)

    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def term_at(self, index: int) -> int:
        """Term of the entry AT this 1-indexed position, or 0 if index==0."""
        if index == 0:
            return 0
        return self.log[index - 1].term

    # --- state transitions (same as Phase 2, plus resetting leader state) ---

    def become_candidate(self):
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes_received = {self.node_id}

    def become_leader(self, all_node_ids: list):
        self.state = NodeState.LEADER
        # freshly elected leader assumes every follower's log matches its own
        # up to its last entry — this is optimistic and gets corrected fast
        # by the consistency check on the very first AppendEntries round
        for nid in all_node_ids:
            if nid != self.node_id:
                self.next_index[nid] = self.last_log_index() + 1
                self.match_index[nid] = 0

    def become_follower(self, term: int):
        self.state = NodeState.FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.votes_received = set()

    def handle_request_vote(self, args: RequestVoteArgs) -> RequestVoteResult:
        if args.term > self.current_term:
            self.become_follower(args.term)

        if args.term < self.current_term:
            return RequestVoteResult(term=self.current_term, vote_granted=False)

        if self.voted_for is None or self.voted_for == args.candidate_id:
            self.voted_for = args.candidate_id
            return RequestVoteResult(term=self.current_term, vote_granted=True)

        return RequestVoteResult(term=self.current_term, vote_granted=False)

    def receive_vote(self, result: RequestVoteResult, total_nodes: int,
                      voter_id: str, all_node_ids: list) -> bool:
        if result.term > self.current_term:
            self.become_follower(result.term)
            return False

        if self.state != NodeState.CANDIDATE:
            return False

        if result.vote_granted:
            self.votes_received.add(voter_id)

        majority = (total_nodes // 2) + 1
        if len(self.votes_received) >= majority:
            self.become_leader(all_node_ids)
            return True

        return False

    # --- Phase 3: client commands and log replication ---

    def client_append(self, command: str):
        """Only the leader calls this. Appends to ITS OWN log immediately —
        replication to followers happens separately via replicate_to()."""
        assert self.state == NodeState.LEADER, "only a leader accepts client commands"
        self.log.append(LogEntry(term=self.current_term, command=command))

    def build_append_entries_for(self, follower_id: str) -> AppendEntriesArgs:
        """Leader builds the RPC to send to a specific follower, based on
        what we THINK that follower's log looks like (next_index)."""
        next_idx = self.next_index[follower_id]
        prev_log_index = next_idx - 1
        prev_log_term = self.term_at(prev_log_index)
        entries_to_send = self.log[prev_log_index:]  # everything from next_idx onward

        return AppendEntriesArgs(
            term=self.current_term,
            leader_id=self.node_id,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=entries_to_send,
            leader_commit=self.commit_index,
        )

    def handle_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesResult:
        """Follower-side. This is the heart of log replication."""

        # Rule 1: reject anything from a stale leader
        if args.term < self.current_term:
            return AppendEntriesResult(term=self.current_term, success=False)

        # A valid AppendEntries from a current-or-newer leader means: adopt
        # their term, and go back to being a follower (in case we were a
        # candidate mid-election, or even a stale leader ourselves)
        if args.term >= self.current_term:
            self.become_follower(args.term)

        # Rule 2: consistency check. Do we even HAVE an entry at prev_log_index,
        # and does its term match what the leader thinks it should be?
        if args.prev_log_index > self.last_log_index():
            # our log isn't even long enough yet
            return AppendEntriesResult(term=self.current_term, success=False,
                                        match_index=self.last_log_index())

        if args.prev_log_index > 0 and self.term_at(args.prev_log_index) != args.prev_log_term:
            # we have an entry there, but from a DIFFERENT term — our log
            # diverged from the leader's at or before this point
            return AppendEntriesResult(term=self.current_term, success=False,
                                        match_index=args.prev_log_index - 1)

        # Rule 3: consistency confirmed up to prev_log_index. Now reconcile
        # entries: for each new entry, if we already have a conflicting entry
        # at that position (same index, different term), truncate everything
        # from there onward and take the leader's version instead.
        insert_at = args.prev_log_index  # 0-indexed position in self.log to start writing
        for i, entry in enumerate(args.entries):
            log_pos = insert_at + i  # 0-indexed
            if log_pos < len(self.log):
                if self.log[log_pos].term != entry.term:
                    # conflict — leader's version wins, discard ours from here on
                    self.log = self.log[:log_pos]
                    self.log.append(entry)
                else:
                    continue  # already have this exact entry, nothing to do
            else:
                self.log.append(entry)

        # Rule 4: advance our commit_index to whatever the leader has told us
        # is safe, but never beyond what we actually have in our log
        if args.leader_commit > self.commit_index:
            self.commit_index = min(args.leader_commit, self.last_log_index())

        return AppendEntriesResult(term=self.current_term, success=True,
                                    match_index=self.last_log_index())

    def handle_append_entries_response(self, follower_id: str,
                                        result: AppendEntriesResult,
                                        total_nodes: int) -> bool:
        """Leader-side. Returns True if commit_index just advanced."""
        if result.term > self.current_term:
            self.become_follower(result.term)
            return False

        if self.state != NodeState.LEADER:
            return False

        if result.success:
            self.match_index[follower_id] = result.match_index
            self.next_index[follower_id] = result.match_index + 1
        else:
            # back up and retry from where the follower says it actually is
            self.next_index[follower_id] = result.match_index + 1

        return self._advance_commit_index(total_nodes)

    def _advance_commit_index(self, total_nodes: int) -> bool:
        """The safety-critical rule: only count replication toward commit
        for entries from the LEADER'S CURRENT TERM. Older entries commit
        indirectly (as a side effect) once a current-term entry does —
        never by directly counting their own replica count. This is what
        prevents the Figure-8 problem in the Raft paper."""

        majority = (total_nodes // 2) + 1

        for index in range(self.last_log_index(), self.commit_index, -1):
            if self.term_at(index) != self.current_term:
                continue  # never commit an old-term entry by direct count

            replica_count = 1  # leader itself always has it
            for follower_id, match_idx in self.match_index.items():
                if match_idx >= index:
                    replica_count += 1

            if replica_count >= majority:
                self.commit_index = index
                return True

        return False
