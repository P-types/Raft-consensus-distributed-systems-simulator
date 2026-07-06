"""
Tests for Phase 3: log replication, consistency checks, and commit safety.

Run with: pytest phase3_replication/test_replication.py -v
"""

from raft_node import RaftNode, AppendEntriesArgs, LogEntry, NodeState


def make_leader(log_entries, term, node_ids):
    leader = RaftNode(node_id="L")
    leader.state = NodeState.LEADER
    leader.current_term = term
    leader.log = list(log_entries)
    leader.become_leader(node_ids)  # sets up next_index/match_index optimistically
    return leader


def test_heartbeat_with_empty_log_succeeds():
    follower = RaftNode(node_id="F")
    args = AppendEntriesArgs(term=1, leader_id="L", prev_log_index=0,
                              prev_log_term=0, entries=[], leader_commit=0)

    result = follower.handle_append_entries(args)

    assert result.success is True
    assert follower.current_term == 1


def test_follower_rejects_stale_leader_term():
    follower = RaftNode(node_id="F")
    follower.current_term = 5

    args = AppendEntriesArgs(term=2, leader_id="L", prev_log_index=0,
                              prev_log_term=0, entries=[], leader_commit=0)
    result = follower.handle_append_entries(args)

    assert result.success is False
    assert result.term == 5  # tells stale leader what term it's behind by


def test_follower_appends_new_entries_when_log_matches():
    follower = RaftNode(node_id="F")
    follower.log = [LogEntry(term=1, command="a")]

    args = AppendEntriesArgs(term=1, leader_id="L", prev_log_index=1,
                              prev_log_term=1, entries=[LogEntry(term=1, command="b")],
                              leader_commit=0)
    result = follower.handle_append_entries(args)

    assert result.success is True
    assert [e.command for e in follower.log] == ["a", "b"]


def test_follower_rejects_when_log_too_short():
    follower = RaftNode(node_id="F")
    follower.log = [LogEntry(term=1, command="a")]

    # leader thinks follower has 3 entries, but it only has 1
    args = AppendEntriesArgs(term=1, leader_id="L", prev_log_index=3,
                              prev_log_term=1, entries=[], leader_commit=0)
    result = follower.handle_append_entries(args)

    assert result.success is False
    assert result.match_index == 1  # tells leader exactly how far we actually go


def test_follower_truncates_conflicting_entries():
    follower = RaftNode(node_id="F")
    follower.log = [
        LogEntry(term=1, command="a"),
        LogEntry(term=2, command="STALE"),  # from an old leader that never committed
    ]

    # leader's real history: index 2 is actually term=1, not term=2
    args = AppendEntriesArgs(term=3, leader_id="L", prev_log_index=1, prev_log_term=1,
                              entries=[LogEntry(term=1, command="correct"),
                                       LogEntry(term=3, command="new")],
                              leader_commit=0)
    result = follower.handle_append_entries(args)

    assert result.success is True
    assert [e.command for e in follower.log] == ["a", "correct", "new"]
    assert [e.term for e in follower.log] == [1, 1, 3]


def test_follower_advances_commit_index_but_not_past_its_own_log():
    follower = RaftNode(node_id="F")
    follower.log = [LogEntry(term=1, command="a")]

    args = AppendEntriesArgs(term=1, leader_id="L", prev_log_index=1, prev_log_term=1,
                              entries=[], leader_commit=99)  # leader claims way more than exists
    result = follower.handle_append_entries(args)

    assert follower.commit_index == 1  # capped at what we actually have


def test_leader_commits_entry_once_majority_replicates_in_current_term():
    leader = make_leader([], term=1, node_ids=["L", "A", "B"])
    leader.client_append("x")  # log index 1, term 1

    result_a = AppendEntriesResult_success(match_index=1)
    advanced = leader.handle_append_entries_response("A", result_a, total_nodes=3)

    assert advanced is True
    assert leader.commit_index == 1


def test_leader_does_not_commit_old_term_entry_by_count_alone():
    """The Figure-8 safety rule: an entry from a PREVIOUS term must not be
    committed just because a majority now has it — it commits only
    indirectly, as a side effect of a CURRENT-term entry committing."""
    leader = make_leader(
        [LogEntry(term=1, command="old")],  # index 1, from a previous term
        term=2,  # leader's CURRENT term is 2 — no entry in log has term 2 yet
        node_ids=["L", "A", "B"],
    )

    result_a = AppendEntriesResult_success(match_index=1)
    advanced = leader.handle_append_entries_response("A", result_a, total_nodes=3)

    # even though a majority (L + A) now has index 1, it must NOT commit,
    # because term_at(1)=1 != leader.current_term=2
    assert advanced is False
    assert leader.commit_index == 0


def test_leader_commits_old_entry_indirectly_via_current_term_entry():
    leader = make_leader(
        [LogEntry(term=1, command="old")],
        term=2,
        node_ids=["L", "A", "B"],
    )
    leader.client_append("new")  # index 2, term 2 (current term)

    result_a = AppendEntriesResult_success(match_index=2)
    advanced = leader.handle_append_entries_response("A", result_a, total_nodes=3)

    assert advanced is True
    assert leader.commit_index == 2  # both index 1 AND 2 are now safe


def AppendEntriesResult_success(match_index):
    from raft_node import AppendEntriesResult
    return AppendEntriesResult(term=1, success=True, match_index=match_index)
