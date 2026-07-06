"""
Tests for Phase 2: RequestVote RPC handling and election outcomes.

Run with: pytest phase2_election/test_election.py -v
"""

from raft_node import RaftNode, RequestVoteArgs, NodeState


def test_follower_grants_vote_to_first_requester():
    voter = RaftNode(node_id="B")
    result = voter.handle_request_vote(RequestVoteArgs(term=1, candidate_id="A"))

    assert result.vote_granted is True
    assert voter.voted_for == "A"


def test_follower_rejects_second_candidate_same_term():
    voter = RaftNode(node_id="B")
    voter.handle_request_vote(RequestVoteArgs(term=1, candidate_id="A"))

    second_result = voter.handle_request_vote(RequestVoteArgs(term=1, candidate_id="C"))

    assert second_result.vote_granted is False
    assert voter.voted_for == "A"  # unchanged


def test_follower_grants_vote_again_to_same_candidate_same_term():
    """Handles retried/duplicate RPCs — should not be treated as a second vote."""
    voter = RaftNode(node_id="B")
    voter.handle_request_vote(RequestVoteArgs(term=1, candidate_id="A"))

    retry_result = voter.handle_request_vote(RequestVoteArgs(term=1, candidate_id="A"))

    assert retry_result.vote_granted is True


def test_follower_rejects_stale_term():
    voter = RaftNode(node_id="B")
    voter.current_term = 5

    result = voter.handle_request_vote(RequestVoteArgs(term=3, candidate_id="A"))

    assert result.vote_granted is False
    assert result.term == 5  # tells the stale candidate what term it's actually behind by


def test_follower_adopts_higher_term_and_can_vote_fresh():
    voter = RaftNode(node_id="B")
    voter.current_term = 1
    voter.voted_for = "X"  # voted for someone in the old term

    result = voter.handle_request_vote(RequestVoteArgs(term=2, candidate_id="A"))

    assert result.vote_granted is True  # old vote doesn't carry over to new term
    assert voter.current_term == 2


def test_candidate_becomes_leader_on_majority_in_three_node_cluster():
    candidate = RaftNode(node_id="A")
    candidate.become_candidate()  # votes for self -> 1 vote already

    from raft_node import RequestVoteResult
    result = RequestVoteResult(term=candidate.current_term, vote_granted=True)

    won = candidate.receive_vote(result, total_nodes=3, voter_id="B")

    assert won is True
    assert candidate.state == NodeState.LEADER


def test_candidate_does_not_win_without_majority():
    candidate = RaftNode(node_id="A")
    candidate.become_candidate()

    from raft_node import RequestVoteResult
    rejection = RequestVoteResult(term=candidate.current_term, vote_granted=False)

    won = candidate.receive_vote(rejection, total_nodes=5, voter_id="B")

    assert won is False
    assert candidate.state == NodeState.CANDIDATE


def test_candidate_steps_down_if_it_sees_higher_term_in_vote_response():
    candidate = RaftNode(node_id="A")
    candidate.become_candidate()

    from raft_node import RequestVoteResult
    higher_term_result = RequestVoteResult(term=99, vote_granted=False)

    candidate.receive_vote(higher_term_result, total_nodes=3, voter_id="B")

    assert candidate.state == NodeState.FOLLOWER
    assert candidate.current_term == 99


def test_split_vote_neither_candidate_reaches_majority_in_four_node_cluster():
    """Two candidates in the same term, each grabbing exactly one other vote
    in a 4-node cluster (majority=3). Neither should win."""
    nodes = {nid: RaftNode(node_id=nid) for nid in ["A", "B", "C", "D"]}
    nodes["A"].become_candidate()
    nodes["B"].become_candidate()

    # A gets C's vote, B gets D's vote
    result_c = nodes["C"].handle_request_vote(RequestVoteArgs(term=1, candidate_id="A"))
    nodes["A"].receive_vote(result_c, total_nodes=4, voter_id="C")

    result_d = nodes["D"].handle_request_vote(RequestVoteArgs(term=1, candidate_id="B"))
    nodes["B"].receive_vote(result_d, total_nodes=4, voter_id="D")

    # each now tries the other remaining voter — should be rejected
    result_d2 = nodes["D"].handle_request_vote(RequestVoteArgs(term=1, candidate_id="A"))
    nodes["A"].receive_vote(result_d2, total_nodes=4, voter_id="D")

    result_c2 = nodes["C"].handle_request_vote(RequestVoteArgs(term=1, candidate_id="B"))
    nodes["B"].receive_vote(result_c2, total_nodes=4, voter_id="C")

    assert nodes["A"].state == NodeState.CANDIDATE  # never reached majority
    assert nodes["B"].state == NodeState.CANDIDATE
    assert len(nodes["A"].votes_received) == 2
    assert len(nodes["B"].votes_received) == 2
