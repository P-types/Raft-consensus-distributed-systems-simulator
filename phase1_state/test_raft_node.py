"""
Tests for Phase 1: basic node state transitions.

Run with: pytest phase1_state/test_raft_node.py -v
"""

from raft_node import RaftNode, NodeState


def test_new_node_starts_as_follower():
    node = RaftNode(node_id="node-A")
    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 0
    assert node.voted_for is None


def test_become_candidate_increments_term_and_votes_self():
    node = RaftNode(node_id="node-A")
    node.become_candidate()

    assert node.state == NodeState.CANDIDATE
    assert node.current_term == 1
    assert node.voted_for == "node-A"


def test_become_candidate_twice_increments_term_again():
    node = RaftNode(node_id="node-A")
    node.become_candidate()
    node.become_candidate()  # e.g. election timed out with no winner

    assert node.current_term == 2


def test_become_leader_keeps_current_term():
    node = RaftNode(node_id="node-A")
    node.become_candidate()
    term_when_elected = node.current_term
    node.become_leader()

    assert node.state == NodeState.LEADER
    assert node.current_term == term_when_elected


def test_become_follower_on_higher_term_resets_vote():
    node = RaftNode(node_id="node-A")
    node.become_candidate()
    node.become_leader()

    node.become_follower(term=5)

    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 5
    assert node.voted_for is None  # must reset — old vote is meaningless in new term
