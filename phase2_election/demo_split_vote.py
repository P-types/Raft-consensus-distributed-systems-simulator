"""
Phase 2: Deliberately constructed split-vote scenario.

We force two nodes to become candidates in the SAME term before either has
collected votes, in a 4-node cluster (so majority = 3). Each can only grab
2 votes max (itself + one other), so NEITHER wins. This proves the
"exhausted votes" logic in handle_request_vote is actually working —
if it weren't, one candidate could double-dip and falsely reach majority.

In a real cluster this resolves itself: on timeout, everyone picks a NEW
random timeout and tries again next round, and randomization means it's
very unlikely to tie twice in a row.
"""

from raft_node import RaftNode, RequestVoteArgs, NodeState

nodes = {nid: RaftNode(node_id=nid) for nid in ["A", "B", "C", "D"]}
total_nodes = len(nodes)

print("=== Forcing A and B to both become candidates in term 1 ===\n")

nodes["A"].become_candidate()
nodes["B"].become_candidate()
print(f"A: state={nodes['A'].state}, term={nodes['A'].current_term}, voted_for={nodes['A'].voted_for}")
print(f"B: state={nodes['B'].state}, term={nodes['B'].current_term}, voted_for={nodes['B'].voted_for}\n")

print("=== Requests interleaved: A asks C first, B asks D first (each grabs one) ===")

result_c = nodes["C"].handle_request_vote(RequestVoteArgs(term=nodes["A"].current_term, candidate_id="A"))
print(f"  A -> C: granted={result_c.vote_granted}")
nodes["A"].receive_vote(result_c, total_nodes, "C")

result_d = nodes["D"].handle_request_vote(RequestVoteArgs(term=nodes["B"].current_term, candidate_id="B"))
print(f"  B -> D: granted={result_d.vote_granted}")
nodes["B"].receive_vote(result_d, total_nodes, "D")

print(f"\nA's votes so far: {nodes['A'].votes_received}")
print(f"B's votes so far: {nodes['B'].votes_received}")
print(f"(majority needed = {total_nodes // 2 + 1})\n")

print("=== Now each tries the OTHER remaining voter — too late, already committed ===")

result_d2 = nodes["D"].handle_request_vote(RequestVoteArgs(term=nodes["A"].current_term, candidate_id="A"))
print(f"  A -> D: granted={result_d2.vote_granted}  (D already voted for B)")
nodes["A"].receive_vote(result_d2, total_nodes, "D")

result_c2 = nodes["C"].handle_request_vote(RequestVoteArgs(term=nodes["B"].current_term, candidate_id="B"))
print(f"  B -> C: granted={result_c2.vote_granted}  (C already voted for A)")
nodes["B"].receive_vote(result_c2, total_nodes, "C")

print(f"\nB's final votes: {nodes['B'].votes_received}")
print(f"\nResult: A has {len(nodes['A'].votes_received)} votes, "
      f"B has {len(nodes['B'].votes_received)} votes, "
      f"majority needed = {total_nodes // 2 + 1}")
print("=> SPLIT VOTE (2-2 tie). Neither reached majority. In a real cluster,")
print("   both would time out again with fresh random timeouts and retry in")
print("   term 2 — randomization makes an exact repeat tie very unlikely.")
