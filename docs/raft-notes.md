# Raft Notes

My own working notes on Raft, written as I build each phase. Goal: by the end,
I should be able to explain any of this out loud without looking anything up.

## Phase 1 — Node state

- Every node is always in exactly one of three states: **Follower**,
  **Candidate**, or **Leader**. Nodes start as Followers.
- A **term** is a monotonically increasing counter, incremented every time
  a new election starts. It acts like a logical clock — if node A sees a
  message from a term higher than its own, it knows that message is more
  "current" than anything it knows, and it must defer to it.
- The core safety rule I'll be leaning on constantly: **a node always
  adopts the higher term it sees, and steps down to Follower when it does.**
  This is what prevents two leaders from both thinking they're in charge.
- `voted_for` matters because Raft guarantees at most one vote per node per
  term — this is the mechanism that makes majority votes meaningful (a
  candidate can't just ask the same node twice and count it as 2 votes).

## Phase 2 — (fill in once we build it)

## Phase 3 — (fill in once we build it)
