package raft

import "fmt"

// PrintStatus is a debugging helper for the CLI's "status" command.
func (n *Node) PrintStatus() {
	n.mu.Lock()
	defer n.mu.Unlock()

	fmt.Printf("id=%s state=%s term=%d commit_index=%d voted_for=%q\n",
		n.ID, n.State, n.CurrentTerm, n.CommitIndex, n.VotedFor)

	fmt.Print("log: ")
	for i, entry := range n.Log {
		fmt.Printf("[%d](t%d:%s) ", i+1, entry.Term, entry.Command)
	}
	fmt.Println()

	if n.State == Leader {
		fmt.Printf("next_index=%v match_index=%v\n", n.NextIndex, n.MatchIndex)
	}
}
