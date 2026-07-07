package raft

import (
	"errors"
	"log"
	"net/rpc"
	"time"
)

// ErrNotLeader is returned by Propose when this node isn't the leader —
// the caller (main.go's CLI) should redirect the client elsewhere.
var ErrNotLeader = errors.New("not leader")

// Propose is what a client calls to submit a new command. Only the leader
// accepts it — it appends locally immediately, then relies on the ongoing
// heartbeat loop to actually replicate it (we don't force an immediate
// round here, keeping this simple; the next heartbeat tick, at most ~50ms
// away, will carry it).
func (n *Node) Propose(command string) (int, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.State != Leader {
		return 0, ErrNotLeader
	}

	n.Log = append(n.Log, LogEntry{Term: n.CurrentTerm, Command: command})
	n.persistLocked()
	return n.lastLogIndex(), nil
}

// StartHeartbeatLoop should be launched in its own goroutine once a node
// becomes leader. It sends AppendEntries to every peer on a fixed interval
// — this serves double duty as both "heartbeat" (empty entries, keeps
// followers from timing out) and "replicate new entries" (non-empty,
// whenever the leader's log has grown since the peer's last ack).
//
// It exits automatically once this node stops being leader for `term`.
func (n *Node) StartHeartbeatLoop(term int) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		n.mu.Lock()
		if n.State != Leader || n.CurrentTerm != term {
			n.mu.Unlock()
			return // stepped down or a new term started elsewhere — stop this loop
		}
		peers := make(map[string]string, len(n.Peers))
		for id, addr := range n.Peers {
			peers[id] = addr
		}
		n.mu.Unlock()

		for peerID, peerAddr := range peers {
			if n.IsPeerBlocked(peerID) {
				continue // simulated partition: don't even try
			}
			go n.replicateTo(peerID, peerAddr, term)
		}
	}
}

func (n *Node) replicateTo(peerID string, peerAddr string, term int) {
	n.mu.Lock()
	if n.State != Leader || n.CurrentTerm != term {
		n.mu.Unlock()
		return
	}
	nextIdx := n.NextIndex[peerID]
	prevLogIndex := nextIdx - 1
	prevLogTerm := n.termAt(prevLogIndex)
	entries := append([]LogEntry{}, n.Log[prevLogIndex:]...)
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.ID,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.CommitIndex,
	}
	n.mu.Unlock()

	reply, err := callAppendEntries(peerAddr, args)
	if err != nil {
		return // peer unreachable this round — next heartbeat tick will retry
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.State != Leader || n.CurrentTerm != term {
		return // stepped down while this call was in flight
	}

	if reply.Term > n.CurrentTerm {
		n.becomeFollowerLocked(reply.Term)
		return
	}

	if reply.Success {
		n.MatchIndex[peerID] = reply.MatchIndex
		n.NextIndex[peerID] = reply.MatchIndex + 1
		n.advanceCommitIndexLocked()
	} else {
		// back off and retry from where the follower says it actually is
		n.NextIndex[peerID] = reply.MatchIndex + 1
		if n.NextIndex[peerID] < 1 {
			n.NextIndex[peerID] = 1
		}
	}
}

// advanceCommitIndexLocked implements the safety-critical rule: only count
// replication toward commit for entries from the LEADER'S CURRENT TERM.
// (Same rule we proved matters with a test in the Python Phase 3 build —
// see docs/raft-notes.md for why the naive version is buggy.)
// Caller must hold n.mu.
func (n *Node) advanceCommitIndexLocked() {
	majority := (len(n.Peers)+1)/2 + 1

	for index := n.lastLogIndex(); index > n.CommitIndex; index-- {
		if n.termAt(index) != n.CurrentTerm {
			continue
		}
		count := 1 // leader itself
		for _, matchIdx := range n.MatchIndex {
			if matchIdx >= index {
				count++
			}
		}
		if count >= majority {
			n.CommitIndex = index
			log.Printf("[%s] commit_index advanced to %d", n.ID, index)
			return
		}
	}
}

func callAppendEntries(peerAddr string, args *AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply

	client, err := rpc.DialHTTP("tcp", peerAddr)
	if err != nil {
		return reply, err
	}
	defer client.Close()

	call := client.Go("RPCServer.AppendEntries", args, &reply, nil)
	select {
	case <-call.Done:
		return reply, call.Error
	case <-time.After(200 * time.Millisecond):
		return reply, errTimeout
	}
}
