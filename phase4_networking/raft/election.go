package raft

import (
	"log"
	"net/rpc"
	"time"
)

// RunForElection is called when this node's election timer expires. It does
// the real thing: dials every peer over TCP and asks for a vote.
func (n *Node) RunForElection() {
	n.mu.Lock()
	n.becomeCandidate()
	term := n.CurrentTerm
	candidateID := n.ID
	peers := append([]string{}, n.Peers...)
	n.mu.Unlock()

	log.Printf("[%s] timed out -> CANDIDATE for term %d", candidateID, term)

	votes := 1 // voted for ourselves already
	totalNodes := len(peers) + 1
	majority := totalNodes/2 + 1

	// Ask every peer for a vote. Each dial+call happens with a short
	// timeout — a peer that's down or slow must not block the whole
	// election forever.
	type voteResult struct {
		reply RequestVoteReply
		err   error
	}
	results := make(chan voteResult, len(peers))

	for _, peer := range peers {
		peerAddr := peer
		go func() {
			reply, err := callRequestVote(peerAddr, &RequestVoteArgs{
				Term:        term,
				CandidateID: candidateID,
			})
			results <- voteResult{reply: reply, err: err}
		}()
	}

	for i := 0; i < len(peers); i++ {
		res := <-results
		if res.err != nil {
			log.Printf("[%s] vote request failed: %v", candidateID, res.err)
			continue
		}

		n.mu.Lock()
		if res.reply.Term > n.CurrentTerm {
			log.Printf("[%s] saw higher term %d in vote reply, stepping down", candidateID, res.reply.Term)
			n.becomeFollowerLocked(res.reply.Term)
			n.mu.Unlock()
			return
		}
		if n.State != Candidate {
			// already resolved (won earlier, or stepped down) — ignore late replies
			n.mu.Unlock()
			continue
		}
		n.mu.Unlock()

		if res.reply.VoteGranted {
			votes++
		}

		if votes >= majority {
			n.mu.Lock()
			if n.State == Candidate && n.CurrentTerm == term {
				n.becomeLeaderLocked()
				log.Printf("[%s] WON election for term %d -> LEADER", candidateID, term)
				go n.StartHeartbeatLoop(term)
			}
			n.mu.Unlock()
			return
		}
	}

	log.Printf("[%s] election for term %d ended without majority (got %d/%d)",
		candidateID, term, votes, totalNodes)
}

func callRequestVote(peerAddr string, args *RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply

	client, err := rpc.DialHTTP("tcp", peerAddr)
	if err != nil {
		return reply, err
	}
	defer client.Close()

	call := client.Go("RPCServer.RequestVote", args, &reply, nil)
	select {
	case <-call.Done:
		return reply, call.Error
	case <-time.After(200 * time.Millisecond):
		return reply, errTimeout
	}
}
