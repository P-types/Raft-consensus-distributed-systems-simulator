// Package raft holds the core node state and logic — a direct translation
// of the Python RaftNode from Phases 2-3, with one crucial addition: a
// mutex. In Python, our simulation was single-threaded, so nothing could
// race. Here, RPCs arrive on their own goroutines and the election/heartbeat
// timers run on others — all touching the SAME node state concurrently.
// Every method that reads or writes node state must hold `mu`.
package raft

import (
	"sync"
)

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

type LogEntry struct {
	Term    int
	Command string
}

// RequestVoteArgs/Reply and AppendEntriesArgs/Reply are exported (capitalized)
// because Go's net/rpc uses reflection + gob encoding to send these over the
// wire — unexported fields would silently fail to serialize.

type RequestVoteArgs struct {
	Term        int
	CandidateID string
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term       int
	Success    bool
	MatchIndex int
}

// Node is a single Raft participant. All fields below `mu` are protected by it.
type Node struct {
	mu sync.Mutex

	ID    string
	Peers []string // addresses of every OTHER node, e.g. "localhost:9001"

	CurrentTerm int
	VotedFor    string // "" means nobody
	Log         []LogEntry

	State       NodeState
	CommitIndex int
	LastApplied int

	NextIndex  map[string]int
	MatchIndex map[string]int

	votesReceived map[string]bool

	// resetElectionTimer is called (by the RPC handlers) whenever we hear
	// from a legitimate leader or grant a vote — it tells main.go's timeout
	// goroutine "don't start an election yet, we just heard from someone."
	resetElectionTimer func()
}

func NewNode(id string, peers []string, resetElectionTimer func()) *Node {
	return &Node{
		ID:                 id,
		Peers:              peers,
		State:              Follower,
		NextIndex:          make(map[string]int),
		MatchIndex:         make(map[string]int),
		votesReceived:      make(map[string]bool),
		resetElectionTimer: resetElectionTimer,
	}
}

// --- log helpers (1-indexed, matching the Raft paper's convention) ---

func (n *Node) lastLogIndex() int {
	return len(n.Log)
}

func (n *Node) lastLogTerm() int {
	if len(n.Log) == 0 {
		return 0
	}
	return n.Log[len(n.Log)-1].Term
}

func (n *Node) termAt(index int) int {
	if index == 0 {
		return 0
	}
	return n.Log[index-1].Term
}

// --- state transitions ---

// becomeCandidate assumes the caller already holds n.mu.
func (n *Node) becomeCandidate() {
	n.State = Candidate
	n.CurrentTerm++
	n.VotedFor = n.ID
	n.votesReceived = map[string]bool{n.ID: true}
}

// becomeLeaderLocked assumes the caller already holds n.mu.
func (n *Node) becomeLeaderLocked() {
	n.State = Leader
	for _, peer := range n.Peers {
		n.NextIndex[peer] = n.lastLogIndex() + 1
		n.MatchIndex[peer] = 0
	}
}

// becomeFollowerLocked assumes the caller already holds n.mu.
func (n *Node) becomeFollowerLocked(term int) {
	n.State = Follower
	n.CurrentTerm = term
	n.VotedFor = ""
	n.votesReceived = make(map[string]bool)
}

// --- RPC handlers: these are called by rpc.go when a request arrives on
// the wire from another node's process. Note they lock n.mu themselves,
// since they're the entry point from network goroutines. ---

func (n *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.CurrentTerm {
		n.becomeFollowerLocked(args.Term)
	}

	if args.Term < n.CurrentTerm {
		reply.Term = n.CurrentTerm
		reply.VoteGranted = false
		return
	}

	if n.VotedFor == "" || n.VotedFor == args.CandidateID {
		n.VotedFor = args.CandidateID
		reply.Term = n.CurrentTerm
		reply.VoteGranted = true
		if n.resetElectionTimer != nil {
			n.resetElectionTimer() // granting a vote counts as "hearing from someone legitimate"
		}
		return
	}

	reply.Term = n.CurrentTerm
	reply.VoteGranted = false
}

func (n *Node) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.CurrentTerm {
		reply.Term = n.CurrentTerm
		reply.Success = false
		return
	}

	// valid leader (current or newer term) — reset our timer, we're not
	// going to time out and start our own election right now
	if n.resetElectionTimer != nil {
		n.resetElectionTimer()
	}

	if args.Term >= n.CurrentTerm {
		n.becomeFollowerLocked(args.Term)
	}

	if args.PrevLogIndex > n.lastLogIndex() {
		reply.Term = n.CurrentTerm
		reply.Success = false
		reply.MatchIndex = n.lastLogIndex()
		return
	}

	if args.PrevLogIndex > 0 && n.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		reply.Term = n.CurrentTerm
		reply.Success = false
		reply.MatchIndex = args.PrevLogIndex - 1
		return
	}

	insertAt := args.PrevLogIndex
	for i, entry := range args.Entries {
		pos := insertAt + i
		if pos < len(n.Log) {
			if n.Log[pos].Term != entry.Term {
				n.Log = n.Log[:pos]
				n.Log = append(n.Log, entry)
			}
			// else: identical entry already present, nothing to do
		} else {
			n.Log = append(n.Log, entry)
		}
	}

	if args.LeaderCommit > n.CommitIndex {
		if args.LeaderCommit < n.lastLogIndex() {
			n.CommitIndex = args.LeaderCommit
		} else {
			n.CommitIndex = n.lastLogIndex()
		}
	}

	reply.Term = n.CurrentTerm
	reply.Success = true
	reply.MatchIndex = n.lastLogIndex()
}
