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
	Peers map[string]string // peer ID -> address, e.g. {"B": "localhost:9002"}

	CurrentTerm int
	VotedFor    string // "" means nobody
	Log         []LogEntry

	State       NodeState
	CommitIndex int
	LastApplied int

	NextIndex  map[string]int
	MatchIndex map[string]int

	votesReceived map[string]bool

	// StatePath: if set, CurrentTerm/VotedFor/Log are saved here on every
	// change (see persist.go). Empty string disables persistence.
	StatePath string

	// blockedPeers simulates a network partition for TESTING PURPOSES ONLY —
	// a real partition wouldn't be something a node "knows about" and
	// chooses to honor; this is a deliberate simplification so we can
	// demonstrate partition behavior without real packet-dropping
	// infrastructure. See docs/decisions.md.
	blockedPeers map[string]bool

	// resetElectionTimer is called (by the RPC handlers) whenever we hear
	// from a legitimate leader or grant a vote — it tells main.go's timeout
	// goroutine "don't start an election yet, we just heard from someone."
	resetElectionTimer func()
}

func NewNode(id string, peers map[string]string, resetElectionTimer func()) *Node {
	return &Node{
		ID:                 id,
		Peers:              peers,
		State:              Follower,
		NextIndex:          make(map[string]int),
		MatchIndex:         make(map[string]int),
		votesReceived:      make(map[string]bool),
		blockedPeers:       make(map[string]bool),
		resetElectionTimer: resetElectionTimer,
	}
}

// NewNodeFromPersistedState is like NewNode, but restores CurrentTerm,
// VotedFor, and Log from disk first (if statePath points to an existing
// file) — this is what makes a restarted node safe: it remembers who it
// already voted for in the current term instead of voting again.
func NewNodeFromPersistedState(id string, peers map[string]string, statePath string,
	resetElectionTimer func()) (*Node, error) {

	n := NewNode(id, peers, resetElectionTimer)
	n.StatePath = statePath

	state, found, err := loadPersistentState(statePath)
	if err != nil {
		return nil, err
	}
	if found {
		n.CurrentTerm = state.CurrentTerm
		n.VotedFor = state.VotedFor
		n.Log = state.Log
	}
	return n, nil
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
	n.persistLocked()
}

// becomeLeaderLocked assumes the caller already holds n.mu.
func (n *Node) becomeLeaderLocked() {
	n.State = Leader
	for peerID := range n.Peers {
		n.NextIndex[peerID] = n.lastLogIndex() + 1
		n.MatchIndex[peerID] = 0
	}
}

// becomeFollowerLocked assumes the caller already holds n.mu.
func (n *Node) becomeFollowerLocked(term int) {
	n.State = Follower
	n.CurrentTerm = term
	n.VotedFor = ""
	n.votesReceived = make(map[string]bool)
	n.persistLocked()
}

// --- RPC handlers: these are called by rpc.go when a request arrives on
// the wire from another node's process. Note they lock n.mu themselves,
// since they're the entry point from network goroutines. ---

func (n *Node) IsPeerBlocked(peer string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.blockedPeers[peer]
}

// IsLeader is a thread-safe check used by main.go's election timer loop —
// a node that's currently leader must never let its own stale election
// timer push it into starting a new election against itself.
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.State == Leader
}

// BlockPeer simulates cutting the network link to a peer (identified by
// node ID, e.g. "B" — not address). Blocks both directions: incoming RPCs
// FROM that peer get rejected (see HandleRequestVote/HandleAppendEntries),
// and outgoing calls TO it are skipped before dialing (see election.go /
// replication.go).
func (n *Node) BlockPeer(peerID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockedPeers[peerID] = true
}

func (n *Node) UnblockPeer(peerID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blockedPeers, peerID)
}

func (n *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.blockedPeers[args.CandidateID] {
		// simulated partition: pretend this request never arrived
		reply.Term = n.CurrentTerm
		reply.VoteGranted = false
		return
	}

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
		n.persistLocked()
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

	if n.blockedPeers[args.LeaderID] {
		// simulated partition: pretend this request never arrived
		reply.Term = n.CurrentTerm
		reply.Success = false
		return
	}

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
	logChanged := false
	for i, entry := range args.Entries {
		pos := insertAt + i
		if pos < len(n.Log) {
			if n.Log[pos].Term != entry.Term {
				n.Log = n.Log[:pos]
				n.Log = append(n.Log, entry)
				logChanged = true
			}
			// else: identical entry already present, nothing to do
		} else {
			n.Log = append(n.Log, entry)
			logChanged = true
		}
	}
	if logChanged {
		n.persistLocked()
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
