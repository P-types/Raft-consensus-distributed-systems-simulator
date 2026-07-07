// Persistence: Raft requires CurrentTerm, VotedFor, and Log to survive a
// crash — without this, a restarted node could vote twice in the same
// term (having forgotten it already voted), which breaks the one-vote-per-
// term guarantee that makes majority elections safe in the first place.
package raft

import (
	"encoding/json"
	"log"
	"os"
)

type PersistentState struct {
	CurrentTerm int
	VotedFor    string
	Log         []LogEntry
}

// savePersistentState writes atomically: write to a temp file, then rename
// over the real file. A crash mid-write leaves the OLD file intact instead
// of a half-written corrupt one — rename is atomic on the same filesystem.
func savePersistentState(path string, state PersistentState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

// loadPersistentState returns (state, true, nil) if a state file existed,
// or (zero-value, false, nil) if this is a fresh node with no prior state.
func loadPersistentState(path string) (PersistentState, bool, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return PersistentState{}, false, nil
	}
	if err != nil {
		return PersistentState{}, false, err
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return PersistentState{}, false, err
	}
	return state, true, nil
}

// persistLocked saves current state to disk. Caller MUST already hold n.mu.
// Called anywhere CurrentTerm, VotedFor, or Log changes. If StatePath is
// empty (not configured), this is a no-op — useful for the in-memory-only
// tests we might add later.
func (n *Node) logPersistError(err error) {
	log.Printf("[%s] WARNING: failed to persist state: %v", n.ID, err)
}

func (n *Node) persistLocked() {
	if n.StatePath == "" {
		return
	}
	state := PersistentState{
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		Log:         n.Log,
	}
	if err := savePersistentState(n.StatePath, state); err != nil {
		// In a production system this would be much more serious (probably
		// should crash rather than continue with an un-persisted state
		// change). Logging is enough for this project.
		n.logPersistError(err)
	}
}
