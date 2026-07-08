// Exposes GET /status as JSON on each node — this is what dashboard/index.html
// polls to render the live cluster view. Deliberately separate from the
// net/rpc machinery in rpc.go: this is a "read my state for humans" endpoint,
// not part of the Raft protocol itself.
package raft

import (
	"encoding/json"
	"net/http"
)

type LogEntryView struct {
	Index   int    `json:"index"`
	Term    int    `json:"term"`
	Command string `json:"command"`
}

type StatusView struct {
	ID          string         `json:"id"`
	State       string         `json:"state"`
	CurrentTerm int            `json:"current_term"`
	VotedFor    string         `json:"voted_for"`
	CommitIndex int            `json:"commit_index"`
	Log         []LogEntryView `json:"log"`
	Peers       []string       `json:"peers"`
}

func (n *Node) GetStatusView() StatusView {
	n.mu.Lock()
	defer n.mu.Unlock()

	entries := make([]LogEntryView, len(n.Log))
	for i, e := range n.Log {
		entries[i] = LogEntryView{Index: i + 1, Term: e.Term, Command: e.Command}
	}

	peerIDs := make([]string, 0, len(n.Peers))
	for id := range n.Peers {
		peerIDs = append(peerIDs, id)
	}

	return StatusView{
		ID:          n.ID,
		State:       n.State.String(),
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		CommitIndex: n.CommitIndex,
		Log:         entries,
		Peers:       peerIDs,
	}
}

// RegisterStatusEndpoint exposes GET /status with permissive CORS so a
// browser-based dashboard — running from a totally different origin than
// this node's process — can poll it directly from the user's own browser.
// Also handles the CORS preflight (OPTIONS) request some browsers send
// before allowing a cross-origin GET, and sets the Private-Network-Access
// header some newer browsers require for a page to fetch a localhost
// address at all.
func RegisterStatusEndpoint(node *Node) {
	http.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Private-Network", "true")

		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.WriteHeader(http.StatusNoContent)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(node.GetStatusView())
	})
}
