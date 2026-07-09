// HTTP command endpoints — lets the cluster be controlled remotely via
// curl instead of needing an interactive terminal attached to each
// container's stdin. This matters specifically for Phase 7: containers
// run detached by default, so the CLI in main.go isn't a great fit once
// everything's containerized. These endpoints do exactly what the CLI
// commands do, just reachable over HTTP.
package raft

import (
	"encoding/json"
	"net/http"
)

type proposeRequest struct {
	Command string `json:"command"`
}
type proposeResponse struct {
	Index int    `json:"index,omitempty"`
	Error string `json:"error,omitempty"`
}

type peerRequest struct {
	PeerID string `json:"peer_id"`
}
type peerResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// withCORS wraps a handler with the same permissive CORS + preflight
// handling as RegisterStatusEndpoint — every command endpoint needs this
// since they're all called from the browser dashboard's origin.
func withCORS(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Private-Network", "true")

		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.WriteHeader(http.StatusNoContent)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}
}

func RegisterProposeEndpoint(node *Node) {
	http.HandleFunc("/propose", withCORS(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			json.NewEncoder(w).Encode(proposeResponse{Error: "use POST"})
			return
		}

		var req proposeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(proposeResponse{Error: "invalid JSON body, expected {\"command\": \"...\"}"})
			return
		}

		index, err := node.Propose(req.Command)
		if err != nil {
			w.WriteHeader(http.StatusConflict) // this node isn't leader
			json.NewEncoder(w).Encode(proposeResponse{Error: err.Error()})
			return
		}

		json.NewEncoder(w).Encode(proposeResponse{Index: index})
	}))
}

func RegisterPartitionEndpoint(node *Node) {
	http.HandleFunc("/partition", withCORS(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			json.NewEncoder(w).Encode(peerResponse{Error: "use POST"})
			return
		}
		var req peerRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PeerID == "" {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(peerResponse{Error: "invalid JSON body, expected {\"peer_id\": \"B\"}"})
			return
		}
		node.BlockPeer(req.PeerID)
		json.NewEncoder(w).Encode(peerResponse{OK: true})
	}))
}

func RegisterHealEndpoint(node *Node) {
	http.HandleFunc("/heal", withCORS(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			json.NewEncoder(w).Encode(peerResponse{Error: "use POST"})
			return
		}
		var req peerRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PeerID == "" {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(peerResponse{Error: "invalid JSON body, expected {\"peer_id\": \"B\"}"})
			return
		}
		node.UnblockPeer(req.PeerID)
		json.NewEncoder(w).Encode(peerResponse{OK: true})
	}))
}
