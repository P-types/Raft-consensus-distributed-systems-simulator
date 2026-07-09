// Command node starts a single Raft node as its own OS process.
//
// Run 3 of these in 3 separate terminals to form a real cluster:
//
//	go run ./cmd/node --id=A --address=localhost:9001 --peers=B=localhost:9002,C=localhost:9003
//	go run ./cmd/node --id=B --address=localhost:9002 --peers=A=localhost:9001,C=localhost:9003
//	go run ./cmd/node --id=C --address=localhost:9003 --peers=A=localhost:9001,B=localhost:9002
//
// Note --peers format: "peerID=address" pairs, comma-separated. The ID is
// needed (not just the address) so that "partition <id>" below can block a
// specific peer by name.
//
// Commands (type into any node's terminal):
//   propose <text>   - submit a command (only works on the current leader)
//   status           - show term/state/log/commit_index
//   partition <id>   - simulate cutting the network link to that peer
//   heal <id>        - restore the link
//   quit             - exit this process (simulates a crash)
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"
	"time"

	"raftsim/raft"
)

const (
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond
)

func randomElectionTimeout() time.Duration {
	span := electionTimeoutMax - electionTimeoutMin
	return electionTimeoutMin + time.Duration(rand.Int63n(int64(span)))
}

// parsePeers turns "B=localhost:9002,C=localhost:9003" into a map.
func parsePeers(raw string) (map[string]string, error) {
	peers := make(map[string]string)
	if raw == "" {
		return peers, nil
	}
	for _, pair := range strings.Split(raw, ",") {
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, fmt.Errorf("invalid --peers entry %q, expected format id=address", pair)
		}
		peers[parts[0]] = parts[1]
	}
	return peers, nil
}

func main() {
	id := flag.String("id", "", "this node's id, e.g. A")
	address := flag.String("address", "", "address to listen on, e.g. localhost:9001")
	peersRaw := flag.String("peers", "", "comma-separated peerID=address pairs, e.g. B=localhost:9002,C=localhost:9003")
	statefile := flag.String("statefile", "", "path to persist state (default: raft-state-<id>.json)")
	flag.Parse()

	if *id == "" || *address == "" {
		fmt.Println("usage: node --id=A --address=localhost:9001 --peers=B=localhost:9002,C=localhost:9003")
		os.Exit(1)
	}

	peers, err := parsePeers(*peersRaw)
	if err != nil {
		log.Fatalf("bad --peers flag: %v", err)
	}

	statePath := *statefile
	if statePath == "" {
		statePath = fmt.Sprintf("raft-state-%s.json", *id)
	}

	resetCh := make(chan struct{}, 1)
	resetElectionTimer := func() {
		select {
		case resetCh <- struct{}{}:
		default:
			// a reset is already pending, no need to queue another
		}
	}

	node, err := raft.NewNodeFromPersistedState(*id, peers, statePath, resetElectionTimer)
	if err != nil {
		log.Fatalf("[%s] failed to load persisted state from %s: %v", *id, statePath, err)
	}
	log.Printf("[%s] state file: %s (term=%d, votedFor=%q, %d log entries restored)",
		*id, statePath, node.CurrentTerm, node.VotedFor, len(node.Log))

	if err := raft.StartServer(*address, node); err != nil {
		log.Fatalf("[%s] failed to start server on %s: %v", *id, *address, err)
	}
	raft.RegisterStatusEndpoint(node)
	raft.RegisterProposeEndpoint(node)
	raft.RegisterPartitionEndpoint(node)
	raft.RegisterHealEndpoint(node)
	log.Printf("[%s] listening on %s, peers=%v", *id, *address, peers)
	log.Printf("[%s] dashboard status endpoint: http://%s/status", *id, *address)
	log.Printf("[%s] HTTP control endpoints: POST /propose, /partition, /heal", *id)

	// election timeout loop — runs for the lifetime of the process
	go func() {
		timer := time.NewTimer(randomElectionTimeout())
		for {
			select {
			case <-timer.C:
				if node.IsLeader() {
					// We're leader — our own heartbeats are what keeps
					// followers happy, not this timer. Don't start an
					// election against ourselves; just keep the timer
					// alive in case we get demoted later (e.g. a higher
					// term shows up), at which point resetElectionTimer
					// from HandleAppendEntries/HandleRequestVote takes over.
					timer.Reset(randomElectionTimeout())
					continue
				}
				go node.RunForElection()
				timer.Reset(randomElectionTimeout())
			case <-resetCh:
				if !timer.Stop() {
					<-timer.C
				}
				timer.Reset(randomElectionTimeout())
			}
		}
	}()

	// simple CLI so you can interact with this node from its own terminal.
	// Runs in a goroutine and NEVER exits the process on its own — this
	// matters specifically for Docker: a container run without an
	// interactive TTY gets stdin closed immediately (EOF), which would
	// make a blocking scanner loop in main() return right away and kill
	// the whole node process moments after it started. Running it in the
	// background and blocking main() on an empty channel instead means
	// this node keeps serving RPC/HTTP regardless of whether a terminal
	// is attached — remote control is via the HTTP endpoints
	// (propose/partition/heal) in that case anyway.
	go func() {
		fmt.Println("Commands: propose <text> | status | partition <id> | heal <id> | quit")
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			parts := strings.SplitN(line, " ", 2)
			cmd := parts[0]

			switch cmd {
			case "propose":
				if len(parts) < 2 {
					fmt.Println("usage: propose <text>")
					continue
				}
				index, err := node.Propose(parts[1])
				if err != nil {
					fmt.Printf("cannot propose: %v (this node isn't leader)\n", err)
					continue
				}
				fmt.Printf("appended at index %d, replicating in background...\n", index)

			case "status":
				node.PrintStatus()

			case "partition":
				if len(parts) < 2 {
					fmt.Println("usage: partition <peer_id>")
					continue
				}
				node.BlockPeer(parts[1])
				fmt.Printf("simulated partition: now ignoring peer %q in both directions\n", parts[1])

			case "heal":
				if len(parts) < 2 {
					fmt.Println("usage: heal <peer_id>")
					continue
				}
				node.UnblockPeer(parts[1])
				fmt.Printf("healed link to peer %q\n", parts[1])

			case "quit":
				fmt.Println("exiting")
				os.Exit(0)

			default:
				fmt.Println("unknown command. use: propose <text> | status | partition <id> | heal <id> | quit")
			}
		}
		// scanner.Scan() returned false — stdin closed or hit EOF (normal
		// in a container with no TTY attached). Deliberately NOT exiting
		// here: the node should keep running and stay controllable via
		// HTTP even without a terminal attached.
	}()

	select {} // block forever; this process's real work happens in goroutines
	// (RPC server, HTTP endpoints, election timer, heartbeat loop) started above
}
