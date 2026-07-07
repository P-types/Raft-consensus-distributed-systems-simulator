// Command node starts a single Raft node as its own OS process.
//
// Run 3 of these in 3 separate terminals to form a real cluster:
//
//	go run ./cmd/node --id=A --address=localhost:9001 --peers=localhost:9002,localhost:9003
//	go run ./cmd/node --id=B --address=localhost:9002 --peers=localhost:9001,localhost:9003
//	go run ./cmd/node --id=C --address=localhost:9003 --peers=localhost:9001,localhost:9002
//
// Then in any terminal, type "propose <text>" — if that node isn't the
// leader it'll tell you so; find the leader from the logs and propose there.
// Type "status" to see term/state/log. Type "quit" to exit that node
// (useful for testing: kill the leader and watch a new election happen).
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

func main() {
	id := flag.String("id", "", "this node's id, e.g. A")
	address := flag.String("address", "", "address to listen on, e.g. localhost:9001")
	peersRaw := flag.String("peers", "", "comma-separated peer addresses, e.g. localhost:9002,localhost:9003")
	flag.Parse()

	if *id == "" || *address == "" {
		fmt.Println("usage: node --id=A --address=localhost:9001 --peers=localhost:9002,localhost:9003")
		os.Exit(1)
	}

	var peers []string
	if *peersRaw != "" {
		peers = strings.Split(*peersRaw, ",")
	}

	resetCh := make(chan struct{}, 1)
	resetElectionTimer := func() {
		select {
		case resetCh <- struct{}{}:
		default:
			// a reset is already pending, no need to queue another
		}
	}

	node := raft.NewNode(*id, peers, resetElectionTimer)

	if err := raft.StartServer(*address, node); err != nil {
		log.Fatalf("[%s] failed to start server on %s: %v", *id, *address, err)
	}
	log.Printf("[%s] listening on %s, peers=%v", *id, *address, peers)

	// election timeout loop — runs for the lifetime of the process
	go func() {
		timer := time.NewTimer(randomElectionTimeout())
		for {
			select {
			case <-timer.C:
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

	// simple CLI so you can interact with this node from its own terminal
	fmt.Println("Commands: propose <text> | status | quit")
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

		case "quit":
			fmt.Println("exiting")
			os.Exit(0)

		default:
			fmt.Println("unknown command. use: propose <text> | status | quit")
		}
	}
}
