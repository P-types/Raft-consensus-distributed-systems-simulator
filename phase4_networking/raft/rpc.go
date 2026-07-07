package raft

import (
	"net"
	"net/http"
	"net/rpc"
)

// RPCServer is the thing actually registered with Go's net/rpc — its
// method names ("RequestVote", "AppendEntries") are what peers dial into
// by name over the wire (see election.go/replication.go: "RPCServer.RequestVote").
type RPCServer struct {
	Node *Node
}

func (s *RPCServer) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	s.Node.HandleRequestVote(args, reply)
	return nil
}

func (s *RPCServer) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	s.Node.HandleAppendEntries(args, reply)
	return nil
}

// StartServer opens a real TCP listener on `address` (e.g. "localhost:9001")
// and starts serving RPCs for this node. Runs forever in a background
// goroutine — this is genuinely a separate network endpoint now, not a
// function call standing in for one.
func StartServer(address string, node *Node) error {
	server := rpc.NewServer()
	if err := server.Register(&RPCServer{Node: node}); err != nil {
		return err
	}
	server.HandleHTTP(rpc.DefaultRPCPath, rpc.DefaultDebugPath)

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	go http.Serve(listener, nil)
	return nil
}
