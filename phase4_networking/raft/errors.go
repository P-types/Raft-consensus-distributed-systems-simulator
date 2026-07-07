package raft

import "errors"

var errTimeout = errors.New("rpc call timed out")
