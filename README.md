# Raft Consensus Simulator

A from-scratch implementation of the Raft consensus algorithm, built in phases:
starting with the core state machine, then leader election, log replication,
real networking (gRPC), fault-tolerance testing, and finally a live web
dashboard visualizing elections and replication as they happen.

## Why this project

Most student projects are CRUD apps or thin LLM wrappers. Raft is the
algorithm underlying real production systems (etcd, Kubernetes, CockroachDB,
Consul) — building it from the paper up demonstrates distributed-systems
fundamentals that are rarely touched at the undergrad level.

Reference: ["In Search of an Understandable Consensus Algorithm"](https://raft.github.io/raft.pdf)
(Ongaro & Ousterhout) — the original Raft paper.

## Status

- [x] Phase 1 — Core node state (Follower/Candidate/Leader, terms)
- [x] Phase 2 — Leader election (in-process simulation)
- [x] Phase 3 — Log replication
- [x] Phase 4 — Real networking (Go, net/rpc) — written but not yet compiled/verified locally
- [x] Phase 5 — Fault tolerance (persistence + simulated partitions) — same caveat as Phase 4
- [x] Phase 6 — Web dashboard (HTTP polling, see docs/decisions.md for why not WebSockets)
- [x] Phase 7 — Containerized cluster (Docker Compose) — same untested-by-me caveat as other Go phases
- [ ] Phase 4 — Real networking (gRPC)
- [ ] Phase 5 — Fault tolerance (node crashes, partitions)
- [ ] Phase 6 — Web dashboard (React + WebSockets)
- [ ] Phase 7 — Containerized cluster (Docker Compose)

## Structure

```
phase1_state/         core RaftNode class — state transitions, no networking
phase2_election/      leader election logic (in-process RPC simulation)
phase3_replication/   log replication + commit logic
phase4_networking/    gRPC-based real networking between separate processes
phase5_fault_tolerance/  chaos testing — kill nodes, partition network
dashboard/            React frontend visualizing cluster state live
docs/                 theory notes and design-decision log
```

## Running it

Each phase folder is runnable on its own as we build it. See that phase's
comments for specifics. Overall setup:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Docs

- `docs/raft-notes.md` — Raft theory, explained in my own words as I learn it
- `docs/decisions.md` — short log of technical decisions and why
