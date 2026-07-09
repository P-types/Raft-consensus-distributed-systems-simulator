# Phase 7 — Containerized Cluster

Runs the 3-node cluster as Docker containers via Compose, and adds an
automated chaos test that verifies Raft's safety properties over HTTP
instead of you eyeballing terminal logs.

**Same caveat as every Go phase in this project**: I don't have Docker or
network access in the environment I built this in, so this is written
carefully but genuinely untested. Report back exactly what `docker compose
up --build` prints if it doesn't work first try.

## What changed to make this Docker-friendly

1. **HTTP control endpoints** (`POST /propose`, `/partition`, `/heal`) —
   added specifically for this phase. Containers usually run detached
   (no interactive terminal), so the CLI commands from Phase 4/5 aren't a
   great fit anymore. Now the whole cluster is controllable with `curl`.
2. **Fixed a real bug this surfaced**: the old `main.go` blocked on reading
   `os.Stdin` in a loop — in a container with no TTY attached, stdin closes
   immediately (EOF), which would have made the process exit moments after
   starting. Fixed by running the CLI in a background goroutine and
   blocking the main process on an empty `select{}` instead, so it stays
   alive regardless of whether a terminal is attached.
3. Nodes now bind to `:PORT` (all interfaces) instead of `localhost:PORT` —
   inside a container, "localhost" only means "this container", not
   "reachable from other containers". Peers now use each other's **Docker
   Compose service name** as the hostname (e.g. `node-b:9002`).

## Running it

From the repo root (where `docker-compose.yml` lives):

```bash
docker compose up --build
```

This builds the image once and starts all 3 nodes. You should see
interleaved logs from all three (`node-a`, `node-b`, `node-c` prefixes)
in one terminal — election happening, one of them winning, heartbeats
going out.

Open `dashboard/index.html` in your browser same as before — it should
work identically against the containerized cluster, since the ports are
published to your host machine the same as running locally.

## Controlling it via curl

```bash
# submit a command (must be sent to whichever node is currently leader —
# check the dashboard, or docker compose logs, to see who that is)
curl -X POST http://localhost:9001/propose -d '{"command":"SET x=1"}'

# check a node's status
curl http://localhost:9001/status

# simulate a partition
curl -X POST http://localhost:9001/partition -d '{"peer_id":"B"}'

# heal it
curl -X POST http://localhost:9001/heal -d '{"peer_id":"B"}'
```

## The automated chaos test

```bash
chmod +x phase7_docker/chaos_test.sh   # first time only
./phase7_docker/chaos_test.sh
```

This runs 3 checks against the live cluster and reports PASS/FAIL for each:
1. Exactly one leader exists
2. A proposed command replicates and all 3 nodes converge on the same
   `commit_index`
3. **The core safety property**: a leader that gets partitioned from
   everyone else cannot advance its `commit_index` no matter what it's
   asked to propose — proving Raft's central guarantee automatically
   instead of you reading it off a dashboard.

This script is genuinely worth walking an interviewer through — it's the
difference between "I built a Raft implementation" and "I built a Raft
implementation and wrote an automated test proving its core safety
property holds under a real network partition."

## Stopping / cleaning up

```bash
docker compose down       # stop and remove containers
docker compose down -v    # also wipe persisted state (the Docker volumes)
```
