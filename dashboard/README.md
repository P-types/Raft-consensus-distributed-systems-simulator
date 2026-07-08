# Phase 6 — Live Dashboard

A single self-contained HTML file — no npm install, no build step. Polls
each node's `/status` endpoint every 500ms and renders live state.

## Why polling instead of real WebSockets

True push-based WebSockets in Go need either a third-party library
(`gorilla/websocket`) or hand-rolling the WebSocket handshake protocol —
both risky to write without being able to compile-test first (same
constraint that led to `net/rpc` over gRPC back in Phase 4). HTTP polling
every 500ms is visually indistinguishable from push at this scale, and
keeps the "zero external dependencies, `go build` just works" property.
See `docs/decisions.md`.

## Running it

1. Start your 3-node cluster as usual (see `phase4_networking/README.md`).
   Each node now also logs its dashboard URL on startup, e.g.:
   ```
   [A] dashboard status endpoint: http://localhost:9001/status
   ```
2. Open `dashboard/index.html` directly in your browser — just double-click
   it, or drag it into a browser window. No server needed for the
   dashboard itself.
3. The 3 URL fields at the top default to `localhost:9001/9002/9003` —
   adjust them if you started your nodes on different ports.

## What to look for

- The card with the green top border and "LEADER" badge is the current
  leader — this should always be exactly one node at a time.
- Log entries in **green** are committed; entries in **blue** are
  replicated but not yet committed (or committed on the leader but not
  yet confirmed to this particular follower — remember the commit-index
  lag we noted back in Phase 3 notes).
- A gray "UNREACHABLE" card means that node's process isn't responding —
  useful for watching a partition or crash in real time instead of
  reading it from terminal logs.
- **The red banner at the top is a real safety check, not decoration**: if
  the dashboard ever detects two nodes both claiming LEADER in the same
  term, it says so loudly. That should be structurally impossible if the
  election logic is correct — if you ever see it fire, that's a genuine
  bug worth chasing, not a dashboard glitch.

## Try this

Open the dashboard, then in your terminals: `propose SET x=1` on the
leader, watch the log entry appear on all 3 cards and turn green once
committed. Then `partition` the leader from the other two (see Phase 5)
and watch a new leader get elected live on the dashboard, the old leader's
card losing its LEADER badge, and its stale uncommitted entry either
staying uncommitted (if you didn't heal it) or disappearing once healed
and it adopts the majority's log.
