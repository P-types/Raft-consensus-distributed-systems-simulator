#!/usr/bin/env bash
# Automated chaos test — exercises the cluster via the HTTP control
# endpoints (propose/partition/heal/status) and checks Raft's actual
# safety properties automatically, instead of you eyeballing terminal
# output. Run this against either the Docker Compose cluster or 3 local
# `go run` processes — it only needs the HTTP ports reachable.
#
# Usage: ./phase7_docker/chaos_test.sh
# (run from the repo root, or adjust NODES below)

set -uo pipefail

NODES=("localhost:9001" "localhost:9002" "localhost:9003")
IDS=("A" "B" "C")

pass=0
fail=0

check() {
  local description="$1"
  local result="$2"
  if [ "$result" = "true" ]; then
    echo "  PASS: $description"
    pass=$((pass + 1))
  else
    echo "  FAIL: $description"
    fail=$((fail + 1))
  fi
}

status_of() {
  curl -s "http://$1/status"
}

find_leader() {
  for node in "${NODES[@]}"; do
    state=$(status_of "$node" | grep -o '"state":"[^"]*"' | cut -d'"' -f4)
    if [ "$state" = "Leader" ]; then
      echo "$node"
      return
    fi
  done
  echo ""
}

count_leaders() {
  local count=0
  for node in "${NODES[@]}"; do
    state=$(status_of "$node" | grep -o '"state":"[^"]*"' | cut -d'"' -f4)
    if [ "$state" = "Leader" ]; then
      count=$((count + 1))
    fi
  done
  echo "$count"
}

echo "=== Chaos Test 1: exactly one leader exists ==="
sleep 1
leader=$(find_leader)
if [ -n "$leader" ]; then
  check "a leader exists ($leader)" "true"
else
  check "a leader exists" "false"
fi

leader_count=$(count_leaders)
check "exactly one node claims leadership (found $leader_count)" "$([ "$leader_count" = "1" ] && echo true || echo false)"

echo ""
echo "=== Chaos Test 2: propose + replication converges ==="
if [ -n "$leader" ]; then
  curl -s -X POST "http://$leader/propose" -d '{"command":"SET chaos_test=1"}' > /dev/null
  sleep 1 # give heartbeats a couple rounds to replicate + commit

  all_match="true"
  reference_commit=""
  for node in "${NODES[@]}"; do
    commit=$(status_of "$node" | grep -o '"commit_index":[0-9]*' | cut -d':' -f2)
    if [ -z "$reference_commit" ]; then
      reference_commit="$commit"
    elif [ "$commit" != "$reference_commit" ]; then
      all_match="false"
    fi
  done
  check "all 3 nodes converge on the same commit_index ($reference_commit)" "$all_match"
else
  echo "  SKIP: no leader found, cannot test replication"
fi

echo ""
echo "=== Chaos Test 3: partitioned leader cannot illegally advance commit_index ==="
if [ -n "$leader" ]; then
  leader_id=""
  for i in "${!NODES[@]}"; do
    if [ "${NODES[$i]}" = "$leader" ]; then
      leader_id="${IDS[$i]}"
    fi
  done

  # partition the leader from everyone
  for id in "${IDS[@]}"; do
    if [ "$id" != "$leader_id" ]; then
      curl -s -X POST "http://$leader/partition" -d "{\"peer_id\":\"$id\"}" > /dev/null
    fi
  done

  before_commit=$(status_of "$leader" | grep -o '"commit_index":[0-9]*' | cut -d':' -f2)
  curl -s -X POST "http://$leader/propose" -d '{"command":"SET should_not_commit=1"}' > /dev/null
  sleep 1
  after_commit=$(status_of "$leader" | grep -o '"commit_index":[0-9]*' | cut -d':' -f2)

  check "partitioned leader's commit_index did NOT advance ($before_commit -> $after_commit)" \
    "$([ "$before_commit" = "$after_commit" ] && echo true || echo false)"

  sleep 1 # let the majority side elect a new leader
  leader_count_during_partition=$(count_leaders)
  check "at most one leader exists even during partition (found $leader_count_during_partition)" \
    "$([ "$leader_count_during_partition" -le 1 ] && echo true || echo false)"

  # heal it back
  for id in "${IDS[@]}"; do
    if [ "$id" != "$leader_id" ]; then
      curl -s -X POST "http://$leader/heal" -d "{\"peer_id\":\"$id\"}" > /dev/null
    fi
  done
  sleep 1
  echo "  (healed $leader_id back into the cluster)"
else
  echo "  SKIP: no leader found, cannot test partition behavior"
fi

echo ""
echo "=== Results: $pass passed, $fail failed ==="
if [ "$fail" -gt 0 ]; then
  exit 1
fi
