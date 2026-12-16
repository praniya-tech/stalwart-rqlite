#!/usr/bin/env bash
# Compare rqlite raft timeout profiles: which blips leave leadership in place,
# and how long a real failover takes until the new leader's sidecar is notified.
set -uo pipefail
cd "$(dirname "$0")"
declare -A PROFILES=(
    [default]=""
    [A-3s]="-raft-heartbeat-timeout 3s -raft-election-timeout 3s -raft-leader-lease-timeout 2500ms"
    [B-5s]="-raft-heartbeat-timeout 5s -raft-election-timeout 5s -raft-leader-lease-timeout 4s"
)
for name in ${@:-default A-3s B-5s}; do
    echo "RQLITE_RAFT_FLAGS=${PROFILES[$name]}" > .env
    docker compose up -d rqlite1 rqlite2 rqlite3 >/dev/null 2>&1
    sleep 20
    echo "### profile $name: ${PROFILES[$name]:-(rqlite defaults)}"
    for b in 1 2 3; do
        BLIPS=$b python3 cluster_test.py test blip_keeps_leader 2>&1 | grep -E "^ +(PASS|FAIL)" | cut -c1-150 | sed "s/^/  blip ${b}s: /"
    done
    for i in 1 2 3; do
        python3 cluster_test.py test failover_time 2>&1 | grep -E "^ +(PASS|FAIL)" | cut -c1-150 | sed "s/^/  /"
    done
done
