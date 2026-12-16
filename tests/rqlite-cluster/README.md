# stalwart-rqlite cluster test lab

This lab runs a 3-node Stalwart cluster on a single Docker host (tested in WSL2 Ubuntu). Each node is its own network namespace containing:

- **rqliteN**: rqlited v10.10.2 at 172.30.0.1N, port 4001 for HTTP and 4002 for Raft.
- **stalwartN**: this fork, using the rqlite data store, with blobs stored in rqlite. It reaches its local rqlited at `127.0.0.1:4001`.
- **sidecarN**: `sidecar/sidecar.py`. It receives the leader notifications on `127.0.0.1:9000/leader` and moves the floating IP `172.30.0.100` onto or off the node.
- **netN**: owns the namespace. It is a netshoot container and also provides `iptables` for fault injection.

A Valkey (Redis) server at `172.30.0.5` is the shared in-memory store and, through the `Default` coordinator, the cluster pub/sub. Stalwart refuses to enable a cluster coordinator without a Redis or Keep in-memory store, so this is a required component, not an rqlite limitation.

```sh
./cluster.sh build   # compile stalwart (rust container, LTO off) + images
./cluster.sh up      # rqlite + sidecars, bootstrap via JMAP, start 3 nodes
./cluster.sh test    # all tests, or e.g. ./cluster.sh test leader_partition
./cluster.sh logs stalwart1
./cluster.sh down    # removes containers, volumes and ./state
```

`up` bootstraps node 1 through the JMAP `x:Bootstrap` object. This writes `state/node1/config.json`, which is a copy of the rqlite data store settings. It also sets the coordinator to `Default` (Redis) and creates the test accounts `alice` and `bob` in `example.com`. Nodes 2 and 3 then start from the same `config.json`.

## Tests (`cluster_test.py`)

| Test | What it checks |
|---|---|
| `initial_leader` | Exactly one node reports itself as leader, it matches rqlite's leader, and it holds the VIP. The VIP answers HTTP. |
| `mail_cross_node` | Mail submitted on node 1 (SMTP 465) can be read through JMAP on nodes 2 and 3. |
| `concurrent_delivery` | 6 parallel SMTP sessions, 2 per node, each deliver 5 messages, 30 in total. Nothing is lost, and the IMAP UIDs are unique and gap-free on every node. |
| `status_blip` | The leader's own `/status` endpoint is unreachable for 1s, which is shorter than the debounce. No notification may be sent. |
| `network_blip` | The leader's network is down for 1s. The cluster must end in a consistent state, and no node may flip its reported role within the debounce window. |
| `leader_partition` | The leader is isolated for 12s. A new leader must be notified and the old one must report that it stepped down. After the network heals, the old node rejoins as a follower and delivers mail. |
| `rqlited_down` | rqlited is stopped on the leader node. That node must report not-leader, and its Stalwart must keep working through the other rqlite nodes. |
| `resend` | Every node re-sends its current role within the 30s resend interval. |

Every notification is recorded in `state/sidecarN/events.jsonl`, and the test results are written to `state/results.json`.

## rqlite Raft timeouts

Put `RQLITE_RAFT_FLAGS=...` in `.env` to pass extra flags to every rqlited, then recreate the containers with `docker compose up -d rqlite1 rqlite2 rqlite3`. `./raft_matrix.sh [default A-3s B-5s]` measures, for each profile, which exact-length blips (1s, 2s, 3s) leave leadership in place, and how long failover takes. It uses the extra tests `blip_keeps_leader` (`BLIPS=1,2` sets the blip lengths) and `failover_time`. The results are in `docs/rqlite.md`.

