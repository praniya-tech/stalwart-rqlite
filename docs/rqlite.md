# rqlite data store

This fork adds [rqlite](https://rqlite.io) — replicated SQLite on Raft — as a
Stalwart **data store**, so an on-prem cluster can run without PostgreSQL or
FoundationDB. It also adds a **leader-change notifier**, which lets a floating
IP follow the rqlite leader.

## Architecture

```
            ┌──────────── node A ────────────┐   ┌─── node B ───┐   ┌─── node C ───┐
 clients ─▶ │ floating IP ◀── sidecar ◀─POST─┐ │   │  ...         │   │  ...         │
            │                 Stalwart ──────┘ │   │  Stalwart    │   │  Stalwart    │
            │                   │ HTTP         │   │    │         │   │    │         │
            │                 rqlited ◀────────┼───┼─▶ rqlited ◀──┼───┼─▶ rqlited    │
            └──────────────────────────────────┘   └──────────────┘   └──────────────┘
```

* Each node runs its own `rqlited` process. Stalwart reaches it over the rqlite
  HTTP API, usually on `http://127.0.0.1:4001`. Writes that reach a follower
  are forwarded to the leader by rqlite.
* The rqlite store holds only the *data* store. You still need to configure:
  * a **blob store**: S3/MinIO/Garage or a shared filesystem (see below).
  * a **Redis/Valkey (or Stalwart Keep) in-memory store**. Stalwart will not
    enable a cluster coordinator without one, whatever coordinator is chosen.
  * a **coordinator** for cluster pub/sub. `Default` reuses the Redis in-memory
    store, which saves running NATS/Kafka/Zenoh. rqlite does not replace it.
  * Build with the `redis` cargo feature for the above (it is not in the
    default feature set).

## Requirements

* rqlite 8.x. The backend uses SQLite's `unhex()`, which needs SQLite ≥ 3.41;
  current rqlite releases bundle a newer version.
* Build Stalwart with the `rqlite` cargo feature, which is enabled by default
  in this fork:
  `cargo build --release -p stalwart --features rqlite`.

## Configuration

The data store lives in Stalwart's local data store settings file, the JSON
file Stalwart reads at startup. Durations are in **milliseconds**, and `urls`
is a map of URL → `true`; the first URL should be the local node:

```json
{
  "@type": "Rqlite",
  "urls": {
    "http://127.0.0.1:4001": true,
    "http://10.0.0.2:4001": true,
    "http://10.0.0.3:4001": true
  },
  "authUsername": "stalwart",
  "authSecret": { "@type": "EnvironmentVariable", "variableName": "RQLITE_PASSWORD" },
  "allowInvalidCerts": false,
  "responseTimeout": 30000,
  "readConsistency": "weak",

  "leaderNotifyUrl": "http://127.0.0.1:8099/rqlite-leader",
  "leaderNotifyAuth": "Bearer change-me",
  "pollInterval": 500,
  "leaderDebounce": 3000,
  "leaderResendInterval": 30000
}
```

| Setting | Default | Meaning |
|---|---|---|
| `urls` | `http://127.0.0.1:4001` | rqlite nodes. Requests go to the first URL that answers; the others are fallbacks. |
| `authUsername` / `authSecret` | none | HTTP basic auth for rqlite. |
| `allowInvalidCerts` | `false` | Accept self-signed certificates for `https://` URLs. |
| `responseTimeout` | 30000 | Per-request timeout in ms. |
| `readConsistency` | `weak` | rqlite read level: `none`, `weak`, `linearizable`, `strong` or `auto`. `weak` reads go through the leader and are almost always fresh. `none` reads from the local node: fastest, but it can return stale data. |
| `leaderNotifyUrl` | none | Turns on the leader notifier and sets the endpoint it calls. |
| `leaderNotifyAuth` | none | Sent as-is in the notification's `Authorization` header. |
| `pollInterval` | 500 | How often the notifier polls the local node's `GET /status`, in ms. |
| `leaderDebounce` | 3000 | A role change must hold this long before it is reported, in ms. |
| `leaderResendInterval` | 30000 | The current role is re-sent this often, so a restarted sidecar catches up, in ms. |

Tables are created automatically on first start. All Stalwart nodes must point
at the same rqlite cluster.

## Leader-change notifier

rqlite's `RegisterLeaderChange` channel exists only inside the Go process. Over
HTTP, the only option is to poll the local node's `/status` endpoint.

* **Polling:** every `pollInterval`, Stalwart checks whether **its own** rqlite
  node is the Raft leader (`store.raft.state == "Leader"`). If the local
  `rqlited` can't be reached, the node counts as **not leader**.
* **Debounce:** a role change is reported only after it has been observed
  without interruption for `leaderDebounce`. Network blips and elections that
  settle quickly are never sent.
* **Delivery:** notifications are retried with backoff (up to 30s) until they
  succeed. The current role is re-sent every `leaderResendInterval`.

### Debounce vs. rqlite Raft timeouts

The debounce hides only role changes that **undo themselves**. If a blip is
long enough for rqlite to actually elect a new leader, the new role is real
and is reported, and the floating IP moves. Whether a blip triggers an
election depends on rqlite's Raft timeouts, not on Stalwart. To ride out short
blips, raise them on **every** `rqlited`:

```
rqlited -raft-heartbeat-timeout 3s -raft-election-timeout 3s -raft-leader-lease-timeout 2500ms ...
```

Measured with the lab in `tests/rqlite-cluster`: 3 nodes, `leaderDebounce`
3s, the leader's network fully cut for an exact duration, one run per blip
length. The failover column shows the time from cutting off the leader until
the new leader's sidecar was notified, over 3 runs.

| rqlite profile | 1s blip | 2s blip | 3s blip | Failover to new leader |
|---|---|---|---|---|
| defaults (1s / 1s / lease default) | stays | moves | moves | 5.7–7.7s |
| 3s / 3s / lease 2.5s | stays | stays | moves | 9.2–13.4s |
| 5s / 5s / lease 4s | stays | stays | stays | 14.7–17.3s |

The flags are heartbeat timeout / election timeout / leader lease timeout.
The lease must not exceed the heartbeat timeout.

There is a trade-off: longer timeouts survive longer blips, but a dead leader
is replaced more slowly. While a leader is unreachable, writes wait until a
leader is available again. Pick the shortest profile that covers the blips
your network actually has. A clean `rqlited` shutdown hands over leadership
in a few seconds whatever the profile.

Each notification is a `POST` with a JSON body:

```json
{
  "event": "rqlite.leader",
  "reason": "changed",
  "isLeader": true,
  "nodeId": "node1",
  "leaderId": "node1",
  "leaderAddr": "10.0.0.1:4002",
  "term": 7,
  "sequence": 12,
  "timestamp": 1765900000,
  "error": null
}
```

* `reason` is `changed` or `resend`.
* `sequence` increases with every POST from one Stalwart process; drop
  messages whose `sequence` is lower than the last one you handled.
* `error` holds the reason when the node is reported as not leader because
  `/status` could not be read.
* Any 2xx response counts as delivered.

### Minimal sidecar (Python)

A sketch: run it as root, or with `CAP_NET_ADMIN`, on every node.

```python
#!/usr/bin/env python3
import json, subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer

VIP, DEV, TOKEN = "10.0.0.100/24", "eth0", "Bearer change-me"
last_seq = -1

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        global last_seq
        if self.headers.get("Authorization") != TOKEN:
            self.send_response(401); self.end_headers(); return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if body["sequence"] > last_seq:
            last_seq = body["sequence"]
            action = "add" if body["isLeader"] else "del"
            subprocess.run(["ip", "addr", action, VIP, "dev", DEV], check=False)
            if body["isLeader"]:  # announce the move to the network
                subprocess.run(["arping", "-U", "-c", "3", "-I", DEV, VIP.split("/")[0]], check=False)
        self.send_response(204); self.end_headers()

HTTPServer(("127.0.0.1", 8099), Handler).serve_forever()
```

The sequence counter starts again from 1 whenever Stalwart restarts. A
production sidecar should reset `last_seq` when the sequence goes backwards
(for example, when it drops to 1).

## Blob storage

Blobs *can* be stored in rqlite, and that works with no extra setup. But every
blob is copied through the Raft log and sent as hex inside JSON, which bloats
the log and slows snapshots. For production, configure a separate blob store,
such as MinIO/Garage replicated across the nodes, or a shared filesystem.

Using Stalwart's own WebDAV as the blob store doesn't work. WebDAV file
contents are themselves stored in the blob store, so the blob store would be
writing into itself. It wouldn't save any space either: Stalwart already stores
blobs by content hash (BLAKE3) and links each one to its users, so a blob
shared by many messages or users is stored once.

## How writes work

rqlite has no interactive transactions, so writes use optimistic concurrency
control:

1. **Read:** every value the batch needs to read is fetched in as few requests
   as possible. That covers ID allocation counters, merge targets, asserted
   values and add-and-get counters.
2. **Plan:** the batch is evaluated locally, producing a list of SQL
   statements.
3. **Commit:** the statements are sent in one atomic
   `/db/execute?transaction` request. It starts with one *guard* statement per
   value read. A guard inserts `NULL` into the `NOT NULL` table
   `_stalwart_guard` if the value changed since it was read, and the error
   rolls back the whole transaction.
4. **Retry:** a guard failure is retried with backoff, using the same limits as
   the other backends.

Things to know:

* Requests that **time out** are not retried automatically, because the write
  may or may not have been applied. A connection that is refused, or an HTTP
  503 (no leader), is retried and fails over to the next URL.
* Stalwart's built-in backup and restore don't support rqlite. Use rqlite's
  own `GET /db/backup` and `rqlite .restore` instead.
* Directory and lookup SQL queries are supported, except for BLOB parameters.
