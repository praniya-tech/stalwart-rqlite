# stalwart-rqlite

<p>
  <a href="https://github.com/praniya-tech/stalwart-rqlite/actions/workflows/rqlite-ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/praniya-tech/stalwart-rqlite/rqlite-ci.yml?branch=main&style=flat-square" alt="continuous integration"></a>
  &nbsp;
  <a href="https://www.gnu.org/licenses/agpl-3.0"><img src="https://img.shields.io/badge/License-AGPL_v3-blue.svg?label=license&style=flat-square" alt="License: AGPL v3"></a>
</p>

**stalwart-rqlite** is a fork of the [Stalwart](https://stalw.art) mail and collaboration server. It adds [rqlite](https://rqlite.io), replicated SQLite on Raft, as a Stalwart **data store**. The goal is an on-premises Stalwart cluster that is easy to deploy, run and automate, without having to operate PostgreSQL or FoundationDB.

> [!IMPORTANT]
> This is an independent fork. It is **not** affiliated with, endorsed by or supported by Stalwart Labs. Please don't report problems with this fork to Stalwart's support portal or issue tracker; report them in this repository.

## What this fork adds

- **rqlite data store** (`"@type": "Rqlite"`)
  - Talks to a local `rqlited` over its HTTP API and fails over to the other nodes if it can't be reached.
  - Supports every write Stalwart needs: atomic batches, ID allocation, counters, merges and asserts. rqlite has no interactive transactions, so the store reads first and then commits through guarded transactions that are retried on conflict (optimistic concurrency control).
  - Configurable read consistency (`none`, `weak`, `linearizable`, `strong` or `auto`).
  - Blobs can also be stored in rqlite, but an external blob store such as S3, MinIO or Garage is recommended.
- **Leader-change notifier** for floating IPs and load balancers
  - Each node polls its own rqlite node and POSTs its role (leader or not leader) to an HTTP endpoint you provide. That endpoint is usually a small sidecar that moves a floating IP.
  - A role change is reported only after a configurable debounce, so brief blips are never sent. Failed notifications are retried, and the current role is re-sent periodically.
- **3-node test lab** in [`tests/rqlite-cluster`](../tests/rqlite-cluster): Docker Compose plus end-to-end tests covering cross-node mail, concurrent delivery, leader blips, network partitions, rqlited failure and floating-IP movement.

Everything else is upstream Stalwart. That includes JMAP, IMAP, POP3, SMTP, CalDAV, CardDAV, WebDAV and Exchange, the spam filter, encryption and the web admin. See the [upstream README](https://github.com/stalwartlabs/stalwart#readme) and the [Stalwart documentation](https://stalw.art/docs/install/get-started).

The full design, settings, notifier payload and Raft tuning guide are in [`docs/rqlite.md`](../docs/rqlite.md).

## Architecture

```
            ┌──────────── node A ────────────┐   ┌─── node B ───┐   ┌─── node C ───┐
 clients ─▶ │ floating IP ◀── sidecar ◀─POST─┐ │   │  ...         │   │  ...         │
            │                 Stalwart ──────┘ │   │  Stalwart    │   │  Stalwart    │
            │                   │ HTTP         │   │    │         │   │    │         │
            │                 rqlited ◀────────┼───┼─▶ rqlited ◀──┼───┼─▶ rqlited    │
            └──────────────────────────────────┘   └──────────────┘   └──────────────┘
                            Redis / Valkey: shared in-memory store + cluster pub/sub
```

A cluster needs:

| Component | Why |
|---|---|
| **rqlited** on every node (3 or 5 nodes) | The data store: accounts, mailboxes, indexes and settings. |
| **Redis or Valkey** | Stalwart only enables a cluster coordinator when the in-memory store is Redis (or Stalwart Keep). With Redis as the in-memory store, the `Default` coordinator reuses it, so no NATS or Kafka is needed. |
| **Blob store** (recommended) | S3, MinIO, Garage or a shared filesystem for message bodies and files. |
| **Sidecar** (optional) | Your HTTP endpoint that receives the leader notifications and moves a floating IP. |

## Get Started

There are no prebuilt binaries or images for this fork yet, so you build it from source.

### 1. Build

You need Rust (stable), plus `clang`, `libclang-dev` and `cmake` for RocksDB.

```sh
git clone https://github.com/praniya-tech/stalwart-rqlite.git
cd stalwart-rqlite
cargo build --release -p stalwart --features redis
# binary: target/release/stalwart
```

The default features already include `rqlite`. The `redis` feature is required for clustering.

If you'd rather not install a toolchain, you can build inside a container:

```sh
docker run --rm -v "$PWD":/src -w /src docker.io/library/rust:latest bash -c '
  apt-get update -qq && apt-get install -yq --no-install-recommends clang libclang-dev cmake >/dev/null &&
  cargo build --release -p stalwart --features redis'
```

### 2. Start rqlite on every node

Use rqlite 8 or later; the fork is tested with 10.10.2. For example, on node A (`10.0.0.1`), with nodes B and C on `10.0.0.2` and `10.0.0.3`:

```sh
rqlited -node-id A \
  -http-addr 0.0.0.0:4001 -http-adv-addr 10.0.0.1:4001 \
  -raft-addr 0.0.0.0:4002 -raft-adv-addr 10.0.0.1:4002 \
  -bootstrap-expect 3 -join 10.0.0.1:4002,10.0.0.2:4002,10.0.0.3:4002 \
  -raft-heartbeat-timeout 3s -raft-election-timeout 3s -raft-leader-lease-timeout 2500ms \
  /var/lib/rqlite
```

The last three flags let the cluster ride out network blips of up to about 2 seconds without changing leader. Failover takes about 10–13 seconds with them. See the trade-off table in [`docs/rqlite.md`](../docs/rqlite.md#debounce-vs-rqlite-raft-timeouts). Protect rqlite with authentication and TLS, or keep it on a private network.

### 3. Start Redis or Valkey

Run one instance that every node can reach, for example `valkey-server` on `10.0.0.5:6379`. Use Sentinel or a cluster if Redis itself must be highly available.

### 4. Bootstrap the first node

Start Stalwart on node A with a config path that doesn't exist yet. It comes up in **bootstrap mode** on port 8080:

```sh
STALWART_RECOVERY_ADMIN='admin:choose-a-long-password' \
STALWART_HOSTNAME=mail-a.example.com \
  ./stalwart --config /etc/stalwart/config.json
```

The web setup wizard has no rqlite form yet, so complete the bootstrap with a single JMAP call. It does four things:
- sets the rqlite data store and the Redis in-memory store,
- writes `/etc/stalwart/config.json`,
- creates the default domain,
- returns a permanent administrator account (`admin@<domain>`) and its password.

```sh
curl -s -u 'admin:choose-a-long-password' -H 'Content-Type: application/json' \
  http://10.0.0.1:8080/jmap -d '{
  "using": ["urn:ietf:params:jmap:core", "urn:stalwart:jmap"],
  "methodCalls": [["x:Bootstrap/set", {"update": {"singleton": {
    "defaultHostname": "mail-a.example.com",
    "defaultDomain": "example.com",
    "dataStore": {
      "@type": "Rqlite",
      "urls": {"http://127.0.0.1:4001": true, "http://10.0.0.1:4001": true,
               "http://10.0.0.2:4001": true, "http://10.0.0.3:4001": true},
      "readConsistency": "weak",
      "leaderNotifyUrl": "http://127.0.0.1:9000/leader",
      "leaderDebounce": 3000
    },
    "inMemoryStore": {"@type": "Redis", "url": "redis://10.0.0.5:6379"}
  }}}, "0"]]
}'
```

- Keep the `username` and `secret` from the response.
- Drop `leaderNotifyUrl` if you don't use a sidecar.
- You can choose a blob store here (`"blobStore"`) or later in the web admin.

Restart Stalwart on node A, still with the same `--config` path. Then switch on cluster coordination through Redis and restart once more:

```sh
curl -s -u 'admin:choose-a-long-password' -H 'Content-Type: application/json' \
  http://10.0.0.1:8080/jmap -d '{
  "using": ["urn:ietf:params:jmap:core", "urn:stalwart:jmap"],
  "methodCalls": [["x:Coordinator/set", {"update": {"singleton": {"@type": "Default"}}}, "0"]]
}'
```

### 5. Start the other nodes

Copy `/etc/stalwart/config.json` from node A to nodes B and C unchanged. It lists `127.0.0.1:4001` first, so every node talks to its own rqlited and its own sidecar. Then start Stalwart on each of them with its own `STALWART_HOSTNAME`. All nodes share the configuration stored in rqlite, so further changes are made once, through the web admin at `http://<node>:8080/admin` or the JMAP API.

Once you can log in as the permanent administrator, remove `STALWART_RECOVERY_ADMIN`.

### 6. Hook up the floating IP (optional)

Each node POSTs JSON like `{"event": "rqlite.leader", "isLeader": true, "nodeId": "A", "term": 7, "sequence": 12, ...}` to its `leaderNotifyUrl`. Your sidecar adds the floating IP when `isLeader` is true and removes it otherwise. There is a minimal Python sidecar in [`docs/rqlite.md`](../docs/rqlite.md#minimal-sidecar-python), and the one used by the tests is in [`tests/rqlite-cluster/sidecar`](../tests/rqlite-cluster/sidecar/sidecar.py).

### Try it locally first

The [test lab](../tests/rqlite-cluster/README.md) builds the fork and starts a complete 3-node cluster (rqlite, Valkey, sidecars and a floating IP) on one Docker host, then runs the end-to-end tests:

```sh
cd tests/rqlite-cluster
./cluster.sh build && ./cluster.sh up && ./cluster.sh test
./cluster.sh down
```

## Limitations

- **Admin UI:** the web admin has no rqlite form. Set up the rqlite data store through `config.json` or the JMAP API as shown above.
- **Backups:** Stalwart's built-in backup does not support rqlite. Use rqlite's own backups (`/db/backup`).
- **Writes:** every write goes through the rqlite leader. Heavily contended keys are retried under optimistic concurrency control.
- **Registry files:** the generated files under `crates/registry/src/schema/` were edited by hand. Regenerating them from upstream will drop the rqlite types.
- **Platforms:** only Linux has been tested so far. Windows and macOS are planned.

## Upstream, support and contributing

This fork follows upstream Stalwart releases. Stalwart Labs does not accept LLM-generated pull requests, issues or security reports; see [AGENTS.md](../AGENTS.md). Don't send changes from this fork upstream, and don't report fork-specific problems there. For problems with Stalwart itself that you can reproduce on an official release, use [support.stalw.art](https://support.stalw.art).

### CI and upstream sync

- [`rqlite-ci.yml`](workflows/rqlite-ci.yml) runs on every push to `main` and on pull requests. It runs the rqlite store tests against a real rqlite and builds `stalwart` with the `redis` feature. The build badge above shows its result.
- [`sync-upstream.yml`](workflows/sync-upstream.yml) merges upstream `main` into this fork's `main` every day and pushes it, which starts `rqlite-ci.yml`. On a merge conflict it fails without pushing; merge by hand. It works best with a `SYNC_TOKEN` secret (see the comment at the top of the file).
- The workflows inherited from upstream (`CI`, `CI macOS`, `CI retry`, `Scorecard supply-chain security`, `trivy`, `Redirect new discussions to the support portal`) are upstream's own automation: they build without rqlite, publish upstream's images and releases, or redirect users to Stalwart's support portal. They are disabled in this repository's Actions settings, which survives upstream merges.

## License

Like upstream Stalwart, this project is dual-licensed under the **GNU Affero General Public License v3.0** ([AGPL-3.0](../LICENSES/AGPL-3.0-only.txt)) and the **Stalwart Enterprise License 3.0** ([SELv3](https://stalw.art/legal/license)). Each file carries its license notice following the [REUSE guidelines](https://reuse.software/), and the full license texts are in [LICENSES](../LICENSES/). Enterprise features compiled into this build still require a valid Stalwart Enterprise license to use.

Stalwart is Copyright (C) 2020, Stalwart Labs LLC. This fork is not an official Stalwart product.
