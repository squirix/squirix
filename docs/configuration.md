# Configuration

See [dynamic cluster setup](dynamic-cluster.md) for the explicit genesis and join settings used with fresh persistent volumes.

Squirix validates node configuration before serving traffic. See [Validation failures](#validation-failures) for
examples of configuration errors that stop startup.

## File discovery

Squirix discovers `appsettings.json` when starting a node or connecting the SDK with file-based configuration.

Search order:

- Current working directory
- `AppContext.BaseDirectory`

In Docker, mount settings read-only (for example `docker/node-a/appsettings.json` → `/app/appsettings.json`).
See [containerization.md](containerization.md) for dev and release image layouts.

The standalone CLI and `SquirixServer.StartAsync()` load `Squirix:Cluster` through `Configurator`.
The host also loads `Squirix:Resp` and `Squirix:PrometheusMetrics` from the selected settings file.
An explicit `--settings custom.json` selects the server settings from that file, including RESP, eviction,
memory pressure, and snapshots.
Keep all sections in `appsettings.json` in the working directory to apply them together.
When upgrading an existing deployment, rename `Squirix.settings.json` to `appsettings.json` or move its `Squirix` object
into your existing `appsettings.json`. Update Docker mounts and CLI arguments that name the old file.
`appsettings.{Environment}.json` overrides logging settings. Node and SDK settings come from the selected base JSON file.
`validate-config --settings custom.json --strict` validates optional sections in the named file.

Relative settings and data paths are resolved against the process working directory, not the settings file directory.
Use paths without `.` or `..` segments, for example `config/node.json` and `data`; paths such as `./data` are rejected.
CLI listen, persistence, data-directory, replication, and metrics flags apply after loading settings.
For an embedded node, pass a `SquirixServerOptions` instance to `SquirixServer.StartAsync`. To start from a
named settings file, first load it with `Configurator.LoadAsync`, then apply any overrides to those options.

## Standalone CLI overrides

Both `run` and `doctor` accept the following flags. Explicit values override the loaded settings.
Omitting a flag keeps the configured value, or the default if the setting is absent.

| CLI flag | Configuration key | Accepted values | Default |
| --- | --- | --- | --- |
| `--resp-port PORT` | `Squirix:Resp:Port` | TCP port 0–65535. Zero requests an available port. | 6379 |
| `--expiration-sweep-interval-ms MS` | `Squirix:Cluster:ExpirationSweepIntervalMilliseconds` | Positive whole milliseconds, or -1 to disable background cleanup. | -1 |
| `--journal-group-commit-max-wait-ms MS` | `Squirix:Cluster:Journal:GroupCommitMaxWait` | 0–100 whole milliseconds. Zero adds no batching delay. JSON uses a TimeSpan. | 2 ms |

## Background TTL cleanup

`Squirix:Cluster:ExpirationSweepIntervalMilliseconds` controls background removal of expired keys.
The default is `-1` (disabled). A positive integer enables a pass at that interval in milliseconds.
For example, `"ExpirationSweepIntervalMilliseconds": 250` schedules four passes per second.
Embedded hosts can set the same property on `SquirixServerOptions`. Restart the node to apply a change.

Reads still enforce expiration when the worker is disabled. Expired keys that nobody accesses can continue to
occupy memory and count toward capacity. With cleanup enabled, a local node removes due entries from its deadline
index. In a replicated group the leader commits expiration tombstones. The interval controls how often a pass starts.

## Server logging

By default, the server writes `Warning`, `Error`, and `Critical` messages to the console.
To change the default threshold, set `Logging:LogLevel:Default` in `appsettings.json` in the server working directory.
For example, set it to `Information` to also log informational messages.

## Remote client (`SquirixClientOptions`)

Add client endpoints to the consuming application's `appsettings.json`:

```json
{
  "Squirix": {
    "Client": {
      "Endpoints": ["https://cache-a.example.internal:5001", "https://cache-b.example.internal:5001"]
    }
  }
}
```

```csharp
await using var client = await SquirixClient.ConnectAsync();
```

The SDK reads this file when connecting. Keep it in the working directory or copy it to the application output.
Use `ConnectFromSettingsAsync` to add a bearer token provider or serializer to the file-based configuration.
To supply all connection settings in code, use the URI or options callback overload of `SquirixClient.ConnectAsync`.

| Member                   | Purpose                                                                                                                                              |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Endpoints`              | Bootstrap server URLs (HA front door, not shards). See [bootstrap client failover](bootstrap-client-failover.md).                                    |
| `BearerTokenProvider`    | Supplies a JWT when a new physical cache connection authenticates; reconnect and renewal can invoke it again.                                        |
| `Serializer`             | Per-session `ISquirixSerializer`; null uses default JSON for that client. See [serialization](serialization.md).                                     |
| `JsonSerializerContexts` | Source-generated metadata for application value types used by the default serializer. See [Serialization](serialization.md#application-value-types). |

To use a local .NET development certificate, create or trust it with
`dotnet dev-certs https --trust`.

Example (requires a JWT in `SQUIRIX_CLIENT_JWT`, for example `export SQUIRIX_CLIENT_JWT=...` /
`set SQUIRIX_CLIENT_JWT=...`):

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
var cancellationToken = timeout.Token;

await using var client = await SquirixClient.ConnectAsync(
    options =>
    {
        options.Endpoints.Add(new Uri("https://cache-a.example.internal:5001"));
        options.Endpoints.Add(new Uri("https://cache-b.example.internal:5002"));
        options.BearerTokenProvider = static _ =>
        {
            var token = Environment.GetEnvironmentVariable("SQUIRIX_CLIENT_JWT");
            if (string.IsNullOrWhiteSpace(token))
                throw new InvalidOperationException("SQUIRIX_CLIENT_JWT is not set.");

            return new ValueTask<string>(token);
        };
    },
    cancellationToken);
```

Client authentication uses `BearerTokenProvider` once per new physical connection when the server requires JWT authentication.
RPCs then use the connection identity without bearer metadata. See [cache connection authentication](security/connection-authentication.md)
for credential refresh, transport compatibility and migration from per-RPC authentication.

<!-- markdownlint-disable-next-line MD033 -->
<a id="memory-pressure-squirixsettingsjson"></a>

## Memory pressure (`appsettings.json`)

Cache memory accounting is disabled by default. Enable it with `squirix-server run --memory-accounting` or
set `SquirixServerOptions.MemoryAccountingEnabled` before starting an embedded node. An explicit host option takes
precedence over `SQUIRIX_MEMORY_PRESSURE_ACCOUNTING_ENABLED`, which overrides `memoryAccountingEnabled` in the
`Squirix:MemoryPressure` section in the selected settings file. Restart the node to apply the setting. Enable accounting on each node
that should participate in memory pressure admission. The `--metrics` flag controls metrics collection independently.
Use `squirix-server doctor --settings PATH --cache-eviction memory` to check the same file and eviction settings as
`run`. Include `--memory-accounting` in both commands when enabling accounting from the command line.

With accounting enabled, the node may reject **growing** writes under critical estimated memory usage before
durable journal append. Cache calls return **`ResourceExhausted`** with pressure details. The binary transport
applies its payload and concurrent extended-request buffer limits in both modes.

| Field                              | Type  | Default                        | Validation                                                                                          |
| ---------------------------------- | ----- | ------------------------------ | --------------------------------------------------------------------------------------------------- |
| `memoryAccountingEnabled`          | bool  | `false`                        | JSON boolean                                                                                        |
| `MaxEstimatedCacheBytes`           | long? | `80%` of available process RAM | unset uses the RAM default; when set must be `> 0` and `<= 80%` of available process RAM at startup |
| `HighPressureThresholdPercent`     | int   | `80`                           | `(0, 100]`                                                                                          |
| `CriticalPressureThresholdPercent` | int   | `95`                           | `(0, 100]`, must be `>` `HighPressureThresholdPercent`                                              |

Available process RAM is read from `GC.GetGCMemoryInfo().TotalAvailableMemoryBytes` at startup (in containers this is
usually the pod memory limit). Legacy JSON fields such as `enabled` and `rejectWritesOnCriticalPressure` are ignored.

The pressure percentages are relative to `MaxEstimatedCacheBytes`, not to process RAM. With the defaults, high pressure
starts at 64% of available process RAM (`80%` of the `80%` budget), and critical pressure at 76% (`95%` of that budget).
Admission also checks the estimated size after a growing write: it may reject a write that would reach critical pressure
even when current usage is below the threshold. With key-count eviction, admission checks the incoming entry before the
cache removes the eviction victim. An insertion can therefore be refused even if the two entries have the same size.
The budget applies to estimated cache entries. Process memory also includes the runtime and other server components.

The estimated bytes and the entry count cover every entry the node holds: the groups it leads, the copies it holds as a
follower, and the entries recovered at start. `MaxEstimatedCacheBytes` bounds all of it, so a node that holds several
copies admits less led data for the same value; raise it for the replication factor. Only client writes for led groups are
refused, and only when they grow memory. A follower always applies a committed entry, and recovery always inserts, even
past the limit; removes and writes that shrink an entry always pass.

A node at critical pressure also reports it to the leaders of the groups it follows, which refuse growing writes for those
groups while the report is less than an election timeout old, because every copy of a group holds the same entries.
With metrics collection enabled, these `ResourceExhausted` responses count under `squirix_memory_rejections_total` with
`reason="replica_pressure"`; see [operational-runbook.md](operational-runbook.md#memory-pressure).

The estimate of an entry includes the cache's own bookkeeping for it, the index of expiration deadlines too: an entry with
an expiration counts about 64 bytes more than the same entry without one.

Example fragment:

```json
{
    "Squirix": {
        "MemoryPressure": {
            "memoryAccountingEnabled": true,
            "maxEstimatedCacheBytes": 1073741824,
            "highPressureThresholdPercent": 80,
            "criticalPressureThresholdPercent": 95
        }
    }
}
```

## Cluster settings

`Squirix:Cluster` is loaded by `Configurator` (`TryLoadFromFileAsync`, `LoadFromFileAsync`) for the
standalone host and `SquirixServer.StartAsync()`.

| Field                      | Type     | Default                                | Validation                                                                                                                                                                            |
| -------------------------- | -------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NodeId`                   | string   | loader fallback                        | Required, non-empty, maximum 128 characters; with `ReplicaCount` above 1 also at most 125 UTF-8 bytes (it names a replica group directory)                                            |
| `ClusterId`                | string   | loader fallback                        | Required, non-empty, maximum 128 characters                                                                                                                                           |
| `Uri`                      | URI      | loader fallback                        | Absolute `tcp` (with port) or `https` origin URI (max 2048); rejects `http://`; no credentials, path, query, or fragment                                                              |
| `VirtualNodes`             | int      | `128`                                  | `> 0` and `<= 16384`                                                                                                                                                                  |
| `ReplicaCount`             | int      | `1`                                    | `1..5`, at most the peer count; RF>1 needs persistence, cluster mTLS, and `ReplicationEnabled`; see the [topology stamp](#activated-topology-stamp-topologystamp)                     |
| `ConfigurationGeneration`  | ulong    | `1`                                    | `> 0`; recorded in the [activated topology stamp](#activated-topology-stamp-topologystamp) on the first RF>1 start                                                                    |
| `ForwardConnectTimeout`    | TimeSpan | `00:00:00.500`                         | `>= 00:00:00.010` and `<= 00:00:00.500`, half of the leader refusal margin; see [forward connect timeout](#forward-connect-timeout-forwardconnecttimeout)                             |
| `AutomaticFailoverEnabled` | bool     | `false`                                | Elects a new group leader when the leader goes silent; requires `ReplicaCount` of at least 3 and `QuorumReadsEnabled`; see [automatic failover](#automatic-failover-and-quorum-reads) |
| `QuorumReadsEnabled`       | bool     | `false`                                | Confirms each read with a majority of its replica group; requires `AutomaticFailoverEnabled`; see [automatic failover](#automatic-failover-and-quorum-reads)                          |
| `Peers`                    | array    | runtime local-peer fallback when empty | When non-empty: must include local `NodeId`; peer ids and URIs must be unique; local peer `Uri` must match `Uri`; maximum 1024 peers                                                  |
| `Peers[].NodeId`           | string   | none                                   | Required, non-empty, maximum 128 characters; with `ReplicaCount` above 1 also at most 125 UTF-8 bytes (it names a replica group directory)                                            |
| `Peers[].Uri`              | URI      | none                                   | Same validation as `Uri`                                                                                                                                                              |
| `Backpressure`             | object   | see below                              | Optional; keys and validation are listed in [Backpressure](#backpressure)                                                                                                             |
| `Journal`                  | object   | see below                              | Optional; keys and validation are listed in [Journal](#journal)                                                                                                                       |

CLI validation:

- `squirix-server validate-config --settings PATH` validates `Squirix:Cluster` only.
- `squirix-server validate-config --settings PATH --strict` also validates optional `MemoryPressure`, `Snapshot`, and
  `PrometheusMetrics` sections when they are present. Host startup also resolves `MaxEstimatedCacheBytes` for binary
  transport buffer limits even with accounting disabled. The limit defaults to 80% of available process RAM.

Example:

```json
{
    "Squirix": {
        "Cluster": {
            "ClusterId": "dev-cluster",
            "NodeId": "node-a",
            "Uri": "https://localhost:5001",
            "VirtualNodes": 128,
            "Peers": [
                { "NodeId": "node-a", "Uri": "https://localhost:5001" },
                { "NodeId": "node-b", "Uri": "https://localhost:5002" }
            ]
        }
    }
}
```

For local standalone hosts, `tcp://localhost:5001` is the default public listen URL. Use `--tls` or an explicit `https://` origin to enable TLS.
In Docker Compose and other container
networks, set `Uri` and the local peer entry to the **service hostname** reachable by other nodes (for example
`https://squirix-node-a:5000`), not `https://0.0.0.0:5000`. The local peer `Uri` must exactly match `Cluster.Uri`.

When exposing a container to host client apps: map the primary HTTPS listener (for example host **5001** → container **5000**)
for binary cache clients. Publish the management port separately for health and metrics. See [containerization.md](containerization.md).

## Hosting options (`SquirixServerOptions`)

Pass these options to `SquirixServer.StartAsync(options)`, or use the `Squirix:Cluster`
section in settings (mapped into the same options model).

| Field                      | Type     | Default                  | Validation                                                                                                                                                                            |
| -------------------------- | -------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ClusterId`                | string   | `cluster`                | Non-empty; validated with topology                                                                                                                                                    |
| `NodeId`                   | string   | `node`                   | Non-empty; validated with topology                                                                                                                                                    |
| `Uri`                      | `Uri`    | `tcp://localhost:5001`   | Absolute TCP or HTTPS URI                                                                                                                                                             |
| `Peers`                    | peers    | empty (local added)      | `SquirixServerPeerOptions` `NodeId` / `Uri` topology rules                                                                                                                            |
| `VirtualNodes`             | int      | `128`                    | `1..16384`                                                                                                                                                                            |
| `ReplicaCount`             | int      | `1`                      | `1..5`, at most the peer count; RF>1 needs persistence, cluster mTLS, and `ReplicationEnabled`; see the [topology stamp](#activated-topology-stamp-topologystamp)                     |
| `ConfigurationGeneration`  | ulong    | `1`                      | `> 0`; recorded in the [activated topology stamp](#activated-topology-stamp-topologystamp) on the first RF>1 start                                                                    |
| `ForwardConnectTimeout`    | TimeSpan | `00:00:00.500`           | `>= 00:00:00.010` and `<= 00:00:00.500`, half of the leader refusal margin; see [forward connect timeout](#forward-connect-timeout-forwardconnecttimeout)                             |
| `AutomaticFailoverEnabled` | bool     | `false`                  | Elects a new group leader when the leader goes silent; requires `ReplicaCount` of at least 3 and `QuorumReadsEnabled`; see [automatic failover](#automatic-failover-and-quorum-reads) |
| `QuorumReadsEnabled`       | bool     | `false`                  | Confirms each read with a majority of its replica group; requires `AutomaticFailoverEnabled`; see [automatic failover](#automatic-failover-and-quorum-reads)                          |
| `Backpressure`             | options  | see below                | `SquirixServerBackpressureOptions`; see [Backpressure](#backpressure)                                                                                                                 |
| `Journal`                  | options  | see below                | `SquirixServerJournalOptions`; see [Journal](#journal)                                                                                                                                |
| `PersistenceEnabled`       | bool     | `false`                  | Any boolean                                                                                                                                                                           |
| `ReplicationEnabled`       | bool     | `false`                  | Opt-in for RF>1 replication; RF>1 without it refuses startup                                                                                                                          |
| `WaitForRecovery`          | bool     | `true`                   | Any boolean; applies when persistence is enabled                                                                                                                                      |
| `DataDirectory`            | string?  | `null`                   | Optional path when persistence is enabled; requires `UsePersistence()`                                                                                                                |

Call `options.UsePersistence()` (or `options.UsePersistence("data")`) to enable journal/snapshot persistence. The standalone
host accepts `--persist`; `--data-dir` requires `--persist`.

`ReplicaCount`, `ConfigurationGeneration`, `AutomaticFailoverEnabled`, and `QuorumReadsEnabled` have no CLI flag; the
standalone host reads them from `Squirix:Cluster:ReplicaCount`, `Squirix:Cluster:ConfigurationGeneration`,
`Squirix:Cluster:AutomaticFailoverEnabled`, and `Squirix:Cluster:QuorumReadsEnabled`. The first RF>1 start records
the replica count and the generation in the [activated topology stamp](#activated-topology-stamp-topologystamp), and
the two switches through its topology fingerprint; later RF>1 starts with a different value are refused.

Example:

```csharp
var options = new SquirixServerOptions
{
    NodeId = "node-a",
    Uri = new Uri("https://localhost:5001"),
};
options.UsePersistence("data");
await using var server = await SquirixServer.StartAsync(options);
```

### Replication opt-in (`ReplicationEnabled`)

RF>1 replication activates only when explicitly opted in. `ReplicationEnabled` defaults to `false`: starting
with `ReplicaCount` greater than one and without the opt-in fails fast naming the switch. For RF>1 the opt-in
error is reported only after the persistence and mTLS prerequisite checks. RF=1 nodes run
with or without it. The standalone host accepts `--enable-replication`; the settings key is
`Squirix:Cluster:ReplicationEnabled`.

### Automatic failover and quorum reads

`AutomaticFailoverEnabled` and `QuorumReadsEnabled` default to `false`. With both off, the owner of each key leads its
replica group for the lifetime of the topology and serves reads from its local state; while the owner is down, writes
to its group fail.

With both on, the members of each replica group elect a new leader when the current leader goes silent, and a read of
a replicated key is confirmed by a majority of its replica group before it is served, so it observes every write
committed before it. A node that cannot reach a majority of a group refuses current reads and writes for that group.

Validation refuses every other combination in `SquirixServerOptions.Validate()`, settings loading, `validate-config`,
and at host startup:

- `AutomaticFailoverEnabled` requires `QuorumReadsEnabled`, and `QuorumReadsEnabled` requires
  `AutomaticFailoverEnabled`: set both or neither.
- `AutomaticFailoverEnabled` requires `ReplicaCount` of at least 3: groups of one or two replicas never elect a leader.
  RF>1 already requires persistence, cluster mTLS, and `ReplicationEnabled`.

Every node of a cluster must use the same values. Both switches are inputs of the topology fingerprint: a node
configured differently refuses replication with its peers, and the
[activated topology stamp](#activated-topology-stamp-topologystamp) refuses a start that changes them on an existing
data directory. Turn them on when the cluster is created, on empty data directories. There is no CLI flag; the
settings keys are `Squirix:Cluster:AutomaticFailoverEnabled` and `Squirix:Cluster:QuorumReadsEnabled`. A fragment
of the cluster section (identity and peers omitted):

```json
{
    "Squirix": {
        "Cluster": {
            "ReplicaCount": 3,
            "ReplicationEnabled": true,
            "PersistenceEnabled": true,
            "AutomaticFailoverEnabled": true,
            "QuorumReadsEnabled": true
        }
    }
}
```

A member stops routing to a leader it has not heard from for one election timeout and waits for the next one; a follower
without a live leader answers `Unavailable` (no leader) instead of a stale-owner hint that names the silent leader.

### Forward connect timeout (`ForwardConnectTimeout`)

`ForwardConnectTimeout` bounds how long a client call this node forwards to another cluster node waits for a new
connection to that node to be established, before any TLS handshake. The default is 500 milliseconds; the settings key is
`Squirix:Cluster:ForwardConnectTimeout` (for example `"00:00:00.500"`). It must be at least 10 milliseconds and at most
500 milliseconds, so the default is also the maximum and the setting can only be lowered. A wait for a leader ends 1 second
before the call deadline, so a forward started after it can have only that much time left; half of it goes to the dial and
the rest to the wait for the admission gate and to the refusal reaching the caller. A node whose host is down or drops
connection attempts then fails the connect before the forward's deadline. A first forward with less deadline left than the
connect timeout, or a host that accepts TCP but hangs in the TLS handshake, can still end as a deadline. A connect that fails sends nothing to the peer, so the forward fails as unavailable
with the detail `owner_unreachable` instead of an ambiguous timeout. After a connect timed out, further forwards to the
same node fail the same way at once for one more bound, instead of each waiting for it in turn.

- Name resolution and the attempts on every resolved address count against the bound, so a slow resolver or a peer name
  with several addresses uses it up sooner.
- The dial timeout covers new connections. Existing peer calls use the forwarded operation deadline.
  An in-flight call that loses its response after sending can have an ambiguous outcome.

### Activated topology stamp (`topology.stamp`)

The first start of an RF>1 node with persistence enabled writes `topology.stamp` into the data directory. The stamp
records the activated topology:

- `ConfigurationGeneration`;
- `ReplicaCount`;
- the topology fingerprint, a SHA-256 digest over the cluster id, replica count, virtual nodes, configuration
  generation, the peer set (each peer's node id, client URI, and internode URI), the minimum cluster package version,
  the `AutomaticFailoverEnabled` and `QuorumReadsEnabled` switches, and the replication policy constants of the build.

Only RF>1 activation writes the stamp, and nodes without persistence never read it. Nothing rewrites the stamp after
the first RF>1 start: every later RF>1 start compares the configured topology with it and refuses startup on any
difference. An RF=1 start with persistence refuses any data directory that carries a stamp, because an RF=1 node would
ignore the replica group logs in it.

Changing the activated topology of an existing data directory is not supported in this release. That covers a new
`ConfigurationGeneration` or `ReplicaCount`, a changed peer set, cluster id, or virtual node count, a change to
`AutomaticFailoverEnabled` or `QuorumReadsEnabled`, and an upgrade to a
release whose minimum cluster package version or replication policy constants differ. Moving existing RF=1 data to
RF>1, or starting an RF>1 data directory as RF=1, is not supported either.

Startup errors:

- `Data directory holds durable cache journal state but no activated topology stamp, so it was last used by an RF=1
  node; moving existing RF=1 data to RF>1 is not supported in this release. Start the RF>1 node on an empty data
  directory, or migrate the data at the application level.` An RF>1 start found cache journal segments but no stamp.
  Point the RF>1 node at an empty data directory and reload the data through the client API, or keep running the
  directory as RF=1.
- `Configured topology does not match the activated topology stamp in the data directory: {changes}. Changing the
  activated topology of an existing data directory is not supported in this release; start the node with the
  configuration and package version the directory was activated with, or on an empty data directory.` `{changes}`
  names each changed field with its stamped and configured values: `generation changed (stamped 1, configured 2)`,
  `replica count changed (stamped 2, configured 3)`, or, when both of those match, `topology fingerprint changed
  (stamped {hex}, configured {hex})` followed by the inputs that can cause it. Restore the settings and package version
  the directory was activated with, or start the node on an empty data directory.
- `Data directory was activated for replica count {n} (generation {g}); starting it as RF=1 is not supported in this
  release. Start the node with the replica count the directory was activated with, or on an empty data directory.` An
  RF=1 start found a stamp, so the directory was activated as RF>1 and holds replica group logs. Restore the replica
  count the directory was activated with, or start the RF=1 node on an empty data directory.
- `Data directory '{dir}' is in use by another node (another process or another host in this process): its lock file
  'node.lock' is held. Stop the other node or give this node its own data directory.` Another node holds the data
  directory. Stop it, or point this node at its own directory.
- `Replica group '{group}' log was written for a different topology (stored fingerprint {hex} generation {g},
  configured fingerprint {hex} generation {g}); applying it could write keys this node no longer owns. Run
  'squirix-server doctor' to inspect the data directory.` The stamp matched, but a group log records another topology,
  for example a group directory copied from another node. Run `squirix-server doctor`, then start the node on an empty
  data directory.

`squirix-server doctor` reports the stamp next to the configured topology, a stamp under an RF=1 configuration, and
RF=1 journal state under an RF>1 configuration, without starting the node; it exits with code 1 when it reports a mismatch. Without `--data-dir` or
`DataDirectory`, it checks the default data directory the node would use. See
[operational-runbook.md](operational-runbook.md#activated-topology-stamp).

### Recovery startup (`WaitForRecovery`)

When persistence is enabled and `WaitForRecovery` is `true` (default), the node blocks serving until hosted journal
replay completes.

When `WaitForRecovery` is `false`, replay runs in the background:

- journal mutations wait on the startup gate (unchanged).
- Cache reads wait on the same gate until replay completes.
- `/health/ready` stays **Unhealthy** until the gate opens (`journal_recovery` check).
- `/health/ready` also reports **Unhealthy** for fatal durability maintenance failures (`journal_maintenance`),
  including a journal pipeline latched as failed (for example a failed fsync; the node cannot commit until restart
  and the check description names the failure), or fatal snapshot trigger failure.
  A snapshot that fails with a failure that can pass (for example a full disk) does not stop the node: it is retried with
  backoff and `/health/ready` reports **Degraded** until one succeeds.
- `/health/ready` reports **Degraded** (HTTP `200`, body `Degraded`) while one journal write or flush has been in
  progress for at least `JournalStallDegradedThreshold`, and returns to **Healthy** once it completes. See
  [diagnostics.md](diagnostics.md).
- `/health/live` remains available for process liveness.

Use non-blocking recovery only when load balancers honor `/health/ready` and callers tolerate delayed read availability
during startup.

## Node settings file (`appsettings.json`)

The following optional settings are available at startup.

| Section | Loaded from `appsettings.json`? | Notes |
| --- | --- | --- |
| `CacheEviction` | Yes | Disabled by default. See [Cache eviction](#cache-eviction) for key-count and memory modes. |
| `MemoryPressure` | Yes | Configures optional cache memory accounting and pressure limits |
| `Snapshot` | Yes | Merged when present |
| `PrometheusMetrics` | Yes | Enables HTTP export when metrics collection is on. Disabled by default |
| Persistence knobs (`PersistenceOptions`) | No | Host defaults when `--persist` / `UsePersistence()`; not a JSON section today |
| Backpressure | Yes, as `Squirix:Cluster:Backpressure` | A property of `SquirixServerOptions`, see [Backpressure](#backpressure) |
| Journal group commit | Yes, as `Squirix:Cluster:Journal` | A property of `SquirixServerOptions`, see [Journal](#journal) |
| Journal metrics exporter interval | No | Fixed at 5 seconds |

`squirix-server validate-config --settings appsettings.json --strict` validates optional `MemoryPressure`, `Snapshot`, and `PrometheusMetrics`
sections together with cluster settings. Validation checks `CacheEviction` in both standard and strict mode.

### Persistence (host defaults)

When persistence is enabled (`UsePersistence()` / `--persist`), the node uses internal `PersistenceOptions` defaults.
There is **no** `Squirix:Persistence` JSON merge in public hosting — putting a Persistence object in
`appsettings.json` has no effect. Data directory comes from `SquirixServerOptions.DataDirectory` / `--data-dir`
(otherwise the host resolves a per-node default under local app data).

| Field                         | Type   | Default in node host                                       | Validation                                                                                                                                 |
| ----------------------------- | ------ | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `DataDir`                     | string | `%LocalAppData%/squirix/<cluster>/<node>` or temp fallback | Required, non-empty when persistence is enabled                                                                                            |
| `JournalMaxSegmentMb`         | int    | `514` without replication, `64` with replication           | At least `514` without replication or `34` with replication, to fit the largest journal frame                                              |
| Journal group commit wait     | span   | `2 ms`                                                     | Set through `SquirixServerOptions.Journal`, see [Journal](#journal)                                                                        |
| Journal group commit batch    | int    | `32`                                                       | Set through `SquirixServerOptions.Journal`, see [Journal](#journal)                                                                        |
| `JournalMaxSegmentCount`      | int    | `32`                                                       | `> 0` (Pipelined journal segment count cap)                                                                                                |
| `JournalMaxTotalBytesMb`      | int    | `2048`                                                     | At least `514` without replication or `34` with replication, to fit one full journal frame                                                 |
| `ReplicaLogCompactionMb`      | int    | `64`                                                       | `> 0` (RF>1: group log size of each served replica group that triggers its compaction)                                                     |
| `ReplicaLogCompactionEntries` | int    | `100000`                                                   | `> 0` (RF>1: entries in each served replica group log that trigger its compaction)                                                         |
| `ReplicaLogRetentionMaxMb`    | int    | `1024`                                                     | `>= ReplicaLogCompactionMb` (RF>1: group log size of a led group past which followers not ready or behind stop holding it)                 |

Additional host defaults (also not merged from `appsettings.json`):

- `JournalWriteBatch` — `16777216` (16 MiB); `> 0`; cap of the journal write-coalescing buffer, which starts small and grows on demand up to this cap (larger frames bypass coalescing)
- `RetentionCleanupDegradedWrites` — `3`; `> 0`; consecutive retention-cleanup write failures before degraded readiness
- `RetentionCleanupDegradedWindowFailures` — `5`; `> 0`; failures inside the sliding window before degraded readiness
- `RetentionCleanupDegradedWindowMinutes` — `15`; `> 0`; sliding window used with `RetentionCleanupDegradedWindowFailures`
- `JournalStallDegradedThreshold` — `5` seconds; `> 0`; how long one journal write or flush may stay in progress before
  `journal_maintenance` reports readiness **Degraded**

`JournalMaxTotalBytesMb` soft high-water for `/health/ready/details` is fixed at 80% of this limit. Durable writes
that would exceed the hard cap are rejected with `JOURNAL_DISK_QUOTA` (`ResourceExhausted`). Quota pressure alone does
not change readiness. See [Journal disk quota](operational-runbook.md#journal-disk-quota) for operator guidance.

At the same high-water mark (80% of `JournalMaxTotalBytesMb`, or of `JournalMaxSegmentCount`) the node takes a snapshot, whatever
the snapshot triggers say, and pauses an incoming state transfer. Keep `JournalMaxSegmentMb` plus the largest journal frame
below that mark. Use a frame allowance of 514 MiB without replication or 34 MiB with replication. The node warns at startup when it does not fit.

Journal group commit is configured through the [Journal](#journal) section. See [journal group commit](journal-group-commit.md) for how it works.

### Cache eviction

Omitting `Squirix:CacheEviction` disables eviction. The same default applies to an explicit
`{"mode":"disabled"}`. To enable eviction, add one of these objects under `Squirix` and restart the node.

| CacheEviction object | Behavior |
| --- | --- |
| `{"mode":"keyCount","maxKeys":10000}` | Keeps up to 10,000 entries per named cache per original replication group. The limit must be a positive 32-bit integer. |
| `{"mode":"memory"}` | Starts reclaiming entries when estimated cache memory on the node reaches its high pressure threshold (80% by default). Requires memory accounting. |

The standalone host accepts the same modes without a settings file:

```sh
squirix-server run --cache-eviction keyCount --max-keys 10000
squirix-server run --cache-eviction memory --memory-accounting
squirix-server run --cache-eviction disabled
```

The eviction flags also apply to `doctor`. Command-line values override file settings for this process.
With an existing `keyCount` configuration, `--max-keys` alone changes the limit.
With no file and no eviction flags, eviction is disabled.

Key-count eviction works independently of memory accounting. The server rejects memory eviction at startup if accounting
is disabled. Memory eviction runs in the background while admission can still reject writes at critical pressure.
In a replicated cluster, a node evicts from groups it leads and followers apply the committed removals.
Use the same mode and key limit on all nodes so that a leadership change preserves the policy.
Upgrade every replica to a version supporting capacity eviction before enabling `keyCount`; older servers cannot read its compound eviction records.
For persistent single-copy caches, the journal stores the put and its eviction in one frame. Use a server version that
supports those [journal frames](journal-binary-format.md) when reopening the data directory.

### Snapshot

Optional `Squirix:Snapshot` object merged when present. `TriggerOptions` has no `Enabled` flag — snapshot triggering
uses the fields below (omit the section to keep host defaults).

| Field                        | Type            | Default in node host | Validation     |
| ---------------------------- | --------------- | -------------------- | -------------- |
| `SnapshotInterval`           | TimeSpan string | `00:05:00`           | `> 0`          |
| `SnapshotEveryNOps`          | long            | `250000`             | `>= 0`         |
| `SnapshotEveryNBytes`        | long            | `134217728`          | `>= 0`         |
| `MinGapBetweenSnapshots`     | TimeSpan string | `00:01:00`           | `>= 0`         |
| `JournalGrowthThrottleBytes` | long            | `0`                  | `>= 0`         |
| `LatencySloMilliseconds`     | double          | `0`                  | finite, `>= 0` |
| `LatencyThrottleDuration`    | TimeSpan string | `00:00:10`           | `>= 0`         |

A retriable snapshot failure, such as a file-access error, is logged at `Error` and retried with exponential backoff
capped at 60 seconds. Consecutive failures appear in `squirix_snapshot_consecutive_failures{node}` and make readiness
**Degraded**. A successful snapshot clears that state; a skipped attempt does not.

An error outside the retriable set, or a snapshot failure while the journal pipeline is latched as failed, stops the
snapshot service and makes readiness **Unhealthy**. The host process can remain running, so liveness alone does not show
that snapshots are working; investigate the logged cause before restarting. While snapshots cannot complete, retention
cannot advance and the journal can reach its quota, refusing durable writes with `JOURNAL_DISK_QUOTA`. See
[snapshot failure handling](operational-runbook.md#snapshot-artifacts-and-memory-pressure).

### Journal

Journal group commit is configured through `SquirixServerOptions.Journal` (`SquirixServerJournalOptions`) or the
`Squirix:Cluster:Journal` settings object; every key is optional and keeps the default listed below. Group commit lets
concurrent RF=1 durable mutations share a node journal flush. A durability wait can add up to `GroupCommitMaxWait`
before the flush starts; the flush itself takes additional time.
Persistent nodes always use group commit for the local journal. Omitting the wait selects a 2 ms window.
With an explicit zero, the journal flushes already waiting writes together as soon as it can. Changes apply on the next host start.

```json
{
    "Squirix": {
        "Cluster": {
            "PersistenceEnabled": true,
            "Journal": {
                "GroupCommitMaxWait": "00:00:00.002",
                "GroupCommitMaxBatch": 64
            }
        }
    }
}
```

| Field                 | Type     | Default        | Validation                                                |
| --------------------- | -------- | -------------- | --------------------------------------------------------- |
| `GroupCommitMaxWait`  | TimeSpan | `00:00:00.002` | `0..100` whole milliseconds. Zero adds no batching delay. |
| `GroupCommitMaxBatch` | int      | `32`           | `1..4096`; reaching the batch threshold triggers a flush  |

`TimeSpan` values are strings in `[d.]hh:mm:ss[.fffffff]` form; a number is rejected and the error names the field.
A bare `"5"` is read as five days and rejected by the range check. With RF>1, this setting affects the node cache journal,
not the replica group log. Replicated applies skip the per-write cache journal durability wait; background log maintenance
waits for that journal before advancing its persisted applied index. See
[group commit scope](journal-group-commit.md#scope-and-failure-behaviour).

Unknown keys in the `Journal` object fail loading, and `Journal` must not be `null`. Invalid values fail host startup,
`validate-config`, and settings loading. For example, an invalid wait reports:
`Journal GroupCommitMaxWait must be zero or between 1 and 100 whole milliseconds (for example "00:00:00.005").`

### Backpressure

Backpressure is configured through `SquirixServerOptions.Backpressure` (`SquirixServerBackpressureOptions`) or the
`Squirix:Cluster:Backpressure` settings object; every key is optional and keeps the default listed below. Limits apply
before logical reads and writes under load. Cache transport adapters still enforce transport-level limits (auth, payload
size, deadlines, cancellation). Memory pressure is a separate policy. Node-wide admission control is always on and
cannot be switched off from public options.

```json
{
    "Squirix": {
        "Cluster": {
            "Backpressure": {
                "PerClientMaxInFlight": 32,
                "PerClientRateLimitPerSecond": 200,
                "PerClientRateLimitBurst": 400,
                "MaxQueueWait": "00:00:00.250"
            }
        }
    }
}
```

Invalid values fail host startup, `validate-config`, and settings loading with the matching message from
[Validation failures](#validation-failures). Unknown keys in the `Backpressure` object (for example a misspelled name)
fail loading too. `TimeSpan` values are strings in `[d.]hh:mm:ss[.fffffff]` form, for example `"00:00:00.250"`.

Per-client limits (`PerClientMaxInFlight`, `PerClientRateLimit*`) key off a **backpressure client
id** resolved for each cache operation:

| Source | Client id | When |
| ------ | --------- | ---- |
| JWT bearer principal | `jwt:{subject}` | Authenticated request with a non-empty `sub` / `NameIdentifier` claim |
| Binary connection | `conn:{connectionId}` | Request has a connection identity and no usable JWT subject |
| Internal owner RPC | `internal` | Trusted owner-routed call from another cluster node (peer mTLS on the internal listener). Admitted only to a free slot: no per-client limits, slowdown or queueing; the node rate limit applies |
| In-process / missing context | `runtime` | No `HttpContext` (host bootstrap, some tests, non-HTTP callers). All such callers share one bucket |

Setting `PerClientMaxInFlight` or `PerClientRateLimitPerSecond` turns on per-caller client ids; without either, all callers
share one bucket and no caller identity is computed per request; internal owner calls forwarded from another node are still
told apart.

External authentication is JWT-only; there is no API-key principal. A request forwarded to its key owner is admitted on the
entry node under the caller's own client id, including the slowdown delay and queue wait, and holds that admission for
the whole hop. The owner treats it as an internal owner call (mTLS on the internal listener): it skips per-client limits,
the slowdown delay and the queue, so a forwarded request waits in at most one queue and traffic is not pooled into one
bucket per peer connection. The owner admits it only to a free slot and refuses it at once with `forwarded_no_slot` when
none is free; the entry node does not retry that refusal, so the client retries it with backoff. The node rate limit
still applies to it, and it never overtakes requests already queued on the owner.

The entry node also limits forwarded calls per owner to half of `MaxInFlight` (at least one) concurrent calls. A call
that finds all of them taken is refused at once with `peer_busy` and does not wait while holding its admission slot, so a
slow or hung owner cannot pin more than that many slots. The entry node sends each forwarded call once and does not
retry it against the owner; the Squirix client retries transient failures (`Unavailable`, `Internal`, `ResourceExhausted`
and deadline expiry) for eligible requests. On replicated hosts, mutating retries carry the same operation ID. A raw binary caller that does not use the Squirix client must retry them
itself.

| Field                         | Type            | Default        | Validation                                       |
| ----------------------------- | --------------- | -------------- | ------------------------------------------------ |
| `MaxInFlight`                 | int             | `256`          | `> 0`                                            |
| `PerClientMaxInFlight`        | int?            | `null`         | unset or `1..MaxInFlight`                        |
| `MaxQueue`                    | int             | `128`          | `>= 0`                                           |
| `SlowdownThreshold`           | int             | `192`          | `1..MaxInFlight`                                 |
| `NodeRateLimitPerSecond`      | int?            | `null`         | unset or `> 0` with `NodeRateLimitBurst`         |
| `NodeRateLimitBurst`          | int?            | `null`         | needs `NodeRateLimitPerSecond`; `>=` that rate   |
| `PerClientRateLimitPerSecond` | int?            | `null`         | unset or `> 0` with `PerClientRateLimitBurst`    |
| `PerClientRateLimitBurst`     | int?            | `null`         | needs the rate; `>= PerClientRateLimitPerSecond` |
| `MaxSlowdownDelay`            | TimeSpan string | `00:00:00.025` | `0` to `00:00:05`                                |
| `MaxQueueWait`                | TimeSpan string | `00:00:00.250` | `> 0` and at most `00:01:00`                     |

Defaults are retained independently when fields are omitted. For example, setting only `MaxInFlight` to `64` fails
validation because the default `SlowdownThreshold` is `192`. A smaller concurrency cap needs a matching threshold,
for example `"MaxInFlight": 64` with `"SlowdownThreshold": 48`. Keep `PerClientMaxInFlight` within the new cap too.

A request is admitted while a slot is free. Once all `MaxInFlight` slots are taken, requests wait in a first-in,
first-out queue of up to `MaxQueue` requests, each for at most `MaxQueueWait`; a request that finds the queue full is rejected
with `queue_full`, and one that waits too long with `queue_wait_timeout`. From `SlowdownThreshold` in-flight requests on,
each new request is first delayed by up to `MaxSlowdownDelay`, growing linearly to the full delay when `MaxInFlight` slots are
taken, so admission can consume up to `MaxSlowdownDelay` plus `MaxQueueWait` (275 ms with the defaults). This bounds
the slowdown and queue wait, not total RPC latency: execution, replication, and storage work happen after admission.
A shorter caller deadline or cancellation can end the wait sooner.
`PerClientMaxInFlight` counts a caller's admitted and queued requests together; a request over that limit is rejected,
never queued. Forwarded owner calls are never queued on the owner (see above). A burst is meaningless without a rate, so setting a burst alone is rejected.

### Journal metrics exporter

When persistence and metrics collection are enabled, the journal segment count and size gauges are refreshed from disk
every 5 seconds. The interval
is fixed and not loaded from `appsettings.json`.

<!-- markdownlint-disable-next-line MD033 -->
<a id="prometheus-metrics-squirixsettingsjson"></a>

### Prometheus metrics (`PrometheusMetrics`)

Squirix server metrics collection is disabled by default. Enable it at startup with `squirix-server run --metrics`,
or set `SquirixServerOptions.MetricsEnabled` in the embedded hosting configuration callback.

Prometheus HTTP export is a separate opt-in. Set `Squirix:PrometheusMetrics:enabled` to `true` in the settings file
or set `SquirixServerOptions.PrometheusMetricsEnabled` in the callback. The server exposes the scrape endpoint
when both collection and export are enabled. Use `PrometheusMetricsPath` in the callback to customize the path.

| Field     | Type   | Default in node host | Validation                                              |
| --------- | ------ | -------------------- | ------------------------------------------------------- |
| `Enabled` | bool   | `false`              | Any boolean                                             |
| `Path`    | string | `/metrics`           | Non-empty, must start with `/` when `Enabled` is `true` |

Example fragment:

```json
{
    "Squirix": {
        "PrometheusMetrics": {
            "enabled": true,
            "path": "/metrics"
        }
    }
}
```

Access control is not configurable: loopback clients may scrape anonymously; all other clients must authenticate with
the same JWT bearer token used for cache routes (see
[diagnostics — Metrics route](diagnostics.md#metrics-route)).

**Loopback trust assumption:** anonymous loopback scrapes assume the host is **single-tenant** and that any local
process reaching `127.0.0.1` / `::1` is trusted. On **shared or multi-tenant** hosts, another tenant's process can
scrape `/metrics` without JWT and read operational data. Mitigations: bind the primary listener to loopback only when
appropriate, leave `PrometheusMetrics.enabled` set to `false` and export through OpenTelemetry or `MeterListener`,
or run nodes on dedicated hosts. There is no settings flag to require JWT for loopback
scrapes — the tradeoff is intentional for same-host Prometheus ergonomics.

Privacy is not configurable either: HTTP `/metrics` always uses the public scrape profile (`cache` and `exception_type`
labels are stripped before export). See [diagnostics — Scrape privacy model](diagnostics.md#scrape-privacy-model).

Remote Prometheus example (`prometheus.yml`):

```yaml
scrape_configs:
  - job_name: squirix
    scheme: https
    tls_config:
      insecure_skip_verify: true   # use proper CA trust in production
    authorization:
      type: Bearer
      credentials: your-jwt-bearer-token
    static_configs:
      - targets: ["node.example:5001"]
    metrics_path: /metrics
```

See [diagnostics](diagnostics.md#metrics-route) for scrape semantics and security notes.

## In-process test hosts

For repository tests, see [Test host authentication](testing/in-process-authentication.md).

## Environment variables

Deployment, Docker, and standalone hosts load security settings from the process environment. These variables map to
the same auth pipeline used by in-process overrides. Docker images set
`SQUIRIX_TLS_CERTIFICATE_PATH` for the bundled development PFX; see [containerization.md](containerization.md#https-in-containers).

| Variable                                             | Purpose                                                                                                                                                                                                            |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `SQUIRIX_TLS_CERTIFICATE_PATH`                       | PFX certificate for the client, management, and optional [RESP](resp.md) TLS listeners.                                                                                                                            |
| `SQUIRIX_TLS_CERTIFICATE_PASSWORD`                   | Optional PFX password.                                                                                                                                                                                             |
| `SQUIRIX_MANAGEMENT_URI`                             | Explicit HTTPS management origin. The default uses loopback HTTP for TCP and HTTPS for TLS. See [listener defaults](server-mode.md).                                                                               |
| `SQUIRIX_JWT_AUTHORITY`                              | JWT authority for bearer authentication. Requires `SQUIRIX_JWT_AUDIENCE`.                                                                                                                                          |
| `SQUIRIX_JWT_AUDIENCE`                               | JWT audience validation value. Required whenever JWT authentication is enabled.                                                                                                                                    |
| `SQUIRIX_JWT_ISSUER`                                 | JWT issuer. Required when using `SQUIRIX_JWT_SIGNING_KEY` without authority.                                                                                                                                       |
| `SQUIRIX_JWT_SIGNING_KEY`                            | Symmetric JWT signing key: base64 of at least 32 bytes. Requires `SQUIRIX_JWT_AUDIENCE`.                                                                                                                           |
| `SQUIRIX_JWT_ALLOW_HTTP_METADATA`                    | Allows non-HTTPS authority metadata for JWT in dev/test.                                                                                                                                                           |
| `SQUIRIX_MEMORY_PRESSURE_ACCOUNTING_ENABLED`         | Overrides `MemoryPressure.memoryAccountingEnabled`. Accepts `true`, `false`, `1`, or `0`.                                                                                                                          |
| `SQUIRIX_MEMORY_PRESSURE_MAX_ESTIMATED_CACHE_BYTES`  | Overrides `MemoryPressure.MaxEstimatedCacheBytes` (must be positive and within the 80% RAM cap at startup).                                                                                                        |
| `SQUIRIX_MEMORY_PRESSURE_HIGH_THRESHOLD_PERCENT`     | Overrides `MemoryPressure.HighPressureThresholdPercent`.                                                                                                                                                           |
| `SQUIRIX_MEMORY_PRESSURE_CRITICAL_THRESHOLD_PERCENT` | Overrides `MemoryPressure.CriticalPressureThresholdPercent`.                                                                                                                                                       |
| `SQUIRIX_TEST_ROOT`                                  | Test-only root for generated node data directories.                                                                                                                                                                |

For the `SQUIRIX_CLUSTER_MTLS_*` variables, including certificate paths and the internal port, see
[Internode mTLS configuration](security/internode-mtls.md#configuration).

Moving existing data to an activated replicated topology requires an empty data directory. See
[activated topology stamps](#activated-topology-stamp-topologystamp) and the
[operational runbook](operational-runbook.md#activated-topology-stamp).

## Security notes

### Loopback trust model

The **listen address** determines whether the node can start without external authentication. A loopback bind
(`localhost` or an IP loopback address) permits startup without JWT. With JWT configured, binary cache calls require
a valid token even on loopback. A non-loopback bind requires JWT configuration at startup.

The **client connection address** determines access to `/metrics` and `/health/ready/details`. Loopback clients
can access both anonymously even when JWT is configured. Remote requests without an authenticated identity
receive `401`. Basic health probes remain anonymous. See [Diagnostics](diagnostics.md#health-routes).

A loopback bind trusts every local process with access to that listener when cache authentication is off.
Use it only for trusted local development or tests.

Listen binding follows the host form. An IP literal such as `127.0.0.1` or `[::1]` binds exactly that address, and a bind
failure fails node start. The name `localhost` requests loopback binding. This
tolerates a host without an IPv6 loopback interface; use an IP literal when the node must serve on one specific family.

### External authentication

JWT authentication is enabled by `SQUIRIX_JWT_AUTHORITY` or a valid `SQUIRIX_JWT_SIGNING_KEY`, not by audience alone.
Setting only `SQUIRIX_JWT_AUDIENCE` does not protect cache routes on a loopback listener. Symmetric mode also requires
an issuer and audience; authority mode requires an audience. Token lifetime validation allows two minutes of clock skew.

- Operational routes (`/health`, `/metrics`) are served on the separate management listener.
- When remote cluster peers are configured (`Peers[]` contains at least one node other than the local `NodeId`),
  internode mTLS is required at startup. Peer binary traffic uses the dedicated internal TLS listener
  (`SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT`) with required peer client certificates. Each node certificate CN must match
  its `Cluster.NodeId`; peer certificates are accepted only when they chain to the cluster CA and their CN matches the
  expected peer `NodeId`. Outbound `ClientPool` calls attach the local node certificate and apply the same trust and
  identity checks to peer server certificates. Standalone nodes without remote peers do not require cluster mTLS
  material. The primary listener keeps external client behavior unchanged.
- Deployment, rotation, and dev certificate generation for **internode mTLS** are documented in
  [security/internode-mtls.md](security/internode-mtls.md). Squirix consumes externally managed cluster certificates;
  it does not act as a production CA. Internode trust requires the PEM cluster CA at
  `SQUIRIX_CLUSTER_MTLS_CA_PATH` and certificate CN equal to the expected cluster `NodeId`.
- **External JWT** signing, blast radius, and rotation (symmetric vs OIDC) are documented in
  [security/jwt-signing-keys.md](security/jwt-signing-keys.md). Internode forwarding does not use JWT when mTLS is
  enforced.

## Sample `appsettings.json`

```json
{
    "Squirix": {
        "Cluster": {
            "ClusterId": "prod-cache",
            "NodeId": "cache-a",
            "Uri": "https://cache-a.example.internal:5001",
            "VirtualNodes": 256,
            "Peers": [
                { "NodeId": "cache-a", "Uri": "https://cache-a.example.internal:5001" },
                { "NodeId": "cache-b", "Uri": "https://cache-b.example.internal:5002" },
                { "NodeId": "cache-c", "Uri": "https://cache-c.example.internal:5003" }
            ]
        }
    }
}
```

## Validation failures

Typical examples from options validators (host composition / `validate-config`). Backpressure messages are also
returned by `SquirixServerOptions.TryValidate` and settings loading, as are the `Journal` messages. Persistence messages apply when that option object
is constructed or overridden in a custom host — they are **not** produced by merging a JSON section that public
hosting ignores:

- `Backpressure SlowdownThreshold must be in the range [1, MaxInFlight].`
- `Backpressure PerClientMaxInFlight cannot exceed MaxInFlight.`
- `Backpressure NodeRateLimitBurst must be greater than zero when configured.`
- `Backpressure NodeRateLimitBurst requires NodeRateLimitPerSecond.`
- `Backpressure MaxQueueWait cannot exceed 00:01:00.`
- `Journal GroupCommitMaxBatch must be between 1 and 4096.`
- `Journal GroupCommitMaxWait must be zero or between 1 and 100 whole milliseconds (for example "00:00:00.005").`
- `Persistence DataDir is required.`
- `ReplicaCount greater than 1 requires the replication opt-in. Enable Squirix:Cluster:ReplicationEnabled (or pass --enable-replication).`
- `AutomaticFailoverEnabled requires ReplicaCount of at least 3: groups of one or two replicas never elect a leader.`
- `AutomaticFailoverEnabled requires QuorumReadsEnabled: a cluster that elects leaders fences its reads. Set both
  Squirix:Cluster:AutomaticFailoverEnabled and Squirix:Cluster:QuorumReadsEnabled, or neither.`
- `QuorumReadsEnabled requires AutomaticFailoverEnabled: quorum reads are served by elected leaders only. Set both
  Squirix:Cluster:AutomaticFailoverEnabled and Squirix:Cluster:QuorumReadsEnabled, or neither.`
- `Persistence JournalMaxSegmentMb must be at least 514: a journal segment must hold the largest journal frame.`
- `MemoryPressure HighPressureThresholdPercent must be less than CriticalPressureThresholdPercent.`
- `MemoryPressure MaxEstimatedCacheBytes must be positive when set.`
- `MemoryPressure MaxEstimatedCacheBytes ({configured}) exceeds the 80% RAM cap ({cap}).`
- `MemoryPressure cannot resolve RAM budget: available process memory is zero.`
