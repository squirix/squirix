# Dynamic cluster setup

Use the same Squirix server build on all nodes. Give each node a fresh persistent volume and a unique node ID.
Squirix refuses to initialize or join from a volume that holds a static cluster or standalone cache. Keep those volumes with their original deployment.
Use a new volume for each dynamic node and populate the new cluster through your application.

## Prepare the listeners

Each node uses a native HTTPS listener, a dedicated peer listener with mutual TLS, and a TLS RESP listener at distinct addresses.
Advertise addresses that the intended clients and peers can reach. Native and Redis clients connect to their respective advertised addresses.

For the peer listener, provide a certificate issued by your cluster CA with a common name equal to the node ID.
Set `SQUIRIX_CLUSTER_MTLS_CA_PATH`, `SQUIRIX_CLUSTER_MTLS_CERT_PFX_PATH` and `SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT` on each host.
If the PFX requires a password, set `SQUIRIX_CLUSTER_MTLS_CERT_PFX_PASSWORD`.
Follow the [external listener setup](getting-started.md#1-run-a-development-server) and [client authentication guide](security/connection-authentication.md).
Enable the RESP listener with `SQUIRIX_RESP_ENABLED=true` and set `SQUIRIX_RESP_PORT` to match the advertised RESP port.

## Bootstrap three nodes

Create one `genesis.json` and copy it to each bootstrap host. Use a new cluster UUID and a distinct incarnation UUID for each member.

```json
{
  "Version": 1,
  "ClusterId": "7676fe24-1297-4fbf-a0fa-7802b65b6480",
  "Voters": [
    {
      "NodeId": "a",
      "Incarnation": "c6f4b0a1-9417-4ca6-b6ce-3ea30b5c3808",
      "NativeAddress": "https://a.example.test:7100/",
      "PeerAddress": "https://a.example.test:7200/",
      "RespAddress": "rediss://a.example.test:7300/"
    },
    {
      "NodeId": "b",
      "Incarnation": "3c27ca58-dd9f-4f8f-88cf-eae4a0857c2d",
      "NativeAddress": "https://b.example.test:7100/",
      "PeerAddress": "https://b.example.test:7200/",
      "RespAddress": "rediss://b.example.test:7300/"
    },
    {
      "NodeId": "c",
      "Incarnation": "93f40827-4396-410b-b2c5-b8299e662abb",
      "NativeAddress": "https://c.example.test:7100/",
      "PeerAddress": "https://c.example.test:7200/",
      "RespAddress": "rediss://c.example.test:7300/"
    }
  ]
}
```

The three entries in `Voters` elect the metadata leader. RF4 and RF5 use the same three metadata voters and add one or two entries to `DataMembers`
using the same fields. Set `ReplicaCount` to the combined member count. All hosts use the same manifest and replica count.

Use this `appsettings.json` on node `a`. Change `NodeId`, `Uri` and `DataDirectory` on the other hosts.

```json
{
  "Squirix": {
    "Cluster": {
      "ClusterId": "7676fe24-1297-4fbf-a0fa-7802b65b6480",
      "NodeId": "a",
      "Uri": "https://a.example.test:7100/",
      "ReplicaCount": 3,
      "DynamicClusterEnabled": true,
      "PersistenceEnabled": true,
      "ReplicationEnabled": true,
      "AutomaticFailoverEnabled": true,
      "QuorumReadsEnabled": true,
      "GenesisManifestPath": "genesis.json",
      "DataDirectory": "data/a"
    }
  }
}
```

Start all three hosts with `squirix-server run --tls --settings appsettings.json`. Poll `/health/ready` on the management listener printed at startup.
The catalog publishes the slot map after the data groups prove that they can serve it. Use the initial nodes as SDK seeds and set
`SquirixClientOptions.ClusterRoutingEnabled = true` to route each single-key operation directly.

## Join a running cluster

Prepare node `d` with the cluster UUID, the same replica count and feature switches, and `DataDirectory` pointing at its own fresh volume.
Set `NodeId` to `d`, `Uri` to its native address, and replace `GenesisManifestPath` with this `Join` object inside `Squirix.Cluster`.

```json
{
  "Join": {
    "Seeds": [
      { "NodeId": "a", "Uri": "https://a.example.test:7200/" },
      { "NodeId": "b", "Uri": "https://b.example.test:7200/" }
    ],
    "PeerAddress": "https://d.example.test:7200/",
    "NativeAddress": "https://d.example.test:7100/",
    "RespAddress": "rediss://d.example.test:7300/"
  }
}
```

Use the same startup command. The peer certificate authenticates `d` and the metadata quorum commits its admission. The node holds its initial group
copies without voting until their promotion is committed. Keep the volume after admission. You can remove `Join` for later restarts so `d` uses its
durable identity and resumes its assignment.

Check `/health/ready` and use `CLUSTER SLOTS` over TLS to observe slot ownership. Write a value before the join, keep the SDK instance open and verify
that it reads the value after a slot moves. If a serving data leader stops, verify that the same client reads the confirmed value after that group
elects a replacement. A Redis client can discover primaries with `CLUSTER SLOTS` or `CLUSTER SHARDS` and should handle `MOVED` and `ASK` as described in the
[RESP guide](resp.md).

A data group requires its own voting majority to elect a leader and serve quorum operations. Admissions, placement changes and ownership publication
require a metadata majority. A slot in an unfinished transfer can temporarily return `TRYAGAIN` on the RESP listener.

## Update only an observed entry version

Read the entry with `GetEntryAsync` and pass its `VersionToken` to `TryUpdateAsync` for the same cache and key. The owning quorum compares the version
and applies the update as one operation. A successful update keeps the existing expiration and issues a new version. A removed, expired or changed
entry causes the conditional update to return `false`. A handoff, election or restart preserves the version unless the entry changed.

Treat version tokens as opaque. During the transfer fence a conditional update can receive a retryable routing refusal. If the client reports
`CommitOutcomeUnknownException`, read the entry again before deciding how to proceed.

## Replace a metadata voter

After the catalog admits `d`, configure the same `MetadataReplacement` request inside `Squirix.Cluster` on the eligible metadata coordinators.
Keep the existing metadata majority available while restarting the configured nodes.

```json
{
  "MetadataReplacement": {
    "OperationId": "1ae64495-731c-46d1-8370-605cf7e8e33f",
    "CandidateNodeId": "d",
    "ReplacedNodeId": "c"
  }
}
```

Choose an operation ID once and retain it across retries. The metadata leader commits the assignment before copying to `d`.
The voting change follows the verified copy through joint and final consensus. Once the assignment is committed, following leaders resume it from
the catalog without a copy of the startup option. Keep the candidate's volume so the new metadata quorum can also recover without a seed.

## Run the RF3 example in Compose

Start the development example from the repository root.

```sh
docker compose -p squirix-dynamic -f docker/docker-compose.yml -f docker/docker-compose.dynamic.yml up --build
```

The overlay uses separate persistent volumes, a shared genesis file and the development certificates from the base Compose configuration.
The advertised addresses resolve inside the Compose network. Run cluster-aware clients on that network and configure them to trust the development HTTPS certificate.

After the initial three hosts are ready, start the fourth with the expansion profile.

```sh
docker compose -p squirix-dynamic -f docker/docker-compose.yml -f docker/docker-compose.dynamic.yml --profile expansion up --build -d node-d
```

Node `d` uses its own data volume. Query the management listener at `https://localhost:5204/health/ready` and repeat the client checks after the slot map changes.
