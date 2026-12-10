# squirix

[![CI](https://github.com/squirix/squirix/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/squirix/squirix/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![NuGet](https://img.shields.io/nuget/vpre/squirix?color=004880&label=NuGet&logo=nuget&logoColor=white)](https://www.nuget.org/profiles/squirix)
[![.NET 10 and 11](https://img.shields.io/badge/.NET-10%20and%2011-512BD4?logo=dotnet&logoColor=white)](https://dotnet.microsoft.com/download/dotnet)
[![Slack](https://img.shields.io/badge/Slack-join-4A154B?logo=slack&logoColor=white)](https://squirix.slack.com)

Distributed cache for **.NET 10 and .NET 11**. Apps use the `Squirix` client SDK over TCP with optional TLS; server nodes own
cache state, routing, durability, and ops endpoints.
Replica groups favor consistency over availability (CP in CAP, PC/EC in PACELC); see
[consistency](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/consistency.md#cap-and-pacelc) .

[Website](https://squirix.io/) · [Getting started](https://squirix.io/docs/getting-started/) · [Blog](https://squirix.io/blog/)

[Release notes](https://github.com/squirix/squirix/releases)

[![Powered by NDepend](https://raw.githubusercontent.com/squirix/squirix/4d354f443730b35ef081735a79163cd95b010d89/docs/assets/powered-by-ndepend.png)](https://www.ndepend.com/)

## NuGet packages

All packages are published under the [squirix NuGet profile](https://www.nuget.org/profiles/squirix):

| Package | Role |
| -------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| [`squirix`](https://www.nuget.org/packages/squirix/) | Client SDK — `SquirixClient`, `ICache<T>`, serialization |
| [`squirix.server`](https://www.nuget.org/packages/squirix.server/) | Server runtime — routing, durability, and cache hosting |
| [`squirix.server.tool`](https://www.nuget.org/packages/squirix.server.tool/) | Standalone `squirix-server` global tool |
| [`squirix.extensions.caching`](https://www.nuget.org/packages/squirix.extensions.caching/) | `IDistributedCache` provider for HybridCache L2 |

Release packages built from this source tree contain both `net10.0` and `net11.0` in the same package version.
NuGet selects the library assembly that matches the application's target framework. The quick start uses .NET 10.

## Quick start

Install the server tool from NuGet and start it on loopback:

```bash
dotnet tool install --global squirix.server.tool
squirix-server run
```

Leave the server running at `tcp://localhost:5001/`. In a second terminal, create a console app and install the client SDK:

```bash
dotnet new console --framework net10.0 -o SquirixDemo
dotnet add SquirixDemo/SquirixDemo.csproj package squirix
```

Replace `SquirixDemo/Program.cs` with:

```csharp
using System;
using System.Threading;
using Squirix.Client;

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
var cancellationToken = timeout.Token;

await using var client = await SquirixClient.ConnectAsync(
    new Uri("tcp://localhost:5001/"), cancellationToken);
var cache = await client.GetCacheAsync<string>("demo", cancellationToken);

await cache.SetAsync("greeting", "hello", null, cancellationToken);
Console.WriteLine("Wrote: hello");

var result = await cache.GetValueAsync("greeting", cancellationToken);
if (!result.Found)
{
    Console.Error.WriteLine("Cache miss.");
    return 1;
}

Console.WriteLine($"Read: {result.Value}");
return 0;
```

Run the app:

```bash
dotnet run --project SquirixDemo
```

Expected output:

```text
Wrote: hello
Read: hello
```

The server stores entries in memory by default. To enable journal and snapshot persistence, stop it and restart with:

```bash
squirix-server run --persist --data-dir data
```

The quick start and persistence examples use plain TCP on loopback, so no certificate setup is required.
For TLS, Docker, JWT authentication, and embedding a server node, see [Getting started](https://squirix.io/docs/getting-started/).
JWT-protected cache connections authenticate once per physical connection; update SDK and server together.
See
[cache connection authentication](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/security/connection-authentication.md)
for the breaking transport change and proxy requirements.

## How it works

Applications connect through the Squirix client SDK over TCP with optional TLS.
The server routes each key to its owner or the current leader of its replica group.

![Squirix request routing, replication, and local storage](https://raw.githubusercontent.com/squirix/squirix/4d354f443730b35ef081735a79163cd95b010d89/docs/assets/squirix-architecture.svg)

Entries are stored in memory. Optional persistence uses local logs and snapshots to recover state after a restart.
Replicated deployments require persistence and internode mTLS; writes reach a durable quorum before they are applied to memory.
With quorum reads enabled, the leader confirms its read index with a majority before reading local memory.

See [Clustering](https://squirix.io/docs/clustering/), [Persistence](https://squirix.io/docs/persistence/),
and [Consistency](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/consistency.md) for configuration and guarantees.

For online admission and slot routing in 0.3 preview, see
[Dynamic cluster setup](https://github.com/squirix/docs/blob/4107dcf6b400b6fc6ea07903e2b36b18ed8e6a2b/docs/squirix/architecture/dynamic-cluster.md).
Moving from 0.2 to a dynamic cluster requires fresh volumes and starts with an empty cache.
See the [0.3.0 breaking changes](https://github.com/squirix/docs/blob/4107dcf6b400b6fc6ea07903e2b36b18ed8e6a2b/docs/squirix/release-notes/v0.3.0.md).

## Microsoft distributed caching

The caching adapter provides `IDistributedCache` and integrates with Microsoft HybridCache as its secondary cache.
See the [provider guide](https://squirix.io/docs/distributed-cache/) and the [HybridCache sample](samples/hybrid-cache/README.md).

## Examples

- [Share a cache between two console processes](https://squirix.io/#example).
- [Share a typed cache across processes](samples/shared-cache/README.md).

## Documentation

- [SDK and server appsettings.json](https://squirix.io/docs/configuration/) · [Getting started](https://squirix.io/docs/getting-started/) · [Client & server](https://squirix.io/docs/client-server/)
- [Persistence](https://squirix.io/docs/persistence/) · [Clustering](https://squirix.io/docs/clustering/) · [Observability](https://squirix.io/docs/observability/)
- [API](https://squirix.io/docs/api/) · [Architecture](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/architecture.md) · [Operations](https://squirix.io/docs/operations/)
- [Operational runbook](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/operational-runbook.md) · [Security (internode mTLS)](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/security/internode-mtls.md)
- [RESP cache endpoint](https://squirix.io/docs/resp/) · [Related projects](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/related-projects.md)

## Contributing

[Issues](https://github.com/squirix/squirix/issues) · [contributing.md](contributing.md) · [admin@squirix.io](mailto:admin@squirix.io)

## SAST Tools

[PVS-Studio](https://pvs-studio.com/pvs-studio/?utm_source=website&utm_medium=github&utm_campaign=open_source) -
static code analyzer for Enterprise (C, C++, C#, Go, and Java) and Web (JS and TS) development.

## License

Apache-2.0 — see [LICENSE](./LICENSE).
