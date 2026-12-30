# squirix

[![CI](https://github.com/squirix/squirix/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/squirix/squirix/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![NuGet](https://img.shields.io/nuget/vpre/squirix?color=004880&label=NuGet&logo=nuget&logoColor=white)](https://www.nuget.org/profiles/squirix)
[![.NET 10 and 11](https://img.shields.io/badge/.NET-10%20and%2011-512BD4?logo=dotnet&logoColor=white)](https://dotnet.microsoft.com/download/dotnet)
[![Slack](https://img.shields.io/badge/Slack-join-4A154B?logo=slack&logoColor=white)](https://squirix.slack.com)

Distributed cache for **.NET 10 and .NET 11**. Apps use the `Squirix` client SDK over TCP with optional TLS; server nodes own
cache state, routing, durability, and ops endpoints. Replica groups favor consistency over availability (CP in CAP, PC/EC in
PACELC).

[Website](https://squirix.io/) · [Blog](https://squirix.io/blog/) · [Release notes](https://github.com/squirix/squirix/releases)

[![Powered by NDepend](https://raw.githubusercontent.com/squirix/docs/main/docs/squirix/assets/powered-by-ndepend.png)](https://www.ndepend.com/)

## NuGet packages

All packages are published under the squirix [NuGet](https://www.nuget.org/profiles/squirix):

| Package                                                                                    | Role                                                     |
|--------------------------------------------------------------------------------------------|----------------------------------------------------------|
| [`squirix`](https://www.nuget.org/packages/squirix/)                                       | Client SDK — `SquirixClient`, `ICache<T>`, serialization |
| [`squirix.server`](https://www.nuget.org/packages/squirix.server/)                         | Server runtime — routing, durability, and cache hosting  |
| [`squirix.server.tool`](https://www.nuget.org/packages/squirix.server.tool/)               | Standalone `squirix-server` global tool                  |
| [`squirix.extensions.caching`](https://www.nuget.org/packages/squirix.extensions.caching/) | `IDistributedCache` provider for HybridCache L2          |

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

The quick start and persistence examples use plain TCP on loopback, so no certificate setup is required. TLS, Docker, JWT
authentication, and embedding a server node are covered in the squirix docs.

JWT-protected cache connections authenticate once per physical connection; update SDK and server together.

## How it works

Applications connect through the Squirix client SDK over TCP with optional TLS.
The server routes each key to its owner or the current leader of its replica group.

![Squirix request routing, replication, and local storage](https://raw.githubusercontent.com/squirix/docs/main/docs/squirix/assets/squirix-architecture.svg)

Entries are stored in memory. Optional persistence uses local logs and snapshots to recover state after a restart.
Replicated deployments require persistence and internode mTLS; writes reach a durable quorum before they are applied to memory.
With quorum reads enabled, the leader confirms its read index with a majority before reading local memory.

## Read-only monitoring credentials

The dedicated HTTPS management listener accepts `Authorization: ApiKey <credential>`
for `/health/ready/details` and enabled Prometheus metrics only. Generate 32 cryptographically
random bytes and encode them as 64 hexadecimal characters. Store the credential in a
restricted file and set `SQUIRIX_MONITORING_API_KEY_FILE` to that file's path. An optional
terminal LF or CRLF is accepted; other whitespace and malformed files fail startup.
Configured missing or unreadable files also fail startup. A configured key requires HTTPS.

Mount the file as a read-only secret. Never put the credential in URLs, client tokens,
command-line arguments or logs. Validate the server TLS certificate when monitoring remotely.
Replace the file and restart the server and monitoring consumers to rotate the key.
The key is loaded once per startup; existing processes retain the previous key.

JWT authentication continues to use `Authorization: Bearer <JWT>`. The monitoring key
does not authorize cache operations. Loopback diagnostics access, public readiness probes,
and disabled metrics retain their existing behavior. Leaving the variable unset preserves
the existing configuration without an API key.

### Local monitoring pairing

Pairing is opt-in. Set `SQUIRIX_PAIRING_DIRECTORY` to an existing persistent directory with Unix mode `0700`,
owned by the account running the server and CLI. Set `SQUIRIX_PAIRING_ORIGIN` to the trusted HTTPS management
origin. The management listener must use HTTPS. Windows pairing fails closed because this implementation
validates Unix permissions.

Run the server executable with `pair` (also through `docker exec`) to print one five-minute link to stdout. A
subsequent `pair` replaces an unused ticket. Run `pair list` to print non-secret grant identifiers and `pair
revoke <id>` to revoke one grant. Keep clipboard contents private. No automatic navigation occurs.

The exchange accepts only `POST /monitoring/pair`, HTTP/1.1, one `Authorization: Pair <64 lowercase hex>` and
one `Content-Length: 0`. Transfer encoding, duplicate authorization and duplicate content length are rejected
before issuance. A successful response contains exactly 64 lowercase hexadecimal characters without a newline
and includes `Cache-Control: no-store, no-cache`. Only SHA-256 verifiers persist. The new key has the same
limited diagnostics access as a configured monitoring key.

Storage holds one ticket and at most 64 individually revocable grants. Readers share a filesystem lock;
mutations take an exclusive lock. Concurrent writer contention fails closed. State is bounded, fully read and validated before
mutation, written in place under the lock and flushed before returning a credential. An interrupted write can
require local state recovery; malformed state fails closed. Configured monitoring keys remain usable when
pairing storage is unavailable. Use a persistent local filesystem that honors exclusive locks and flushes;
cross-host shared filesystems are outside the verified contract.

A lost response must not be retried automatically: inspect `pair list`, revoke the uncertain grant and issue a
new ticket. Restarts reuse retained state. Never log links or returned credentials.

## Microsoft distributed caching

The caching adapter provides `IDistributedCache` and integrates with Microsoft HybridCache as its secondary cache.
A complete setup lives in `samples/hybrid-cache`.

### Expiration precision

squirix stores absolute deadlines as UTC .NET ticks and durations as `TimeSpan` ticks (100 ns each).
At the deadline the entry is expired. A sliding renewal cannot exceed its absolute cap.
Journal replay and replica apply preserve the original deadline. Tick precision does not guarantee clock
synchronization or timer resolution.

The SDK converts `Expiry.At` and absolute `TouchAsync` times to the remaining duration on the client clock.
The server anchors that duration when it decides the write. The `IDistributedCache` adapter sends
`AbsoluteExpiration` as a fixed UTC cap, including when combined with sliding expiration.

Upgrade clients and servers together and start with empty cache storage. This release requires
Scurry SQB4, peer protocol SQP3, journal version 6, snapshot version 4 and distributed cache envelope
version 2. Earlier formats are unsupported. RESP commands retain their existing units.

## Examples

- `samples/shared-cache` — share a typed cache across processes.
- `samples/hybrid-cache` — HybridCache with squirix as the secondary cache.

## Documentation

Guides for installing, configuring, and operating squirix live in the [squirix/docs](https://github.com/squirix/docs/): quick start,
API reference, configuration, clustering and consistency, persistence, observability, and the operational runbook.

## Contributing

[Issues](https://github.com/squirix/squirix/issues) · [admin@squirix.io](mailto:admin@squirix.io)

## SAST Tools

[PVS-Studio](https://pvs-studio.com/pvs-studio/?utm_source=website&utm_medium=github&utm_campaign=open_source) -
Static code analyzer for Enterprise (C, C++, C#, Go, and Java) and Web (JS and TS) development.

## License

Apache-2.0 — see [LICENSE](./LICENSE).
