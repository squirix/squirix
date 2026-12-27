# squirix.server

The `squirix.server` NuGet package exposes the Squirix server runtime. Install `squirix.server.tool` for the
standalone `squirix-server` CLI and `squirix` for client applications.

| Type                                                  | Role                                                                          |
|-------------------------------------------------------|-------------------------------------------------------------------------------|
| `SquirixServer`                                       | Starts a node and owns its asynchronous disposal                              |
| `Configurator`                                        | Loads and validates node settings                                             |
| `SquirixServerOptions` and `SquirixServerPeerOptions` | Configure the listen origin, catalog bootstrap or join seeds, and persistence |

Start a node with explicit options:

```csharp
using System;
using Squirix.Server;

var options = new SquirixServerOptions
{
    NodeId = "node-a",
    Uri = new Uri("tcp://localhost:5001"),
};
await using var server = await SquirixServer.StartAsync(options);
```

The standalone tool and embedded node share the same runtime. Clients connect over TCP with optional TLS, and health and
metrics are available through the management listener. See [server mode](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/server-mode.md) for a
complete client/server example and [configuration](https://squirix.io/docs/configuration/) for certificates and ports.

Each node uses Acorin for its local cache. Named caches share the engine and its resident value budget.
The node can move live values to backing files under the process temporary directory. Make that directory writable and allow
space for compaction, including for an ephemeral node. Persistent recovery uses the configured snapshot and journal.

The server and SDK compile the shared binary cache codec. The server runtime does not reference the client
SDK assembly.
