# Serialization and Serializer Customization

squirix uses `ISquirixSerializer` for cache payloads on the wire and in server durability paths. The default
implementation is `SystemTextJsonSerializer`, backed by source-generated `System.Text.Json` metadata. JSON property
names, converters, and other serialization settings come from the context that supplies that metadata; Squirix does not
impose ASP.NET Core web defaults on application contexts. Both types live in the
`Squirix` namespace (`ISquirixSerializer` is public; `SystemTextJsonSerializer` is the internal default).

Client and server packages keep **separate** serializer hosts:

- **Client:** each `SquirixClient.ConnectAsync` session gets its own serializer from `SquirixClientOptions.Serializer`
  (or the built-in default when unset). The serializer instance is session-local; application JSON metadata registration is additive and process-wide.
- **Server:** keeps structured values as the UTF-8 JSON bytes the client sent, without parsing or rewriting them, and uses a built-in JSON encoder for
  the rare values it has to serialize itself. `SquirixServer.StartAsync`
  do not expose a serializer hook on `SquirixServerOptions`.

## Application value types

The default serializer requires source-generated JSON metadata for application-specific types. Add a
`JsonSerializerContext` covering each type to `SquirixClientOptions.JsonSerializerContexts` before connecting.
Without registered metadata, these types throw `InvalidOperationException`; the serializer does not fall back to reflection.
Native wire values such as strings do not need an application JSON context. The built-in metadata also covers
`decimal` and `JsonElement`. Other collection and binary types can need registration too: for example, add
`[JsonSerializable(typeof(byte[]))]` to an application context before writing through `ICache<byte[]>` with the default
serializer.

The [distributed cache adapter](distributed-cache.md) sends opaque bytes directly.
HybridCache owns its own serialization and passes its encoded bytes to the adapter.

With the local HTTPS server running, create a .NET 10 console app and add the client:

```bash
dotnet new console --framework net10.0 -o TypedCacheDemo
dotnet add TypedCacheDemo/TypedCacheDemo.csproj package squirix --prerelease
```

Replace `TypedCacheDemo/Program.cs` with:

```csharp
using System;
using System.Text.Json.Serialization;
using System.Threading;
using Squirix.Client;

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
var cancellationToken = timeout.Token;

await using var client = await SquirixClient.ConnectAsync(
    static options =>
    {
        options.Endpoints.Add(new Uri("https://localhost:5001"));
        options.JsonSerializerContexts.Add(DocumentJsonContext.Default);
    },
    cancellationToken);

var cache = await client.GetCacheAsync<MyDocument>("documents", cancellationToken);
await cache.SetAsync("doc:1", new MyDocument { Id = 1 }, null, cancellationToken);

var result = await cache.GetValueAsync("doc:1", cancellationToken);
Console.WriteLine(result.Found ? $"Read document: {result.Value!.Id}" : "<missing>");

public sealed class MyDocument
{
    public int Id { get; init; }
}

[JsonSerializable(typeof(MyDocument))]
internal partial class DocumentJsonContext : JsonSerializerContext
{
}
```

Run `dotnet run --project TypedCacheDemo`. Expected output: `Read document: 1`.
For server startup and certificate trust, see [Getting started](getting-started.md).

Context registration is additive and process-wide; a context registered when one client connects can be consulted by
other default client serializers in that process. This does not replace another session's custom serializer.

## Remote client serializer

The following fragment assumes you provide `MyCustomSerializer`, implementing `ISquirixSerializer`, and a
`MyDocument` value type. A custom serializer supplies its own metadata and must produce JSON-compatible UTF-8.
Pass it when connecting:

```csharp
using System;
using System.Threading;
using Squirix;
using Squirix.Client;

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
var cancellationToken = timeout.Token;

await using var client = await SquirixClient.ConnectAsync(
    static options =>
    {
        options.Endpoints.Add(new Uri("https://localhost:5001"));
        options.Serializer = new MyCustomSerializer();
    },
    cancellationToken);

ICache<MyDocument> cache = await client.GetCacheAsync<MyDocument>("docs", cancellationToken);

await cache.SetAsync(
    "doc:1",
    new MyDocument { Id = 1 },
    new CacheEntryOptions { Expiration = TimeSpan.FromHours(1) },
    cancellationToken);
```

Leave `Serializer` null to use the default `SystemTextJsonSerializer` for that session only. The choice does **not**
mutate process-wide client state and does **not** change the server journal/snapshot encoder.

## What travels on the wire

Native scalar values bypass the serializer. Application values that use it, including `decimal`, are sent as UTF-8 JSON
text. The server keeps that text opaque and does not validate or rewrite it. Reading a stored JSON value back as
`object` or `JsonElement` parses it tolerantly: comments and trailing commas are accepted and there is no depth limit. A
typed read into an application type uses the session serializer. See [Value encoding](api.md#value-encoding) for wire
value kinds and how the SDK reads them back.

A typed `ICache<byte[]>` write with the default JSON serializer sends Base64 JSON. The
[distributed cache adapter](distributed-cache.md) writes opaque binary values instead.

## Compatibility and version tolerance

Serializer swapping is safe only when encoders agree on payload shape:

- Journals and snapshots preserve structured values as UTF-8 JSON and opaque binary values as raw bytes.
- Treat serializer choice as part of your persisted payload contract; test mixed history before rollout.
- If a new serializer cannot read existing payloads, plan a storage migration instead of a drop-in swap.

## Thread safety

- Default `SystemTextJsonSerializer` is stateless and thread-safe.
- Custom implementations must be safe for concurrent use or provide their own synchronization.
- Each `SquirixClient` session holds one serializer instance; different clients may use different implementations in the
  same process.

## Server nodes

- Standalone and embedded server hosts store structured values as received and use the default JSON encoder for the
  values they serialize themselves.
  Health/metrics HTTP responses use the server's JSON serializer context separately.
- **Clients** choose the serializer per `SquirixClient.ConnectAsync` session (`SquirixClientOptions.Serializer`).
- Clients that share entries must agree on their payload schema. The server does not deserialize application DTOs and
  does not need their source-generated contexts. A change that makes clients unable to read stored payloads needs an
  application data migration or a new cache namespace.

## Diagnostics

- Journal and snapshots store structured values verbatim as UTF-8 JSON. Changing a client encoder can change the stored
  payload schema; it does not by itself change the journal or snapshot framing format.
- Client sessions record serializer metrics (`squirix_serializer_*`) on the client-side `Squirix` .NET meter; export
  them from the client process with OpenTelemetry or a `MeterListener`. Server nodes do not record serializer metrics.

## Further reading

- `Squirix.ISquirixSerializer`
- Internal default: `Squirix.SystemTextJsonSerializer`
