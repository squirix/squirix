using System;
using System.Collections.Generic;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Client;

/// <summary>Provides client-side configuration for remote <see cref="SquirixClient" /> sessions.</summary>
public sealed class SquirixClientOptions
{
    /// <summary>
    /// Gets or sets a delegate that authenticates each new physical cache connection.
    /// Called again when a transport reconnects or credentials expire, never for each RPC on an accepted connection.
    /// Implementations should return a current token and support concurrent invocation for independent connections.
    /// </summary>
    public Func<CancellationToken, ValueTask<string>>? BearerTokenProvider { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the native client discovers serving data leaders and sends operations directly to them.
    /// Configure HTTPS endpoints from the same trusted dynamic cluster. Newly discovered nodes in that cluster
    /// may receive credentials from <see cref="BearerTokenProvider" /> after TLS authentication.
    /// </summary>
    public bool ClusterRoutingEnabled { get; set; }

    /// <summary>Gets bootstrap Squirix server endpoints used by remote clients.</summary>
    /// <remarks>
    ///     <para>
    ///     Endpoints must be interchangeable views of the same logical service (HA standby or load-balanced front door),
    ///     not independent shards. The server cluster routes keys to owners internally.
    ///     </para>
    ///     <para>
    ///     Connect succeeds when at least one endpoint is reachable (in list order).
    ///     After connect, single-RPC operations fail over to the next bootstrap endpoint on transport-level errors
    ///     (for example <c language="csharp">Unavailable</c>).
    ///     </para>
    ///     <para>
    ///     Authenticated cache transports require direct server access or TLS pass-through at layer 4.
    ///     Update the SDK and server together when the wire protocol changes.
    ///     </para>
    ///     <para>When <see cref="ClusterRoutingEnabled" /> is enabled, these endpoints bootstrap the dynamic cluster topology.</para>
    /// </remarks>
    public IList<Uri> Endpoints { get; } = [];

    /// <summary>
    /// Gets application-provided source-generation contexts consulted by the default serializer
    /// when resolving cache value metadata.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     Contexts are registered when the session connects. Registration is additive and process-wide
    ///     (duplicates are ignored); the built-in default context is always consulted first, so this
    ///     collection only needs contexts covering application-specific cache value types.
    ///     </para>
    ///     <para>
    ///     Only the default serializer uses this chain. A custom <see cref="Serializer" /> implementation
    ///     is responsible for its own metadata. Source-generated contexts keep NativeAOT trimming safe:
    ///     types without registered metadata throw <see cref="InvalidOperationException" /> instead of
    ///     falling back to reflection.
    ///     </para>
    /// </remarks>
    public IList<JsonSerializerContext> JsonSerializerContexts { get; } = [];

    /// <summary>
    /// Gets or sets the serializer implementation used by the client session created from these options.
    /// Leave null to use the default <see cref="SystemTextJsonSerializer" /> for this client,
    /// extended with <see cref="JsonSerializerContexts" />.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///     The configured serializer is scoped to the created <see cref="SquirixClient" /> session and does not mutate
    ///     process-wide serializer state.
    ///     </para>
    ///     <para>
    ///     This property uses a <c language="csharp">set</c> accessor (not <c language="csharp">init</c>) because
    ///     <see cref="SquirixClient.ConnectAsync(Action{SquirixClientOptions}, CancellationToken)" /> constructs options first,
    ///     then invokes a configure delegate that assigns members after construction.
    ///     </para>
    /// </remarks>
    public ISquirixSerializer? Serializer { get; set; }
}
