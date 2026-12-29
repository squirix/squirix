using System;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;

namespace Squirix.Server.TestKit.Mtls;

/// <summary>Cluster mTLS startup overrides and outbound socket wiring for a test node.</summary>
/// <param name="Options">Internode mTLS options for host startup overrides.</param>
/// <param name="Certificate">Loaded certificate material backing the options.</param>
/// <param name="PeerOptionsFactory">Per-peer outbound socket options factory, or <see langword="null" /> for default wiring.</param>
[Immutable]
internal readonly record struct NodeMtlsStartup(MtlsOptions? Options, MtlsCertificate? Certificate, Func<string, PeerSocketOptions>? PeerOptionsFactory)
{
    /// <summary>Gets the lifetime of the socket options and their material hold.</summary>
    internal PeerOptionsLifetime? Owner { get; init; }
}
