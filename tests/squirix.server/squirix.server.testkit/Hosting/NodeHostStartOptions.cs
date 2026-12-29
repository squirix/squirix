using System;
using System.Security.Cryptography.X509Certificates;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Storage;

namespace Squirix.Server.TestKit.Hosting;

[Immutable]
internal sealed class NodeHostStartOptions
{
    internal AdmissionOptions? BackpressureOptions { get; init; }

    internal MtlsCertificate? Certificate { get; init; }

    internal bool ConsoleLogging { get; init; } = true;

    internal GenesisManifest? DynamicGenesis { get; init; }

    /// <summary>Gets the election timing registered for the node before <see cref="ServicesConfigure" /> runs; the product defaults when not set.</summary>
    internal TestElectionTiming? ElectionTiming { get; init; }

    internal long? EvictionBudgetBytes { get; init; }

    internal TimeSpan? ExpirationSweepInterval { get; init; }

    /// <summary>Gets a value indicating whether the closed replication service is mapped for transport/identity tests only.</summary>
    internal bool FoundationOnly { get; init; }

    internal Uri? ManagementUri { get; init; }

    internal PressureOptions? MemoryPressureOptions { get; init; }

    internal bool MetricsEnabled { get; init; }

    internal MtlsOptions? MtlsOptions { get; init; }

    internal Func<string, PeerSocketOptions>? PeerOptionsFactory { get; init; }

    internal PersistenceOptions? PersistenceOptions { get; init; }

    internal bool PrometheusMetricsEnabled { get; init; }

    internal RespOptions? Resp { get; init; }

    internal SecurityOptions? SecurityOptions { get; init; }

    /// <summary>Gets the server certificate of the node's HTTPS endpoints, used instead of the development certificate; the caller owns and disposes it.</summary>
    internal X509Certificate2? ServerCertificate { get; init; }

    internal Action<TestServiceCollection>? ServicesConfigure { get; init; }

    /// <summary>Gets the node time source; when set it is registered in DI so cache expiration and other clock consumers read it.</summary>
    internal TimeProvider? TimeProvider { get; init; }

    /// <summary>Gets a value indicating whether the request pipeline counts the requests in flight.</summary>
    internal bool TrackRequests { get; init; }

    internal bool WaitForRecovery { get; init; } = true;
}
