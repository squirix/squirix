using System;
using System.Security.Cryptography.X509Certificates;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Core;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Storage;

namespace Squirix.Server.Node.Hosting;

/// <summary>Mutable composition overrides for hosting builder configuration.</summary>
internal sealed class CompositionArgs
{
    internal AdmissionOptions? BackpressureOptions { get; set; }

    internal MtlsCertificate? Certificate { get; set; }

    internal GenesisManifest? DynamicGenesis { get; set; }

    internal JoinOptions? DynamicJoin { get; set; }

    internal CatalogJoinReceipt? DynamicJoinReceipt { get; set; }

    internal EvictionOptions? Eviction { get; set; }

    internal TimeSpan? ExpirationSweepInterval { get; set; }

    /// <summary>Gets or sets a value indicating whether the closed replication peer service is mapped for foundation tests.</summary>
    internal bool FoundationOnly { get; set; }

    internal CommandAuthorizer? AuthorizeClusterCommand { get; set; }

    internal ReadAuthorizer? AuthorizeClusterRead { get; set; }

    internal bool EnableClusterEvents { get; set; }

    internal Uri? ManagementUri { get; set; }

    internal bool? MemoryAccountingEnabled { get; set; }

    internal PressureOptions? MemoryPressureOptions { get; set; }

    internal CatalogLearnerPlan? MetadataReplacement { get; set; }

    internal bool MetricsEnabled { get; set; }

    internal MtlsOptions? MtlsOptions { get; set; }

    internal PersistenceOptions? PersistenceOptions { get; set; }

    internal PrometheusMetricsEndpointOptions? PrometheusMetricsOptions { get; set; }

    internal Uri? RespUri { get; set; }

    internal SecurityOptions? SecurityOptions { get; set; }

    internal X509Certificate2? ServerCertificate { get; set; }

    internal string? SettingsFilePath { get; set; }

    internal bool WaitForRecovery { get; set; } = true;
}
