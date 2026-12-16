using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Transport.Wire;

namespace Squirix.Server;

/// <summary>Configures a Squirix node started by <see cref="SquirixServer" />.</summary>
public sealed class SquirixServerOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether the replica groups of this node elect a new leader when the current one goes silent.
    /// Default is <see langword="false" />: the owner of each key leads its replica group in term one for the lifetime of the topology.
    /// </summary>
    /// <remarks>
    /// Requires <see cref="ReplicaCount" /> of at least 3 and <see cref="QuorumReadsEnabled" />; <see cref="Validate()" /> refuses any other
    /// combination. Every node of a cluster must use the same value: the value is an input of the topology fingerprint, so a node with a
    /// different value refuses replication with its peers, and a data directory activated with one value refuses a start with the other.
    /// The settings key is <c language="csharp">Squirix:Cluster:AutomaticFailoverEnabled</c>.
    /// </remarks>
    public bool AutomaticFailoverEnabled { get; set; }

    /// <summary>Gets or sets the node-level admission control (backpressure) options.</summary>
    /// <remarks>Must not be <see langword="null" />. Changes apply on the next host start.</remarks>
    public SquirixServerBackpressureOptions Backpressure { get; set; } = new();

    /// <summary>Gets or sets the cluster identifier.</summary>
    public string ClusterId { get; set; } = "cluster";

    /// <summary>Gets or sets the interval in milliseconds between background expiry passes. The default of -1 disables the worker.</summary>
    public int ExpirationSweepIntervalMilliseconds { get; set; } = -1;

    /// <summary>Gets or sets an optional persistence data directory override.</summary>
    public string? DataDirectory { get; set; }

    /// <summary>
    /// Gets or sets the longest time a client call forwarded to a cluster peer may wait for its connection to the peer to be established,
    /// before any TLS handshake. Default is one second ("00:00:01" in settings); must be at least 10 milliseconds and below the three-second
    /// per-attempt timeout of a forwarded call.
    /// </summary>
    /// <remarks>
    /// It applies to client forwards only; replication and election traffic keeps its own longer bounds. A host that is down or drops
    /// connection attempts never completes the connection, so the forward fails as unreachable, having sent nothing, instead of ending in an
    /// ambiguous timeout. A live peer completes it at once; the TLS handshake that follows keeps a longer bound, so a loaded peer is not cut
    /// off. Name resolution and every resolved address count against the bound, and it applies to new connections only. Changes apply on the
    /// next host start.
    /// </remarks>
    public TimeSpan ForwardConnectTimeout { get; set; } = TopologyOptions.DefaultForwardConnectTimeout;

    /// <summary>Gets or sets the file authorizing a fresh metadata voter. A returning voter can restore its manifest from disk.</summary>
    public string? GenesisManifestPath { get; set; }

    /// <summary>Gets or sets settings for joining an existing dynamic cluster. Fresh candidates require a cluster UUID and reachable seed.</summary>
    public SquirixServerJoinOptions? Join { get; set; }

    /// <summary>Gets or sets an optional metadata voter replacement for the elected coordinator to authorize.</summary>
    /// <remarks>Apply the same request on eligible coordinators. A committed request resumes without this option.</remarks>
    public SquirixServerMetadataReplacementOptions? MetadataReplacement { get; set; }

    /// <summary>Gets or sets the node journal options, including journal group commit.</summary>
    /// <remarks>Must not be <see langword="null" />. Requires persistence for group commit. Changes apply on the next host start.</remarks>
    public SquirixServerJournalOptions Journal { get; set; } = new();

    /// <summary>Gets or sets the settings for the RESP listener.</summary>
    [JsonIgnore]
    public RespOptions Resp { get; set; } = new();

    /// <summary>Gets or sets the local node identifier.</summary>
    public string NodeId { get; set; } = "node";

    /// <summary>Gets or sets the memory accounting override. <see langword="null" /> uses startup configuration, which defaults to disabled.</summary>
    [JsonIgnore]
    public bool? MemoryAccountingEnabled { get; set; }

    /// <summary>Gets or sets a value indicating whether this host collects Squirix metrics. Defaults to disabled.</summary>
    [JsonIgnore]
    public bool MetricsEnabled { get; set; }

    /// <summary>Gets or sets a value indicating whether the built-in Prometheus endpoint is enabled. Defaults to <see langword="false" />.</summary>
    [JsonIgnore]
    public bool PrometheusMetricsEnabled { get; set; }

    /// <summary>Gets or sets the built-in Prometheus endpoint path. Defaults to <c language="csharp">/metrics</c>.</summary>
    [JsonIgnore]
    public string PrometheusMetricsPath { get; set; } = PrometheusMetricsEndpointOptions.DefaultPath;

    /// <summary>Gets or sets a value indicating whether journal/snapshot persistence is enabled.</summary>
    public bool PersistenceEnabled { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether a read of a replicated key is confirmed by a majority of its replica group before it is
    /// served, so that it observes every write committed before it. Default is <see langword="false" />: a read is served from the local
    /// state of the group owner.
    /// </summary>
    /// <remarks>
    /// Requires <see cref="AutomaticFailoverEnabled" />, which requires it in turn: quorum reads are served by elected leaders only. Part of
    /// the topology fingerprint like <see cref="AutomaticFailoverEnabled" />. The settings key is
    /// <c language="csharp">Squirix:Cluster:QuorumReadsEnabled</c>.
    /// </remarks>
    public bool QuorumReadsEnabled { get; set; }

    /// <summary>Gets or sets the maximum number of simultaneous dynamic slot transfers. Zero drains active intervals and pauses new work.</summary>
    public int RebalanceConcurrency { get; set; } = 1;

    /// <summary>Gets or sets the only Redis slot eligible for a diagnostic rebalance on its initial ownership epoch.</summary>
    public int? RebalanceDiagnosticSlot { get; set; }

    /// <summary>
    /// Gets or sets the replica factor. The default <c language="csharp">1</c> is for standalone startup.
    /// A dynamic cluster uses three to five data replicas and must match its genesis manifest.
    /// </summary>
    /// <remarks>
    /// A value greater than one activates replication. It requires persistence (see <see cref="UsePersistence" />), which
    /// <see cref="Validate()" /> checks, and at host startup also cluster mTLS material and the <see cref="ReplicationEnabled" />
    /// opt-in; startup is refused when any of them is missing. The first RF&gt;1 start records the replica count in the
    /// activated topology stamp of the data directory, and every later RF&gt;1 start on that directory refuses a different value.
    /// </remarks>
    public int ReplicaCount { get; set; } = 1;

    /// <summary>
    /// Gets or sets a value indicating whether the operator explicitly opts into RF&gt;1 replication.
    /// Default is <see langword="false" />: RF&gt;1 startup without the opt-in is refused.
    /// </summary>
    public bool ReplicationEnabled { get; set; }

    /// <summary>Gets or sets the binary cache endpoint. Use tcp for plain TCP or https for TLS.</summary>
    public Uri Uri { get; set; } = new("tcp://localhost:5001");

    /// <summary>Gets or sets a value indicating whether startup waits for journal recovery before serving traffic.</summary>
    public bool WaitForRecovery { get; set; } = true;

    internal EvictionOptions? Eviction { get; set; }

    internal string? SettingsFilePath { get; set; }

    /// <summary>Gets a value indicating whether startup requires the cluster catalog.</summary>
    internal bool UsesClusterCatalog =>
        GenesisManifestPath != null || Join != null || MetadataReplacement != null ||
        ReplicaCount > 1 || ReplicationEnabled || AutomaticFailoverEnabled || QuorumReadsEnabled;

    /// <summary>Validates the current configuration without throwing.</summary>
    /// <param name="errors">Validation errors when the method returns <see langword="false" />.</param>
    /// <returns><see langword="true" /> when configuration is valid.</returns>
    public bool TryValidate(out IReadOnlyList<string> errors) => TryValidateOptions(this, out errors);

    /// <summary>Enables journal/snapshot persistence for this node.</summary>
    /// <param name="dataDirectory">Optional data directory override.</param>
    public void UsePersistence(string? dataDirectory = null)
    {
        PersistenceEnabled = true;
        if (!string.IsNullOrWhiteSpace(dataDirectory))
            DataDirectory = dataDirectory;
    }

    /// <summary>Validates the current configuration and throws when a value is invalid.</summary>
    /// <exception cref="ArgumentException">Thrown when a configuration value is invalid.</exception>
    public void Validate() => Validate(this);

    /// <summary>Maps the options to the cluster topology the node host runs with, without validating them.</summary>
    /// <param name="options">Server options.</param>
    /// <returns>The cluster topology.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <see cref="Uri" /> is <see langword="null" />.</exception>
    internal static TopologyOptions BuildTopology(SquirixServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options.Uri);
        var uri = options.Uri;

        return new TopologyOptions(new ServerPeer { NodeId = options.NodeId, Uri = uri })
        {
            ClusterId = options.ClusterId,
            NodeId = options.NodeId,
            Uri = uri,
            ReplicaCount = options.ReplicaCount,
            ReplicationEnabled = options.ReplicationEnabled,
            AutomaticFailoverEnabled = options.AutomaticFailoverEnabled,
            QuorumReadsEnabled = options.QuorumReadsEnabled,
            RebalanceConcurrency = options.RebalanceConcurrency,
            RebalanceDiagnosticSlot = options.RebalanceDiagnosticSlot,
            ForwardConnectTimeout = options.ForwardConnectTimeout,
        };
    }

    internal static bool ContainsStaticTopology(JsonElement cluster)
    {
        foreach (var property in cluster.EnumerateObject())
        {
            if (string.Equals(property.Name, "Peers", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(property.Name, "VirtualNodes", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(property.Name, "ConfigurationGeneration", StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    private static bool TryValidateOptions(SquirixServerOptions options, out IReadOnlyList<string> errors)
    {
        ArgumentNullException.ThrowIfNull(options);

        var topology = BuildTopology(options);
        if (options.RebalanceConcurrency is < 0 or > CatalogTransferLedger.MaximumAttempts ||
            options.RebalanceDiagnosticSlot is < 0 or >= RedisHashSlot.Count)
        {
            errors = ["RebalanceConcurrency must be between 0 and 16 and RebalanceDiagnosticSlot must be between 0 and 16383."];
            return false;
        }

        var dynamicFailure = ValidateDynamicOptions(options);
        if (dynamicFailure != null)
        {
            errors = [dynamicFailure];
            return false;
        }

        var validated = options.UsesClusterCatalog ? LocalTopology(topology) : topology;
        if (!TopologyValidator.TryValidate(validated, options.PersistenceEnabled, options.DataDirectory, out errors))
            return false;

        var groupIdFailures = new List<string>();
        ReplicaGroupIdLimit.CollectFailures(groupIdFailures, topology);
        if (groupIdFailures.Count > 0)
        {
            errors = groupIdFailures;
            return false;
        }

        var sectionFailure = ValidateSections(options) ?? (options.Resp == null ? "Resp cannot be null." : options.Resp.Validate());
        if (sectionFailure != null)
        {
            errors = [sectionFailure];
            return false;
        }

        // Public options path does not carry mTLS material and does not enforce the replication opt-in:
        // the opt-in is a hosting activation concern evaluated by ReplicationActivationGuard at startup.
        var activationFailures = new List<string>();
        ReplicationActivationGuard.CollectFailures(activationFailures, options.ReplicaCount, options.PersistenceEnabled, null, true);
        if (activationFailures.Count == 0)
            return true;

        errors = activationFailures;
        return false;
    }

    private static TopologyOptions LocalTopology(TopologyOptions topology) =>
        new(new ServerPeer { NodeId = topology.NodeId, Uri = topology.Uri })
        {
            ClusterId = topology.ClusterId,
            NodeId = topology.NodeId,
            Uri = topology.Uri,
            ForwardConnectTimeout = topology.ForwardConnectTimeout,
        };

    private static string? ValidateDynamicOptions(SquirixServerOptions options) => options switch
    {
        { UsesClusterCatalog: false } => null,
        { PersistenceEnabled: false } => "Dynamic clustering requires persistence on a fresh or previously admitted volume.",
        { AutomaticFailoverEnabled: true, QuorumReadsEnabled: false } => TopologyValidator.AutomaticFailoverRequiresQuorumReads,
        { AutomaticFailoverEnabled: false, QuorumReadsEnabled: true } => TopologyValidator.QuorumReadsRequireAutomaticFailover,
        { ReplicationEnabled: false } or { AutomaticFailoverEnabled: false } or { QuorumReadsEnabled: false } =>
            "Dynamic clustering requires replication, automatic failover and quorum reads.",
        { ReplicaCount: < GenesisManifest.MetadataVoters or > TopologyConstraints.MaxReplicaCount } => "Dynamic data replicas require ReplicaCount between 3 and 5.",
        { GenesisManifestPath: not null, Join: not null } => "Choose explicit genesis or an existing cluster to join.",
        { Join: not null } when !Guid.TryParse(options.ClusterId, out var clusterId) || clusterId == Guid.Empty =>
            "Joining an existing cluster requires its nonempty ClusterId UUID.",
        { GenesisManifestPath.Length: 0 } => "GenesisManifestPath must identify the explicit genesis file when supplied.",
        { MetadataReplacement: { } replacement } when !replacement.IsValid() => "MetadataReplacement requires an operation ID and distinct node IDs.",
        _ => null,
    };

    private static string? ValidateSections(SquirixServerOptions options)
    {
        if (options.ExpirationSweepIntervalMilliseconds is 0 or < -1)
            return "ExpirationSweepIntervalMilliseconds must be -1 or a positive interval in milliseconds.";

        if (options.Backpressure == null)
            return "Backpressure cannot be null.";

        try
        {
            options.Backpressure.ToAdmissionOptions().Validate();
        }
        catch (InvalidOperationException ex)
        {
            return ex.Message;
        }

        return ValidateJournal(options.Journal) ??
               ForwardingCallPolicyDefaults.ValidateConnectTimeout(options.ForwardConnectTimeout) ??
               PrometheusEndpointOptionsValidator.ValidatePath(options.PrometheusMetricsEnabled, options.PrometheusMetricsPath);
    }

    private static string? ValidateJournal(SquirixServerJournalOptions? journal)
    {
        if (journal == null)
            return "Journal cannot be null.";

        try
        {
            journal.ToPersistenceOptions().Validate();
        }
        catch (InvalidOperationException ex)
        {
            return ex.Message;
        }

        return null;
    }

    private static void Validate(SquirixServerOptions options)
    {
        if (!options.TryValidate(out var errors))
            throw new ArgumentException(errors[0], nameof(options));
    }
}
