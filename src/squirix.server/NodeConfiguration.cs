using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Storage;

namespace Squirix.Server;

internal static class NodeConfiguration
{
    internal static async Task ConfigureNodeAsync(
        NodeServices services,
        SquirixServerOptions options,
        Action<CompositionArgs>? configureComposition,
        CancellationToken cancellationToken)
    {
        var persistenceOptions = ResolvePersistenceOptions(options);
        var (genesis, joined) = await CatalogHosting.ReadStartupIdentityAsync(options, persistenceOptions, cancellationToken).ConfigureAwait(false);
        await ServerHostingComposition.ConfigureBuilderAsync(
            services,
            Configurator.ToClusterConfig(options),
            args =>
            {
                args.AuthorizeClusterCommand = options.AuthorizeClusterCommand;
                args.AuthorizeClusterRead = options.AuthorizeClusterRead;
                args.EnableClusterEvents = options.EnableClusterEvents;
                args.DynamicGenesis = genesis;
                args.DynamicJoin = options.Join;
                args.DynamicJoinReceipt = joined;
                if (options.MetadataReplacement is { } replacement)
                {
                    var clusterId = genesis?.ClusterId ?? joined?.Manifest.ClusterId ?? Guid.Parse(options.ClusterId);
                    args.MetadataReplacement = new CatalogLearnerPlan(replacement.OperationId, clusterId, replacement.CandidateNodeId, replacement.ReplacedNodeId);
                }

                args.Eviction = options.Eviction;
                if (options.ExpirationSweepIntervalMilliseconds > 0)
                    args.ExpirationSweepInterval = TimeSpan.FromMilliseconds(options.ExpirationSweepIntervalMilliseconds);
                args.RespUri = options.Resp.ToListenUri(options.Uri);
                args.SettingsFilePath = options.SettingsFilePath;
                args.WaitForRecovery = options.WaitForRecovery;
                args.PersistenceOptions = persistenceOptions;
                args.BackpressureOptions = options.Backpressure.ToAdmissionOptions();
                args.MemoryAccountingEnabled = options.MemoryAccountingEnabled;
                args.MetricsEnabled = options.MetricsEnabled;
                args.PrometheusMetricsOptions = new PrometheusMetricsEndpointOptions
                {
                    Enabled = options.PrometheusMetricsEnabled,
                    Path = options.PrometheusMetricsPath,
                };
                configureComposition?.Invoke(args);
            },
            cancellationToken).ConfigureAwait(false);
    }

    private static PersistenceOptions? ResolvePersistenceOptions(SquirixServerOptions options)
    {
        if (!options.PersistenceEnabled)
            return null;

        var opt = options.Journal.ToPersistenceOptions();
        return options.UsesClusterCatalog || !string.IsNullOrWhiteSpace(options.DataDirectory) ? opt with { DataDir = Configurator.ResolveEffectiveDataDirectory(options) } : opt;
    }
}
