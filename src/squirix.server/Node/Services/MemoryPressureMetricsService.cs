using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Composition;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Observability;

namespace Squirix.Server.Node.Services;

/// <summary>
/// Registers this node's memory pressure metrics with the host-scoped meter and removes registration on shutdown
/// so tests and short-lived hosts do not leave stale metrics sources.
/// </summary>
[Immutable]
internal sealed class MemoryPressureMetricsService : INodeService
{
    private readonly MemoryPressureMetrics _metrics;
    private readonly MetricRegistration _registration;

    internal MemoryPressureMetricsService(TopologyOptions cluster, IMemoryUsageAccounting accounting, IMemoryPressureStateEvaluator evaluator, MemoryPressureMetrics metrics)
    {
        _metrics = metrics;
        _registration = new MetricRegistration(cluster.NodeId, accounting, evaluator);
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _metrics.Register(_registration);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken)
    {
        _metrics.Unregister(_registration);
        return Task.CompletedTask;
    }
}
