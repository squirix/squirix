using System.Diagnostics.Metrics;
using Squirix.Server.Attributes;

namespace Squirix.Server.Node.Observability;

/// <summary>Counts actual direct requests and server forwarding attempts for point operations.</summary>
[Immutable]
internal sealed class OwnerRouteMetrics
{
    internal OwnerRouteMetrics(Meter? meter)
    {
        DirectRequests = meter?.CreateCounter<long>("squirix_native_direct_requests_total", "{request}", "Native point requests carrying direct cluster coordinates");
        OwnerForwards = meter?.CreateCounter<long>("squirix_owner_forwards_total", "{forward}", "Logical point operations sent to another node");
        DirectRequests?.Add(0);
        OwnerForwards?.Add(0);
    }

    internal Counter<long>? DirectRequests { get; }
    internal Counter<long>? OwnerForwards { get; }
}
