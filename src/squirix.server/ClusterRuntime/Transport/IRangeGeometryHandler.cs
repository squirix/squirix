using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.ClusterRuntime.Transport;

internal interface IRangeGeometryHandler
{
    Task<RangeGeometryFrame?> ExecuteGeometryAsync(string peer, RangeGeometryFrame request, CancellationToken token);
}
