using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeGeometryHandler
{
    Task<RangeGeometryFrame?> ExecuteGeometryAsync(string peer, RangeGeometryFrame request, CancellationToken token);
}
