using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.ClusterRuntime.Transport;

internal interface IRangeHandoffHandler
{
    Task<RangePeerFrame?> ExecuteRangeAsync(string peer, RangePeerFrame request, CancellationToken token);
}
