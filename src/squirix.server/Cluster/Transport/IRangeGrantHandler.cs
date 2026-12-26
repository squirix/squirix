using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeGrantHandler
{
    Task<RangeGrantFrame?> ExecuteGrantAsync(string peer, RangeGrantFrame request, CancellationToken token);
}
