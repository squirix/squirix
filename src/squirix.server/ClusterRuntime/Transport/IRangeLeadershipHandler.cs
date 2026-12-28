using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.ClusterRuntime.Transport;

internal interface IRangeLeadershipHandler
{
    Task<RangeLeadershipFrame?> ExecuteLeadershipAsync(string peer, RangeLeadershipFrame request, CancellationToken token);
}
