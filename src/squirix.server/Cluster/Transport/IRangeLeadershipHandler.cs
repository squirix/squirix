using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeLeadershipHandler
{
    Task<RangeLeadershipFrame?> ExecuteLeadershipAsync(string peer, RangeLeadershipFrame request, CancellationToken token);
}
