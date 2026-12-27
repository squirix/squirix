using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Cluster.Transport;

internal interface IRangeRetirementHandler
{
    Task<RangeRetirementFrame?> ExecuteRetirementAsync(string peer, RangeRetirementFrame request, CancellationToken token);
}
