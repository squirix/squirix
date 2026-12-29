using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.ClusterRuntime.Transport;

internal interface IRangeRetirementHandler
{
    Task<RangeRetirementFrame?> ExecuteRetirementAsync(string peer, RangeRetirementFrame request, CancellationToken token);
}
