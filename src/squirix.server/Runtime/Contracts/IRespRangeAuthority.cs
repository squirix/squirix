using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Runtime.Contracts;

internal interface IRespRangeAuthority
{
    ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token);

    Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token);
}
