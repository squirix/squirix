using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Runtime.Contracts;

internal interface IRespRangeAuthority
{
    Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token);

    ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token);
}
