using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

internal interface IRespRangeAuthority
{
    bool UsesRanges { get; }

    ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token);

    Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token);
}

internal readonly record struct RespRangeRoute(string? Destination, ClusterDirectHint Hint);
