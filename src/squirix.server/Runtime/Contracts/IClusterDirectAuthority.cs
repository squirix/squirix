using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Checks a native client's slot routing coordinates before a data operation can execute.</summary>
internal interface IClusterDirectAuthority
{
    /// <summary>Requires the current committed interval owner and term to be served by this node.</summary>
    /// <param name="cache">Canonical cache name.</param>
    /// <param name="key">The key of the operation.</param>
    /// <param name="routedGroup">The data group resolved by the cache router.</param>
    /// <param name="hint">The routing coordinates in the client request.</param>
    /// <param name="token">Cancels remote leader discovery.</param>
    /// <returns>A completed check only when this node can serve the request.</returns>
    ValueTask EnsureLocalAsync(string cache, string key, string routedGroup, ClusterDirectHint hint, CancellationToken token);
}
