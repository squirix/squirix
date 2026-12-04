using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Checks a native client's slot routing coordinates before a data operation can execute.</summary>
internal interface IClusterDirectAuthority
{
    /// <summary>Requires the current committed interval owner and term to be served by this node.</summary>
    /// <param name="cache">Canonical cache name.</param>
    /// <param name="key">The key of the operation.</param>
    /// <param name="routedGroup">The data group resolved by the cache router.</param>
    /// <param name="hint">The routing coordinates in the client request.</param>
    void EnsureLocal(string cache, string key, string routedGroup, in ClusterDirectHint hint);
}
