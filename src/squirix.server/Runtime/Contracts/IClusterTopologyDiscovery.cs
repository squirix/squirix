using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Reads an admitted node's view of the committed dynamic topology.</summary>
internal interface IClusterTopologyDiscovery
{
    bool UsesRangeMap => false;

    Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken);
}
