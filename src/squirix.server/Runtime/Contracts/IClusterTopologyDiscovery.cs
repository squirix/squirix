using System.Threading;
using System.Threading.Tasks;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Reads an admitted node's view of the committed dynamic topology.</summary>
internal interface IClusterTopologyDiscovery
{
    Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken);
}
