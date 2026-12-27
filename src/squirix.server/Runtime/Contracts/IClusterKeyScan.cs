using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Serves a cluster scan revision fence or one owner-local page.</summary>
internal interface IClusterKeyScan
{
    ValueTask<ClusterScanResponse> ReadAsync(ClusterScanRequest request, CancellationToken cancellationToken);
}
