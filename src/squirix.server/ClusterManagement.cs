using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;

namespace Squirix.Server;

/// <summary>Reads the dynamic cluster attached to one running server.</summary>
public sealed class ClusterManagement
{
    private readonly SquirixServer.ApplicationHandle _handle;

    internal ClusterManagement(SquirixServer.ApplicationHandle handle)
    {
        _handle = handle;
    }

    /// <summary>Reads one catalog revision and local replica observations. Confirmation applies only to catalog facts.</summary>
    /// <param name="query">Optional identity and consistency requirements. The default reads local state without contacting peers.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A result whose <see cref="ClusterTopologyResult.Topology"/> is populated only on success. A quorum read never falls back to local state.</returns>
    public async Task<ClusterTopologyResult> GetTopologyAsync(ClusterTopologyQuery? query = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_handle.FindPlacement() is not { } placement)
            return new ClusterTopologyResult(ClusterReadStatus.DynamicClusterDisabled);

        try
        {
            return await placement.ReadTopologyAsync(query, cancellationToken).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new ClusterTopologyResult(ClusterReadStatus.QuorumUnavailable);
        }
    }
}
