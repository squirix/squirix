using System;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks scan refusal details independently of leader election.</summary>
public sealed class CatalogKeyScanTests
{
    /// <summary>Missing maps, lag and expired cursors must produce distinct refusals.</summary>
    /// <exception cref="InvalidOperationException">An invalid scan was accepted.</exception>
    [Test]
    public async Task ScanRefusalsPreserveRevisionFence()
    {
        var cluster = Guid.NewGuid();
        var request = new ClusterScanRequest { ClusterId = cluster.ToString("N"), Revision = 8 };
        var empty = new CatalogCheckpoint(cluster, 7, null);
        var ready = empty with
        {
            Ranges = new RangeCatalogState(
                7,
                [new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1)],
                new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])),
        };
        await RefusedAsync(null, FrameStatus.Unavailable, ClusterScanContract.CatalogNotReadyDetail);
        await RefusedAsync(empty, FrameStatus.Unavailable, ClusterScanContract.CatalogNotReadyDetail);
        await RefusedAsync(ready, FrameStatus.Unavailable, ClusterScanContract.CatalogRevisionBehindDetail);
        await RefusedAsync(ready with { Revision = 9 }, FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail);
        await RefusedAsync(ready with { ClusterId = Guid.NewGuid() }, FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail);
        var current = ready with { Revision = 8 };
        _ = await Assert.That(CatalogKeyScan.RequireRevision(current, request)).IsSameReferenceAs(current);
        return;

        async Task RefusedAsync(CatalogCheckpoint? state, FrameStatus status, string detail)
        {
            try
            {
                _ = CatalogKeyScan.RequireRevision(state, request);
            }
            catch (ServerCallException error)
            {
                _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((status, detail));
                return;
            }

            throw new InvalidOperationException($"Expected scan refusal: {detail}");
        }
    }
}
