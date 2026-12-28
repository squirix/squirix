using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Transfers and reads a populated range whose acknowledged data exceed a closed group snapshot.</summary>
public sealed class DynamicLargeTransferTests
{
    /// <summary>Every large value and deadline survives bounded range movement and physical target-leader loss.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(720_000)]
    public Task MovesMoreThanClosedSnapshotSize(CancellationToken token) => DynamicProcessScenario.RunLargeTransferAsync(token);
}
