using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Verifies recovery when the admitted data leader loses its activated group's local storage.</summary>
public sealed class DynamicDiskProcessTests
{
    /// <summary>The joined leader's missing group is rebuilt from the surviving quorum without its old disk image.</summary>
    /// <param name="replicas">The number of data voters per group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(180_000)]
    public Task ActivatedGroupRecoversAfterDiskLoss(int replicas, CancellationToken token) =>
        DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.ActiveDiskLoss, token);
}
