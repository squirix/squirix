using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Protects the persisted cluster identity against a different operator manifest.</summary>
[Category("Genesis")]
public sealed class DynamicGenesisProcessTests
{
    /// <summary>A persisted voter rejects a changed genesis and resumes the original epoch and data without seeds.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(120_000)]
    public Task ChangedManifestCannotRebootstrap(CancellationToken token) => DynamicProcessScenario.RunAsync(3, DynamicProcessScenario.Scenario.ConflictingGenesis, token);

    /// <summary>Restarts after local identity publication and after metadata commit while the range map remains unpublished.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(130_000)]
    public Task RestartsAtGenesisPublicationBoundaries(CancellationToken token) => DynamicProcessScenario.RunAsync(5, DynamicProcessScenario.Scenario.GenesisPublication, token);
}
