using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.ChaosTests.Cluster.DynamicMetadataReplacementScenario;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Runs the public host's metadata replacement and seedless recovery with independent OS processes.</summary>
[NotInParallel]
[Explicit]
[Category("MetadataReplacement")]
public sealed class DynamicMetadataReplacementTests
{
    /// <summary>With only one original metadata voter alive the replacement admits peers before and after their abrupt restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task ReplacedMetadataVoterKeepsAdmission(CancellationToken token) =>
        DynamicProcessScenario.RunAsync(Replicas, DynamicProcessScenario.Scenario.MetadataReplacement, token);
}
