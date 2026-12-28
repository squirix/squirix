using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Rehearses the documented RF3 deployment and client checks.</summary>
[NotInParallel]
[Explicit]
[Category("Deployment")]
public sealed class DynamicDocumentationTests
{
    /// <summary>Both protocols retain their confirmed writes across a fourth node joining and a new range leader being elected.</summary>
    /// <param name="token">The test cancellation token.</param>
    /// <returns>The deployment and verification task.</returns>
    [Test]
    [Timeout(55_000)]
    public Task DocumentedBootstrapAndFailover(CancellationToken token) => DynamicProcessScenario.RunAsync(3, DynamicProcessScenario.Scenario.Documentation, token);
}
