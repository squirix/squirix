using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;

namespace Squirix.PerformanceTests.Cluster;

/// <summary>Measures handoff and recovery on disk-backed clusters after the target leader exits.</summary>
[Explicit]
[NotInParallel]
public sealed class HandoffPerformanceTests
{
    /// <summary>Measures Native recovery and verifies the histories captured around the cold restart.</summary>
    /// <param name="replicas">The number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Category("NativeHandoff")]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(210_000)]
    public Task MeasureNativeRecovery(int replicas, CancellationToken token) =>
        DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.RegisterHandoff, token);

    /// <summary>Measures RESP request routing and time to the first successful read.</summary>
    /// <param name="replicas">The number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Category("RespHandoff")]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(180_000)]
    public Task MeasureRespRecovery(int replicas, CancellationToken token) =>
        DynamicProcessScenario.RunAsync(replicas, DynamicProcessScenario.Scenario.RespHandoff, token);
}
