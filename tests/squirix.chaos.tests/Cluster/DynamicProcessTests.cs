using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Fixtures.ProcessHosting;
using TUnit.Core;
using static Squirix.ChaosTests.Cluster.DynamicProcessScenario;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Exercises the exported SDK and disk-backed dynamic nodes through real child-process listeners.</summary>
[Property("Suite", "DynamicProcess")]
[Explicit]
[ParallelLimiter<ProcessClusterLimit>]
public sealed class DynamicProcessTests
{
    /// <summary>Verifies range restoration and two elections after RF3 learner promotion.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Category("LinuxHandoff")]
    [Timeout(165_000)]
    public Task CandidateRestoresMovedRangeRf3(CancellationToken token) => RunAsync(3, Scenario.JoinAndTargetLoss, token);

    /// <summary>Verifies range restoration and two elections after RF5 learner promotion.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Category("LinuxHandoff")]
    [Timeout(165_000)]
    public Task CandidateRestoresMovedRangeRf5(CancellationToken token) => RunAsync(5, Scenario.JoinAndTargetLoss, token);

    /// <summary>Three data voters continue serving the committed map when only two of the five metadata voters survive.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(140_000)]
    public Task CatalogQuorumLossFencesAdmission(CancellationToken token) => RunAsync(5, Scenario.MetadataQuorumLoss, token);

    /// <summary>A warmed client reads the confirmed value after losing its seed and serving primary in one process kill.</summary>
    /// <param name="replicaCount">The number of data members per group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(100_000)]
    public Task ClientRecoversAfterSeedAndLeaderExit(int replicaCount, CancellationToken token) => RunAsync(replicaCount, Scenario.SeedAndLeaderLoss, token);

    /// <summary>Live catalog voters admit a node while the original data voters cannot serve a read.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(140_000)]
    public Task DataQuorumLossKeepsCatalogAdmission(CancellationToken token) => RunAsync(5, Scenario.DataQuorumLoss, token);

    /// <summary>Checks RF3 client histories during range handoff and abrupt target-leader exit.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Category("LinuxHandoff")]
    [Timeout(210_000)]
    public Task RegisterHandoffKeepsLegalHistoryRf3(CancellationToken token) => RunAsync(3, Scenario.RegisterHandoff, token);

    /// <summary>Checks RF5 client histories during range handoff and abrupt target-leader exit.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Category("LinuxHandoff")]
    [Timeout(210_000)]
    public Task RegisterHandoffKeepsLegalHistoryRf5(CancellationToken token) => RunAsync(5, Scenario.RegisterHandoff, token);

    /// <summary>Checks RF3 RESP reads and writes across range publication and leader loss.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Category("LinuxHandoff")]
    [Timeout(180_000)]
    public Task RespClientRecoversAfterRangeMoveRf3(CancellationToken token) => RunAsync(3, Scenario.RespHandoff, token);

    /// <summary>Checks RF5 RESP reads and writes across range publication and leader loss.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Category("LinuxHandoff")]
    [Timeout(180_000)]
    public Task RespClientRecoversAfterRangeMoveRf5(CancellationToken token) => RunAsync(5, Scenario.RespHandoff, token);
}
