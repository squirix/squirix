using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Kills every voter after the published target acknowledges a write and before the source retires.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(150_000)]
    public Task CrashDuringPublishedCleanup(CancellationToken token) =>
        FullRestart.RangeRestart.RunAsync(ChildFilter(), FullRestart.RangeRestart.CrashStage.PublishedCleanup, token);

    /// <summary>Restarts the surviving voters after a crash between the durable decision and activation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(150_000)]
    public Task CrashWithoutSealingVolume(CancellationToken token) =>
        FullRestart.RangeRestart.RunAsync(ChildFilter(), FullRestart.RangeRestart.CrashStage.SealingVolumeLost, token);

    private static string ChildFilter([CallerMemberName] string scenario = "") => $"/*/*/{nameof(CatalogHandoffElectionHostingTests)}/{scenario}";
}
