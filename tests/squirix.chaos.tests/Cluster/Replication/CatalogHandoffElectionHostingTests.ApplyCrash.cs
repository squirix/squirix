using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Restarts from a committed activation interrupted between its two physical writes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashDuringTargetApply(CancellationToken token) => FullRestart.RangeRestart.RunAsync(ChildFilter(), FullRestart.RangeRestart.CrashStage.TargetApply, token);
}
