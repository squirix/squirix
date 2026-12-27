using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.ChaosTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Kills the target leader after its first key and recovers its own journal after failover.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashApplyingVoterAlone(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(5, true, ChildFilter(), token);

    /// <summary>Kills only the sealing leader while four RF5 voters stay online.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashSealingVoterAlone(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(5, false, ChildFilter(), token);
}
