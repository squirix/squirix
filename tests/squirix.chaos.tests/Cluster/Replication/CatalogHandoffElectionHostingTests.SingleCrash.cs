using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Kills the target leader after its first key and recovers its own journal after failover.</summary>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashApplyingVoterAlone(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(5, true, ChildFilter(), token);

    /// <summary>Kills only the sealing leader while four RF5 voters stay online.</summary>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashSealingVoterAlone(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(5, false, ChildFilter(), token);

    /// <summary>Replays the interrupted RF3 voter after the remaining majority has taken over.</summary>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashApplyingVoterAloneRf3(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(3, true, ChildFilter(), token);

    /// <summary>Recovers a sealed transfer on the two remaining RF3 voters without the sealing disk.</summary>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task CrashSealingVoterAloneRf3(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(3, false, ChildFilter(), token);
}
