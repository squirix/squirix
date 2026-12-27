using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Replays the interrupted RF3 voter after the remaining majority has taken over.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashApplyingVoterAloneRf3(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(3, true, ChildFilter(), token);

    /// <summary>Recovers a sealed transfer on the two remaining RF3 voters without the sealing disk.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashSealingVoterAloneRf3(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(3, false, ChildFilter(), token);
}
