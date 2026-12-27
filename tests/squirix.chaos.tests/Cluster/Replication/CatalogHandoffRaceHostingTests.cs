using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.ChaosTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks competing catalog decisions and concurrent operations during a range handoff.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogHandoffRaceHostingTests : NodeIntegrationTestBase
{
    /// <summary>Delivers a competing decision to a new catalog leader after the old host stops with a sealed target.</summary>
    /// <param name="abortFirst">Whether the first decision on the successor aborts the attempt.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(120_000)]
    public Task CompetingDecisionsSurviveCatalogExit(bool abortFirst, CancellationToken token) => RaceScenarios.CatalogExitAsync(abortFirst, token);

    /// <summary>A staged activation must not replace newer neighboring data or receipts on the same target.</summary>
    /// <param name="replicas">Number of voters in each data group.</param>
    /// <param name="reverse">Delay the second slot instead of the first.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3, false)]
    [Arguments(3, true)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    [Timeout(150_000)]
    public Task DelayedPublishKeepsNeighborWrites(int replicas, bool reverse, CancellationToken token) => RaceScenarios.DelayedPublishAsync(replicas, reverse, token);

    /// <summary>Stops a data leader after sealing but before deciding and restores the winner after a seedless restart.</summary>
    /// <param name="source">Whether to stop the source instead of the target.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(120_000)]
    public Task SealedAttemptSurvivesDataLeaderExit(bool source, CancellationToken token) => RaceScenarios.ParticipantExitAsync(source, token);
}
