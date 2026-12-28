using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.IntegrationTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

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

    /// <summary>Lose a successful compare reply and retry after a target election while a neighboring slot stays fenced.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public Task CompareRetrySurvivesTargetElection(int replicas, CancellationToken token) => RaceScenarios.CompareRetryAsync(replicas, token);

    /// <summary>Stops both owners at the same witnessed write boundary on opposite sides of a transfer.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="cut">The boundary at which to stop the leader.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="System.ArgumentOutOfRangeException">The cut is unknown.</exception>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3, "append")]
    [Arguments(3, "commit")]
    [Arguments(3, "reply")]
    [Arguments(5, "append")]
    [Arguments(5, "commit")]
    [Arguments(5, "reply")]
    [Timeout(120_000)]
    public Task HandoffWriteCut(int replicas, string cut, CancellationToken token)
    {
        var schedule = cut switch
        {
            "append" => ParallelSchedule.AppendCut,
            "commit" => ParallelSchedule.CommitCut,
            "reply" => ParallelSchedule.ReplyCut,
            _ => throw new System.ArgumentOutOfRangeException(nameof(cut)),
        };
        return ParallelSlots.VerifyAsync(replicas, false, false, schedule, token);
    }

    /// <summary>Restores one decision after a prepared commit and a competing abort cross a metadata election.</summary>
    /// <param name="abortFirst">Whether the newly elected authority accepts abort before the delayed commit is delivered.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(true)]
    [Arguments(false)]
    [Timeout(155_000)]
    public Task CompetingDecisionsSurviveElection(bool abortFirst, CancellationToken token) => RaceScenarios.ElectionAsync(abortFirst, token);

    /// <summary>Neither observed nor lost replies allow a deleted conditional create to be replayed as a fresh mutation.</summary>
    /// <param name="replicas">Number of data voters.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public Task DeletedCreateSurvivesReceiptCollection(int replicas, CancellationToken token) => RaceScenarios.CollectionAsync(replicas, token);

    /// <summary>Refuses capture until the elected source applies the acknowledged write and its committed fence.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(170_000)]
    public Task ElectedSourceWaitsForAppliedFreeze(CancellationToken token) => RaceScenarios.PromoteAsync(token);

    /// <summary>Only the first overlapping proposal may drive the data groups after a metadata election.</summary>
    /// <param name="replicas">Data voters per group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(40_000)]
    public Task OverlapSurvivesCatalogElection(int replicas, CancellationToken token) => RaceScenarios.OverlapAsync(replicas, token);

    /// <summary>Replaces an uncommitted source index in a new term, then moves the range without acknowledging the displaced operation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(170_000)]
    public Task QueuedWriteCannotAcknowledgeReusedIndex(CancellationToken token) => RaceScenarios.DisplaceAsync(token);

    /// <summary>Resume the exact reserved range after the initial catalog leader loses its tenure.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(120_000)]
    public Task ReleaseContinuesAfterCatalogElection(CancellationToken token) => ReleaseAcrossElectionAsync(token);

    /// <summary>Exports a committed mutation only after the source has applied it and frozen the interval.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(170_000)]
    public Task FreezeWaitsForCommittedWriteApply(CancellationToken token) => RaceScenarios.ApplyAsync(token);

    /// <summary>Quorum-confirmed hit-and-miss lookups cannot outlive the source's serving generation.</summary>
    /// <param name="replicas">Data voters per group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(40_000)]
    public Task LookupCannotCrossSourceRevocation(int replicas, CancellationToken token) => RaceScenarios.RevocationAsync(replicas, token);
}
