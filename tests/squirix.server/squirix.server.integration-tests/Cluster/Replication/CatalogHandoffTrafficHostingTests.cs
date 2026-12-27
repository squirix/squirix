using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.IntegrationTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Server.IntegrationTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks traffic, receipts, and retry behavior during a range handoff.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogHandoffTrafficHostingTests : NodeIntegrationTestBase
{
    /// <summary>Replay a lost batch reply on the elected leader without deleting either replacement value.</summary>
    /// <param name="replicas">Number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(90_000)]
    public Task AtomicRetrySurvivesElection(int replicas, CancellationToken token) => TrafficScenarios.AtomicRetryAsync(replicas, token);

    /// <summary>Check a SET outside the leader clock window, including a request forwarded by another voter.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(90_000)]
    public Task ClockSkewRefusesSetBeforeAppend(CancellationToken token) => TrafficScenarios.WindowRefusalAsync(token);

    /// <summary>Retirement survives snapshot recovery and a previously valid stamp cannot serve hits or misses.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task CompactedRetirementRejectsStaleMirror(CancellationToken token) => TrafficScenarios.StaleMirrorAsync(token);

    /// <summary>Activate two ranges on one target in reverse seal order and verify durable neighboring writes.</summary>
    /// <param name="reverse">Swap the two sources.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(120_000)]
    public Task DelayedActivationKeepsNeighborReceipts(bool reverse, CancellationToken token) => TrafficScenarios.NeighborReceiptsAsync(reverse, token);

    /// <summary>Check both protocols on a published prefix, frozen middle and writable suffix, then reverse the move.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task FrozenIntervalRefusesLiveTraffic(CancellationToken token) => TrafficScenarios.FrozenIntervalAsync(token);

    /// <summary>A frozen prefix rejects Native and RESP while the remaining interval still accepts writes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task FrozenRangeRefusesLiveTraffic(CancellationToken token) => TrafficScenarios.FrozenRangeAsync(token);

    /// <summary>Replace the catalog leader after deciding the merge and before publishing it.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(60_000)]
    public Task MergeFenceSurvivesCatalogElection(CancellationToken token) => TrafficScenarios.GeometryElectionAsync(token);

    /// <summary>Change the catalog leader after both writes and verify neighboring receipts through restart.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task NeighborReceiptsSurviveCatalogElection(CancellationToken token) => TrafficScenarios.NeighborElectionAsync(token);

    /// <summary>Rechecks authority for every queued batch operation.</summary>
    /// <param name="demote">Whether to demote the current leader.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(40_000)]
    public Task QueuedBatchRechecksEveryAuthority(bool demote, CancellationToken token) => TrafficScenarios.BatchAuthorityAsync(demote, token);

    /// <summary>Move only the frozen member after the queued deletion loses its authority.</summary>
    /// <param name="replicas">Voting replica count.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(90_000)]
    public Task QueuedBatchSurvivesPartialMove(int replicas, CancellationToken token) => TrafficScenarios.PartialMoveAsync(replicas, token);

    /// <summary>Use real encoded values and receipts to locate the first byte-limited frontier.</summary>
    /// <param name="payloadKiB">Encoded entry payload size before framing and receipts.</param>
    /// <param name="expected">Exact number of tuples in the first batch.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(1024, 6)]
    [Arguments(1000, 7)]
    [Timeout(90_000)]
    public Task RangePlannerBoundsEncodedValues(int payloadKiB, int expected, CancellationToken token) => TrafficScenarios.PlanAsync(payloadKiB, expected, token);

    /// <summary>Keep conditional results, atomic deletes, isolated expiry and scan revisions across both ownership changes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task RangeTrafficSurvivesRoundTrip(CancellationToken token) => TrafficScenarios.RoundTripAsync(token);

    /// <summary>Elect a different metadata leader between the confirmed writes and the reservation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task ReservationFollowsCatalogElection(CancellationToken token) => TrafficScenarios.ElectionBeforeReserveAsync(token);

    /// <summary>Refuse a scan on a data leader behind the catalog fence, then verify the complete page after catch-up.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task RestoredScanRequiresCurrentCatalog(CancellationToken token) => TrafficScenarios.LaggingScanAsync(token);

    /// <summary>Checks register continuity and fencing across both geometry transitions on live voters.</summary>
    /// <param name="replicas">Number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task SplitAndMergeFenceRegisters(int replicas, CancellationToken token) => TrafficScenarios.GeometryAsync(replicas, token);
}
