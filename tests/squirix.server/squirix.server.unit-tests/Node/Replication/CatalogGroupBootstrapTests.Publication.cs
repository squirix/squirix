using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class CatalogGroupBootstrapTests
{
    /// <summary>Publication survives a restart and only its exact receipt can complete cleanup.</summary>
    /// <param name="prefix">Whether this interval is a prefix rather than the complete range.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PublicationSurvivesUntilCleanup(bool prefix, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-pending-cleanup");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Pair, token);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var change = BootstrapLog.Move(70) with { Through = prefix ? BootstrapLog.Boundary() : null };
        var publish = new RangeCatalogCommand(RangeCatalogAction.Publish, 11, change, Decision: 10, Applied: new HandoffLogPosition(34, 7));
        await PublishAsync(directory, genesis, store, change, publish, token);

        var restarted = new CatalogCheckpointStore(directory, rangeFormat: true);
        var restored = (await restarted.ReadAsync(token))!;
        await CheckDecisionAsync(restored, change, 7, 10, 12);
        await using var resumed = Open(directory, CatalogLogCommand.GroupId);
        await resumed.OpenAsync(token);
        await BootstrapLog.AppendRangeAsync(resumed, 13, publish with { ExpectedRevision = 12 }, token);
        await BootstrapLog.AppendRangeAsync(resumed, 14, publish with { ExpectedRevision = 13, Applied = new HandoffLogPosition(35, 7) }, token);
        await BootstrapLog.AppendRangeAsync(
            resumed,
            15,
            new RangeCatalogCommand(RangeCatalogAction.Release, 14, change, Decision: 11, Cleanup: new HandoffLogPosition(30, 4)),
            token);
        await BootstrapLog.AppendRangeAsync(resumed, 16, new RangeCatalogCommand(RangeCatalogAction.Abort, 15, change), token);
        await BootstrapLog.AppendRangeAsync(resumed, 17, new RangeCatalogCommand(RangeCatalogAction.Reserve, 16, BootstrapLog.Move(72)), token);
        _ = await resumed.AdvanceCommitAsync(17, token);
        var blocked = (await restarted.ReplayCommittedAsync(resumed, genesis, token))!;
        await CheckDecisionAsync(blocked, change, 7, 10, 12);
        _ = await Assert.That(blocked.Ranges!.Routes[0]).IsEqualTo(prefix ? Parent : change.Successors[0]);
        _ = await Assert.That(RangeDecisionLedger.Uses(blocked, Group.GroupId)).IsTrue();

        await BootstrapLog.AppendRangeAsync(
            resumed,
            18,
            new RangeCatalogCommand(RangeCatalogAction.Release, 17, change, Decision: 10, Cleanup: new HandoffLogPosition(30, 4)),
            token);
        _ = await resumed.AdvanceCommitAsync(18, token);
        var cleaned = (await restarted.ReplayCommittedAsync(resumed, genesis, token))!;
        await CheckDecisionAsync(cleaned, change, 7, 10, 12, 18);
        _ = await Assert.That(cleaned.Ranges!.Routes[0]).IsEqualTo(prefix ? Parent : change.Successors[0]);
        _ = await Assert.That(cleaned.Ranges.Metadata.Overlays.Length).IsEqualTo(prefix ? 1 : 0);
        if (prefix)
            _ = await Assert.That(cleaned.Ranges.Metadata.Overlays[0]).IsEqualTo(RangeBatchLedger.Overlay(cleaned.Ranges.Metadata.Decisions[0]));
        var next = prefix
            ? BootstrapLog.Move(72) with { After = change.Through }
            : new RangeChange(Id(74), Id(75), 1, 1, change.Successors, [Parent with { Id = Id(76), Epoch = 3 }]);
        await BootstrapLog.AppendRangeAsync(resumed, 19, new RangeCatalogCommand(RangeCatalogAction.Reserve, 18, next), token);
        _ = await resumed.AdvanceCommitAsync(19, token);
        var continued = (await restarted.ReplayCommittedAsync(resumed, genesis, token))!;
        _ = await Assert.That(continued.Ranges!.Metadata.Decisions[1].Reservation).IsEqualTo(19UL);
        _ = await Assert.That(continued.Ranges.Metadata.Decisions[1].Change.SameAs(next)).IsTrue();
    }

    private static async Task CheckDecisionAsync(CatalogCheckpoint checkpoint, RangeChange change, ulong reserved, ulong committed, ulong published, ulong released = 0)
    {
        var records = checkpoint.Ranges!.Metadata.Decisions;
        _ = await Assert.That(records.Length).IsEqualTo(1);
        var actual = records[0];
        _ = await Assert.That(actual.Change.SameAs(change)).IsTrue();
        _ = await Assert.That(actual).IsEqualTo(
            new RangeDecision(
                actual.Change,
                reserved,
                Barrier,
                Ready,
                Digest,
                committed,
                Applied: published == 0 ? null : new HandoffLogPosition(34, 7),
                Published: published,
                Cleanup: released == 0 ? null : new HandoffLogPosition(30, 4),
                Released: released,
                DecisionTerm: 1,
                PublicationTerm: published == 0 ? 0UL : 1UL));
    }

    private static async Task PublishAsync(
        string directory,
        CatalogGenesisFile genesis,
        CatalogCheckpointStore store,
        RangeChange change,
        RangeCatalogCommand publish,
        CancellationToken token)
    {
        await using var log = Open(directory, CatalogLogCommand.GroupId);
        await BootstrapLog.PrepareServingMapAsync(log, genesis, token);
        await BootstrapLog.AppendRangeAsync(log, 7, new RangeCatalogCommand(RangeCatalogAction.Reserve, 6, change), token);
        await BootstrapLog.AppendRangeAsync(log, 8, new RangeCatalogCommand(RangeCatalogAction.Reserve, 7, BootstrapLog.Move(72)), token);
        await BootstrapLog.AppendRangeAsync(log, 9, publish with { ExpectedRevision = 8 }, token);
        await BootstrapLog.AppendRangeAsync(log, 10, new RangeCatalogCommand(RangeCatalogAction.Commit, 9, change, Barrier, Ready, Digest), token);
        await BootstrapLog.AppendRangeAsync(log, 11, publish with { ExpectedRevision = 10, Applied = Ready }, token);
        _ = await log.AdvanceCommitAsync(11, token);
        var decided = (await store.ReplayCommittedAsync(log, genesis, token))!;
        await CheckDecisionAsync(decided, change, 7, 10, 0);
        await BootstrapLog.AppendRangeAsync(log, 12, publish, token);
        _ = await log.AdvanceCommitAsync(12, token);
        var published = (await store.ReplayCommittedAsync(log, genesis, token))!;
        await CheckDecisionAsync(published, change, 7, 10, 12);
        RejectPublicationRollback(decided, published, publish);
    }

    private static void RejectPublicationRollback(CatalogCheckpoint decided, CatalogCheckpoint published, RangeCatalogCommand publish)
    {
        CatalogCheckpoint[] changed =
        [
            decided with { Revision = 13 },
            RangeDecisionLedger.Apply(decided, publish with { Applied = new HandoffLogPosition(35, 7) }, 12, 1) with { Revision = 13 },
            RangeDecisionLedger.Apply(decided, publish, 13, 1),
        ];
        foreach (var forged in changed)
        {
            forged.Validate();
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((published, forged), static state => state.published.ValidateSuccessor(state.forged));
        }

        var ranges = published.Ranges!;
        var record = ranges.Metadata.Decisions[0];
        RangeDecision[] malformed =
        [
            record with { Applied = null },
            record with { Applied = Ready },
            record with { Decision = 0 },
            record with { Published = record.Decision },
            record with { Published = 13 },
        ];
        foreach (var next in malformed)
        {
            var invalid = published with { Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [next] } } };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static state => state.Validate());
        }
    }
}
