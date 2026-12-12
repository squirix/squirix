using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class CatalogGroupBootstrapTests
{
    /// <summary>Publication survives a restart and only its exact receipt can complete cleanup.</summary>
    /// <param name="prefix">Whether this interval is a prefix rather than the complete slot.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PublicationSurvivesUntilCleanup(bool prefix, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-pending-cleanup");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        var upper = prefix ? new HandoffBoundary("ff", "af") : null;
        var applied = new HandoffLogPosition(34, 7);
        var publish = new CatalogTransferCommand(CatalogTransferAction.PublishActivation, 0, 7, 8, Observation: applied);
        CatalogCheckpoint published;
        await using (var log = Open(directory, CatalogLogCommand.GroupId))
        {
            await PrepareServingMapAsync(log, genesis, token);
            await AppendTransferAsync(log, 7, new(CatalogTransferAction.Claim, 0, 0, 0, Group.GroupId, Target.GroupId, 1), token);
            await AppendTransferAsync(log, 8, new(CatalogTransferAction.BeginBatch, 0, 7, 0, Upper: upper), token);
            await AppendTransferAsync(log, 9, publish, token);
            await AppendTransferAsync(log, 10, new(CatalogTransferAction.Decide, 0, 7, 8, Decision: Ready), token);
            await AppendTransferAsync(log, 11, publish with { Observation = Ready.Ready }, token);
            _ = await log.AdvanceCommitAsync(11, token);
            var decided = (await store.ReplayCommittedAsync(log, genesis, token))!;
            _ = await Assert.That(decided.Transfers[0].Batch).IsEqualTo(new CatalogTransferBatch(8, upper, Ready, 10));
            await AppendTransferAsync(log, 12, publish, token);
            _ = await log.AdvanceCommitAsync(12, token);
            published = (await store.ReplayCommittedAsync(log, genesis, token))!;
            _ = await Assert.That(published.Transfers[0].Batch).IsEqualTo(new CatalogTransferBatch(8, upper, Ready, 10, applied, 12));
            PublicationChecks.RejectPublicationRollback(published);
        }

        var restarted = new CatalogCheckpointStore(directory);
        var restored = (await restarted.ReadAsync(token))!;
        _ = await Assert.That(restored.Transfers[0]).IsEqualTo(published.Transfers[0]);
        await using var resumed = Open(directory, CatalogLogCommand.GroupId);
        await resumed.OpenAsync(token);
        await PublicationChecks.AppendConflictsAsync(resumed, publish, token);
        var blocked = (await restarted.ReplayCommittedAsync(resumed, genesis, token))!;
        _ = await Assert.That(blocked.Transfers[0]).IsEqualTo(published.Transfers[0]);
        _ = await Assert.That(blocked.Slots!.Find(0).GroupId).IsEqualTo(Group.GroupId);
        await AppendTransferAsync(resumed, 18, publish with { Action = CatalogTransferAction.ObserveActivation }, token);
        _ = await resumed.AdvanceCommitAsync(18, token);
        var cleaned = (await restarted.ReplayCommittedAsync(resumed, genesis, token))!;
        await PublicationChecks.VerifyReleasedIntervalAsync(cleaned, upper);
    }

    private static class PublicationChecks
    {
        internal static async Task AppendConflictsAsync(FollowerLog resumed, CatalogTransferCommand publish, CancellationToken token)
        {
            await AppendTransferAsync(resumed, 13, publish, token);
            await AppendTransferAsync(resumed, 14, publish with { Observation = new(35, 7) }, token);
            await AppendTransferAsync(resumed, 15, new(CatalogTransferAction.ObserveActivation, 0, 7, 8, Observation: new(34, 8)), token);
            await AppendTransferAsync(resumed, 16, new(CatalogTransferAction.AbortBatch, 0, 7, 8), token);
            await AppendTransferAsync(resumed, 17, new(CatalogTransferAction.BeginBatch, 0, 7, 0), token);
            _ = await resumed.AdvanceCommitAsync(17, token);
        }

        internal static void RejectPublicationRollback(CatalogCheckpoint published)
        {
            var claim = published.Transfers[0];
            var batch = claim.Batch!;
            CatalogTransferBatch[] changed =
            [
                batch with { PublishedActivation = null, PublicationIndex = 0 },
                batch with { PublishedActivation = new(35, 7) },
                batch with { PublicationIndex = 13 },
            ];
            foreach (var next in changed)
            {
                var forged = published with { Revision = 13, Transfers = [claim with { Batch = next }] };
                forged.Validate();
                _ = NodeExceptionAssert.For<InvalidDataException>().Throws((published, forged), static state => state.published.ValidateSuccessor(state.forged));
            }

            CatalogTransferBatch[] malformed =
            [
                batch with { PublishedActivation = null },
                batch with { PublishedActivation = Ready.Ready },
                batch with { Decision = null },
                batch with { PublicationIndex = batch.DecisionIndex },
                batch with { PublicationIndex = 13 },
            ];
            foreach (var next in malformed)
            {
                var invalid = published with { Transfers = [claim with { Batch = next }] };
                _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static state => state.Validate());
            }
        }

        internal static async Task VerifyReleasedIntervalAsync(CatalogCheckpoint cleaned, HandoffBoundary? upper)
        {
            var owner = cleaned.Slots!.Find(0);
            if (upper != null)
            {
                _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((Group.GroupId, 1UL));
                var claim = cleaned.Transfers[0];
                _ = await Assert.That(claim.Batch).IsNull();
                _ = await Assert.That((claim.Cursor, claim.CursorIndex)).IsEqualTo((upper, 18UL));
                var next = CatalogTransferLedger.Apply(cleaned, new(CatalogTransferAction.BeginBatch, 0, 7, 0, CursorIndex: 18), 19);
                _ = await Assert.That(next.Transfers[0].Batch).IsEqualTo(new CatalogTransferBatch(19, null));
            }
            else
            {
                _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((Target.GroupId, 2UL));
                _ = await Assert.That(cleaned.Transfers.IsEmpty).IsTrue();
                var reverse = CatalogTransferLedger.Apply(cleaned, new(CatalogTransferAction.Claim, 0, 0, 0, Target.GroupId, Group.GroupId, 2), 19);
                _ = await Assert.That(reverse.Transfers[0].ClaimIndex).IsEqualTo(19UL);
            }
        }
    }
}
