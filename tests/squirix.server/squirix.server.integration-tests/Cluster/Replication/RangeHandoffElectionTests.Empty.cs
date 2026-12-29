using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>Identifies the evidence available at the source.</summary>
    public enum SourceEvidence
    {
        /// <summary>The selected interval contains no evidence.</summary>
        None = 0,

        /// <summary>A write was applied before the fence.</summary>
        Write = 1,

        /// <summary>A resident record passed its deadline before committed removal.</summary>
        ElapsedDeadline = 2,

        /// <summary>A resolved outcome remains for a removed key.</summary>
        RemoveReceipt = 3,

        /// <summary>A mutation still needs a durable outcome.</summary>
        Pending = 4,

        /// <summary>The committed fence has yet to be applied.</summary>
        Unapplied = 5,

        /// <summary>The request names a different Raft term.</summary>
        WrongTerm = 6,

        /// <summary>The source has yet to reconstruct its outcomes.</summary>
        NotRebuilt = 7,
    }

    /// <summary>Check key and byte limits independently with a suffix after a tuple boundary.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PlannerAppliesKeyAndByteLimits(CancellationToken token)
    {
        const int entryBytes = ReplicaTransferOptions.EntryBatchTargetBytes * 2 / 5;
        var keys = new NodeCache<int>(TimeProvider.System, null, (null, true));
        foreach (var scope in new[] { "a", "b", "c", "d" })
            keys.Set(new SlotKey(scope, "abc"), new SlotEntry<int>(entryBytes), token);

        var id = RangeHandoffProof.Identity(Cluster, First) with { After = HandoffBoundary.FromKey("a", "abc"u8) };
        var healthy = await RangeBatchFrontier.PlanAsync(keys.RangeKeys(), id, [], static _ => entryBytes, token);
        var byCount = await RangeBatchFrontier.PlanAsync(keys.RangeKeys(), id, [], static _ => entryBytes, token, 1);
        var bySize = await RangeBatchFrontier.PlanAsync(keys.RangeKeys(), id, [], static _ => entryBytes, token, byteBudget: HandoffFields.ImageChunkBytes);
        var tail = await RangeBatchFrontier.PlanAsync(keys.RangeKeys(), id with { After = bySize.Through }, [], static _ => entryBytes, token);
        _ = await Assert.That(healthy.Through).IsEqualTo(HandoffBoundary.FromKey("c", "abc"u8));
        _ = await Assert.That(byCount.Through).IsEqualTo(HandoffBoundary.FromKey("b", "abc"u8));
        _ = await Assert.That(bySize.Through).IsEqualTo(byCount.Through);
        _ = await Assert.That((tail.Count, tail.More, tail.Through == null)).IsEqualTo((2, false, true));
    }

    /// <summary>Both elected groups must recover the exact fence and seal before applying an empty image.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidDataException">The recovered decision disagrees with the empty interval model.</exception>
    [Test]
    public async Task RecoveredSealsAndActivationMatchModel(CancellationToken token)
    {
        using var root = new TempDirectory("range-empty-reopen");
        await using var source = new Group(root, A);
        await using var target = new Group(root, B);
        await source.StartAsync(token);
        await target.StartAsync(token);
        var id = RangeHandoffProof.Identity(Cluster, First);
        var catalog = Fixture.Create();
        catalog = RangeDecisionLedger.Apply(catalog, new RangeCatalogCommand(RangeCatalogAction.Reserve, catalog.Revision, First), catalog.Revision + 1, 1);
        var fence = await source.FreezePrecopyAsync(id, token);
        var point = new HandoffLogPosition(target.Index + 1, target.Term);
        var seal = new RangeTransferRecord(id, point, RangeTransferStep.Seal, fence.Position, 0, ReplicaTargetStageDigest.Empty, Seal: point);
        await target.AppendAsync(seal, token);
        await source.ReplaceAfterReopenAsync(root, token);
        await target.ReplaceAfterReopenAsync(root, token);
        _ = await Assert.That(source.Read(id)).IsEqualTo(fence);
        _ = await Assert.That(target.Read(id)).IsEqualTo(seal);
        var image = new RangeGroupImage(Cluster, A, 1, new HandoffLogPosition(source.Index, source.Term), [Left], [new RangeRejectionFloor(0, Left.End, -1)], [], [fence.Encode()])
        {
            Grants = [new RangeGrantState("cache", 1, 20, 10, 10, 0, [])],
        };
        var pin = new RangeBatchPin(image, await source.LeaderLog.GetStatusAsync(token), image.Applied, true, false);
        var physical = new RecoveryCache(-1);
        await using var stream = new MemoryStream();
        _ = await Assert.That(await physical.Payload.ExportAsync(fence, () => pin, stream, token)).IsEqualTo(0L);
        var manifest = await RangeTransferChunks.SendAsync(fence, stream, 0, static (_, _, _, _) => throw new InvalidDataException(), token);
        Verify(null, null, false, false);
        Verify(seal with { Freeze = fence.Position with { Term = source.Term } }, manifest, true, false);
        Verify(seal, null, false, true);
        Verify(seal, manifest, true, true);
        var command = RangeHandoffProgress.CatalogStep(catalog, id, fence, seal, manifest);
        catalog = RangeDecisionLedger.Apply(catalog, command, catalog.Revision + 1, 1);
        var activation = RangeHandoffProgress.ParticipantStep(catalog, id, fence, seal) with { Position = new HandoffLogPosition(target.Index + 1, target.Term) };
        RejectStaleSeal(seal, point, activation, target.Term);
        await target.AppendAsync(activation, token);
        _ = await Assert.That(target.Read(id)).IsEqualTo(activation);
        _ = await Assert.That(activation.Sequence).IsEqualTo(0);
        await VerifyActivationAsync(target, manifest, activation, stream, id, token);
        await VerifySourceServingAsync(image, source);
        return;

        void Verify(RangeTransferRecord? ready, RangeTransferManifest? proof, bool certified, bool matches)
        {
            var step = RangeHandoffProgress.Next(catalog, id, fence, ready, proof);
            if (step == RangeHandoffProgress.Action.Commit != EmptyIntervalTrace.CanDecide(certified, matches))
                throw new InvalidDataException("Empty range decision diverged from the protocol model.");
        }
    }

    /// <summary>Checks the authoritative source projection, including races with creation and recovery.</summary>
    /// <param name="evidence">State present when the source evaluates the fence.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(SourceEvidence.None)]
    [Arguments(SourceEvidence.Write)]
    [Arguments(SourceEvidence.ElapsedDeadline)]
    [Arguments(SourceEvidence.RemoveReceipt)]
    [Arguments(SourceEvidence.Pending)]
    [Arguments(SourceEvidence.Unapplied)]
    [Arguments(SourceEvidence.WrongTerm)]
    [Arguments(SourceEvidence.NotRebuilt)]
    public async Task SourceCertificateTraceMatchesModel(SourceEvidence evidence, CancellationToken token)
    {
        using var root = new TempDirectory("range-empty-source");
        await using var group = new Group(root, A);
        await group.StartAsync(token);
        var id = RangeHandoffProof.Identity(Cluster, First);
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch.AddDays(1));
        var keys = new NodeCache<int>(clock, null, (null, true), expiry: DeadlineAuthority.CommittedRecords);
        keys.Set(new SlotKey("cache", "a"), new SlotEntry<int>(42), token);
        if (evidence is SourceEvidence.Write or SourceEvidence.ElapsedDeadline)
        {
            DateTime? deadline = evidence == SourceEvidence.Write ? null : clock.GetUtcNow().UtcDateTime.AddSeconds(1);
            keys.Set(new SlotKey("cache", "abc"), new SlotEntry<int>(10, 1, deadline), token);
            clock.Advance(TimeSpan.FromSeconds(2));
        }

        var fence = await group.FreezePrecopyAsync(id, token);
        var status = await group.LeaderLog.GetStatusAsync(token);
        var receipt = new GroupIdempotencyRecord(
            "cache",
            "00000000000a70008000000000000000",
            Encoding.UTF8.GetBytes("identity"),
            ReplicaOutcomeCodec.Applied,
            GroupRecordKind.UserMutation,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            2,
            group.Term)
        {
            RoutingKey = Encoding.UTF8.GetBytes("abc"),
        };
        var image = new RangeGroupImage(
            Cluster,
            A,
            1,
            fence.Position,
            [Left],
            [new RangeRejectionFloor(0, Left.End, -1)],
            evidence == SourceEvidence.RemoveReceipt ? [receipt] : [],
            [fence.Encode()]);
        var applied = evidence != SourceEvidence.Unapplied;
        var exact = evidence != SourceEvidence.WrongTerm;
        var pin = new RangeBatchPin(
            image,
            applied ? status : status with { LastAppliedIndex = group.Index - 1 },
            fence.Position,
            evidence != SourceEvidence.NotRebuilt,
            evidence == SourceEvidence.Pending);
        var wrong = fence.Position with { Term = group.Term + 1 };
        var request = exact ? fence : fence with { Position = wrong, Freeze = wrong };
        var proposed = await RangeBatchFrontier.CanSealEmptyAsync(keys.RangeKeys(), request, () => pin, token);
        var blocked = evidence is SourceEvidence.Write or SourceEvidence.ElapsedDeadline or SourceEvidence.RemoveReceipt or SourceEvidence.Pending or SourceEvidence.NotRebuilt;
        var expected = EmptyIntervalTrace.CanCertify(exact, applied, blocked);
        _ = await Assert.That(proposed).IsEqualTo(expected);
    }

    private static void RejectStaleSeal(RangeTransferRecord seal, HandoffLogPosition point, RangeTransferRecord activation, ulong term)
    {
        var preview = new RangeTransferReplay(Cluster, B, 1);
        preview.Append(seal.Encode(), point);
        var stale = activation with { Seal = point with { Term = term } };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((preview, stale), static pair => pair.preview.Append(pair.stale.Encode(), pair.stale.Position));
    }

    private static async Task VerifyActivationAsync(
        Group target,
        RangeTransferManifest manifest,
        RangeTransferRecord activation,
        Stream stream,
        RangeTransferIdentity id,
        CancellationToken token)
    {
        var targetCache = new RecoveryCache(-1);
        var selected = new CacheKey("cache", "abc");
        var neighbor = new CacheKey("cache", "a");
        var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42)).WithReplicaOrigin(new ReplicaEntryOrigin(B, 1));
        await targetCache.SetEntryAsync("first", selected, value, null, (true, null), token);
        await targetCache.SetEntryAsync("neighbor", neighbor, value, null, (true, null), token);
        _ = await Assert.That(targetCache.Values.ContainsKey(selected)).IsTrue();
        _ = await targetCache.Payload.ActivateAsync(manifest, activation, stream, current => current == target.Read(id), token);
        _ = await Assert.That(targetCache.Values.ContainsKey(selected)).IsFalse();
        _ = await Assert.That(targetCache.Values[neighbor].Value.Integer).IsEqualTo(42L);
    }

    private static async Task VerifySourceServingAsync(RangeGroupImage image, Group source)
    {
        var prefix = new RangeServingPrefix(image);
        var (sourceServes, _) = EmptyIntervalTrace.Serving(true, false, true, true);
        _ = await Assert.That(prefix.Covers(Cluster, source.Index, 1, source.Term, "cache", "abc")).IsEqualTo(sourceServes);
    }
}
