using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantReplayTests
{
    /// <summary>Checks that reverse replay preserves returned prefix.</summary>
    /// <param name="partial">Whether the transfer is partial.</param>
    /// <param name="published">Whether the ownership change is published.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task ReverseReplayPreservesReturnedPrefix(bool partial, bool published, CancellationToken token)
    {
        using var root = new TempDirectory("range-return");
        using var data = new TempDirectory("range-return-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var view = new ReceiverView(harness);
        await using var registry = Registry(root);
        var (log, state) = await StageValuesAsync(registry, view.Payload, token);
        var activation = RangeTransferRecord.Decode((await log.ReadEntriesAsync(4, 1, token)).Entries[0].PayloadSpan);
        var publish = activation with { Step = RangeTransferStep.Publish, Position = new HandoffLogPosition(5, 2), Publication = new HandoffLogPosition(10, 3) };
        var first = RangePartitioner.Hash("first") < RangePartitioner.Hash("second") ? "first" : "second";
        var last = string.Equals(first, "first", StringComparison.Ordinal) ? "second" : "first";
        var absent = MissingKey(first);
        var (fence, retire, catalog) = ReverseDecision(state, activation, first, published);
        var returned = new ReplicaEntryOrigin(Source.GroupId, 40);
        foreach (var name in new[] { first, absent })
        {
            view.Track("cache", name, token);
            await harness.Cache.SetEntryAsync(
                NewOperationId(),
                new CacheKey("cache", name),
                Entry("fresh").WithReplicaOrigin(in returned),
                null,
                (true, null),
                token);
        }

        await AppendAsync(log, publish, token);
        if (!partial)
            await AppendReturnAsync();
        await ReplayReturnAsync(log, (catalog, view, harness), (partial, published, retire), AppendReturnAsync, VerifyAsync, token);

        await journal.ShutdownAsync();
        await VerifyAsync(await harness.RecoverAsync(token), true);
        return;

        async Task AppendReturnAsync()
        {
            await AppendAsync(log, fence, token);
            if (!published)
                await AppendAsync(log, retire, token);
        }

        Task VerifyAsync(ICacheOwner<StoredValue> cache, bool complete)
        {
            return Returned.VerifyAsync(cache, (first, absent, last), returned, complete, token);
        }
    }

    private static string MissingKey(string first)
    {
        var key = new System.Text.StringBuilder("missing");
        while (RangePartitioner.Hash(key.ToString()) >= RangePartitioner.Hash(first))
            _ = key.Append('x');
        return key.ToString();
    }

    private static (RangeTransferRecord Fence, RangeTransferRecord Retire, CatalogCheckpoint Catalog) ReverseDecision(
        CatalogCheckpoint state,
        RangeTransferRecord activation,
        string first,
        bool published)
    {
        var reverse = new RangeChange(
            Guid.NewGuid(),
            Guid.NewGuid(),
            1,
            1,
            [Child],
            [Parent with { Id = Guid.NewGuid(), Epoch = 3 }])
        {
            Through = HandoffBoundary.FromKey("cache", System.Text.Encoding.UTF8.GetBytes(first)),
        };
        var fence = new RangeTransferRecord(
            RangeHandoffProof.Identity(ClusterId, reverse),
            new HandoffLogPosition(6, 2),
            RangeTransferStep.Freeze,
            new HandoffLogPosition(6, 2),
            0,
            ReplicaTargetStageDigest.Empty);
        var retire = fence with
        {
            Step = RangeTransferStep.Retire,
            Position = new HandoffLogPosition(7, 2),
            Seal = new HandoffLogPosition(30, 4),
            Decision = new HandoffLogPosition(13, 3),
            Publication = new HandoffLogPosition(14, 3),
        };
        var forward = state.Ranges!.Metadata.Decisions[0] with
        {
            Applied = activation.Position,
            Published = 10,
            PublicationTerm = 3,
            Released = 11,
            Cleanup = new HandoffLogPosition(3, 2),
        };
        var back = new RangeDecision(
            reverse,
            12,
            fence.Position,
            retire.Seal,
            activation.Digest,
            13,
            false,
            new HandoffLogPosition(31, 4),
            14,
            published ? null : retire.Position,
            published ? 0UL : 15UL,
            3,
            3);
        var ranges = Catalog(forward).Ranges!;
        var catalog = state with
        {
            Revision = 15,
            Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [forward, back] } },
        };
        return (fence, retire, catalog);
    }

    private static async Task ReplayReturnAsync(
        IFollowerLog log,
        (CatalogCheckpoint Catalog, ReceiverView View, FusedWriteHarness Harness) group,
        (bool Partial, bool Published, RangeTransferRecord Retire) options,
        Func<Task> appendReturn,
        Func<ICacheOwner<StoredValue>, bool, Task> verify,
        CancellationToken token)
    {
        var (partial, published, retire) = options;
        var (catalog, view, harness) = group;

        for (var pass = 0; pass < 2; pass++)
        {
            var participant = new RangeParticipant(ClusterId, Target.GroupId, Read, view.Payload, static (_, _) => Task.CompletedTask);
            var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.StorageId, "a")
            {
                RangeCluster = ClusterId,
                ReplicaGroup = Target.GroupId,
                RangeParticipant = participant,
            };
            if (partial && pass == 0)
            {
                await applier.CatchUpAsync(log, 3, 3, token);
                Task replay;
                using (await applier.ReplayEffectGate.LockAsync(token))
                {
                    replay = applier.CatchUpAsync(log, 3, 5, token);
                    await applier.ReplayEffectGate.WaitUntilAsync(static gate => gate.HasWaiters, TimeSpan.FromSeconds(5), TimeProvider.System, token);
                    _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
                }

                _ = await Assert.That(replay).Throws<ReplicaUnseededException>();
                _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
                await verify(harness.Physical, false);
                await appendReturn();
                if (published)
                {
                    await applier.CatchUpAsync(log, 3, 6, token);
                    await verify(harness.Physical, true);
                    await AppendAsync(log, retire, token);
                }
            }

            await applier.CatchUpAsync(log, 3, 7, token);
            _ = await Assert.That(applier.AppliedIndex).IsEqualTo(7UL);
            await verify(harness.Physical, true);
        }

        return;

        CatalogCheckpoint Read()
        {
            return catalog;
        }
    }

    private static class Returned
    {
        internal static async Task VerifyAsync(
            ICacheOwner<StoredValue> cache,
            (string First, string Absent, string Last) keys,
            ReplicaEntryOrigin returned,
            bool complete,
            CancellationToken token)
        {
            var (first, absent, last) = keys;
            foreach (var name in new[] { first, absent, last })
            {
                var entry = cache.GetEntry(new CacheKey("cache", name), token);
                if (string.Equals(name, last, StringComparison.Ordinal) && !complete)
                {
                    _ = await Assert.That(entry).IsNull();
                    continue;
                }

                var expected = string.Equals(name, last, StringComparison.Ordinal) ? new ReplicaEntryOrigin(Target.GroupId, 4) : returned;
                _ = await Assert.That(entry?.ReplicaOrigin).IsEqualTo(expected);
                _ = await Assert.That(System.Text.Encoding.UTF8.GetString(entry!.Value.Memory.Span)).IsEqualTo(string.Equals(name, last, StringComparison.Ordinal) ? last : "fresh");
            }
        }
    }
}
