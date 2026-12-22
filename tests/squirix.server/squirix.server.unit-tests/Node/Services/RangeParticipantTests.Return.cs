using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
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
        var publish = activation with { Step = RangeTransferStep.Publish, Position = new(5, 2), Publication = new(10, 3) };
        var first = RangePartitioner.Hash("first") < RangePartitioner.Hash("second") ? "first" : "second";
        var last = first == "first" ? "second" : "first";
        var absent = "missing";
        while (RangePartitioner.Hash(absent) >= RangePartitioner.Hash(first))
            absent += "x";
        var reverse = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [Child],
            [Parent with { Id = Guid.NewGuid(), Epoch = 3 }])
        {
            Through = HandoffBoundary.FromKey("cache", System.Text.Encoding.UTF8.GetBytes(first)),
        };
        var fence = new RangeTransferRecord(RangeHandoffProof.Identity(Cluster, reverse), new(6, 2),
            RangeTransferStep.Freeze, new(6, 2), 0, ReplicaTargetStageDigest.Empty);
        var retire = fence with
        {
            Step = RangeTransferStep.Retire, Position = new(7, 2), Seal = new(30, 4), Decision = new(13, 3), Publication = new(14, 3),
        };
        var forward = state.Ranges!.Metadata.Decisions[0] with
        {
            Applied = activation.Position, Published = 10, PublicationTerm = 3, Released = 11, Cleanup = new(3, 2),
        };
        var back = new RangeDecision(reverse, 12, fence.Position, retire.Seal, activation.Digest, 13, false,
            new(31, 4), 14, published ? null : retire.Position, published ? 0UL : 15UL, 3, 3);
        var ranges = Catalog(forward).Ranges!;
        var catalog = state with
        {
            Revision = 15,
            Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [forward, back] } },
        };
        var returned = new ReplicaEntryOrigin(Source.GroupId, 40);
        foreach (var name in new[] { first, absent })
        {
            view.Track("cache", name, token);
            await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", name),
                Entry("fresh").WithReplicaOrigin(returned), null, (true, null), token);
        }

        await AppendAsync(log, publish, token);
        if (!partial)
            await AppendReturnAsync();
        for (int pass = 0; pass < 2; pass++)
        {
            var participant = new RangeParticipant(Cluster, Target.GroupId, () => catalog, view.Payload, static (_, _) => Task.CompletedTask);
            var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.StorageId, "a")
            {
                RangeCluster = Cluster, ReplicaGroup = Target.GroupId, RangeParticipant = participant,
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

                _ = await Assert.That(async () => await replay).Throws<ReplicaUnseededException>();
                _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
                await VerifyAsync(harness.Physical, false);
                await AppendReturnAsync();
                if (published)
                {
                    await applier.CatchUpAsync(log, 3, 6, token);
                    await VerifyAsync(harness.Physical, true);
                    await AppendAsync(log, retire, token);
                }
            }

            await applier.CatchUpAsync(log, 3, 7, token);
            _ = await Assert.That(applier.AppliedIndex).IsEqualTo(7UL);
            await VerifyAsync(harness.Physical, true);
        }

        await journal.ShutdownAsync();
        await VerifyAsync(await harness.RecoverAsync(token), true);

        async Task AppendReturnAsync()
        {
            await AppendAsync(log, fence, token);
            if (!published)
                await AppendAsync(log, retire, token);
        }

        async Task VerifyAsync(ICacheOwner<StoredValue> cache, bool complete)
        {
            foreach (var name in new[] { first, absent, last })
            {
                var entry = cache.GetEntry(new CacheKey("cache", name), token);
                if (name == last && !complete)
                {
                    _ = await Assert.That(entry).IsNull();
                    continue;
                }

                var expected = name == last ? new ReplicaEntryOrigin(Target.GroupId, 4) : returned;
                _ = await Assert.That(entry?.ReplicaOrigin).IsEqualTo(expected);
                _ = await Assert.That(System.Text.Encoding.UTF8.GetString(entry!.Value.Memory.Span)).IsEqualTo(name == last ? last : "fresh");
            }
        }
    }
}
