using System;
using System.Diagnostics.Metrics;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantReplayTests;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    /// <summary>Checks that retry after source barrier failure.</summary>
    /// <param name="cancel">Whether to request cancellation.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RetryAfterSourceBarrierFailure(bool cancel, CancellationToken token)
    {
        using var directory = new TempDirectory("activation-barrier");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var view = new ReceiverView(harness);
        var key = new CacheKey("cache", "first");
        var origin = new ReplicaEntryOrigin(Source.GroupId, 1);
        view.Track("cache", "first", token);
        await harness.Cache.SetEntryAsync(NewOperationId(), key, Entry("source").WithReplicaOrigin(in origin), null, (true, null), token);
        await using var registry = Registry(directory);
        var (log, state) = await StageValuesAsync(registry, view.Payload, token);
        var calls = 0;
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token);
        var participant = new RangeParticipant(ClusterId, Target.GroupId, () => state, view.Payload, async (record, stopping) =>
        {
            stopping.ThrowIfCancellationRequested();
            _ = await Assert.That((record.Identity.Parent.Owner, record.Freeze)).IsEqualTo((Source.GroupId, Cut));
            if (++calls == 1)
            {
                if (!cancel)
                    throw new IOException("Source flush failed.");

                await attempt.CancelAsync();
                attempt.Token.ThrowIfCancellationRequested();
            }
        });
        var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.StorageId, "a")
        {
            RangeCluster = ClusterId,
            ReplicaGroup = Target.GroupId,
            RangeParticipant = participant,
        };
        var pending = applier.CatchUpAsync(log, 3, 4, attempt.Token);
        if (cancel)
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        else
            _ = await NodeAsyncAssert.ThrowsAsync<IOException>(pending, TimeSpan.FromSeconds(2), TimeProvider.System, token);

        _ = await Assert.That((calls, applier.AppliedIndex)).IsEqualTo((1, 3UL));
        await VerifyBarrierAsync(harness, origin, "source", token);
        await applier.CatchUpAsync(log, 3, 4, token);
        _ = await Assert.That((calls, applier.AppliedIndex)).IsEqualTo((2, 4UL));
        await VerifyBarrierAsync(harness, new ReplicaEntryOrigin(Target.GroupId, 4), "first", token);
    }

    /// <summary>Checks that target before source registration.</summary>
    /// <param name="known">Whether the participant is already known.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    /// <exception cref="InvalidOperationException">The expected source log is missing.</exception>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TargetBeforeSourceRegistration(bool known, CancellationToken token)
    {
        using var directory = new TempDirectory("late-source");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var view = new ReceiverView(harness);
        await using var registry = Registry(directory);
        var (log, state) = await StageValuesAsync(registry, view.Payload, token);
        var current = known ? state : state with { Groups = null };
        using var meter = new Meter("late-range-source");
        var appliers = new ReplicaGroupAppliers(
            registry,
            harness.Cache,
            "a",
            NullLogger<ReplicaGroupAppliers>.Instance,
            new ReplicationMetrics(meter),
            range: (() => current, view.Payload, null))
        { Durability = journal.Journal };
        var target = appliers.For(Target.StorageId);
        _ = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(target.CatchUpAsync(log, 3, 4, token), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(target.AppliedIndex).IsEqualTo(3UL);
        var key = new CacheKey("cache", "first");
        _ = await Assert.That(harness.Physical.GetEntry(key, token)).IsNull();

        current = state;
        await registry.AddCatalogGroupAsync(new CatalogGroupPlacement(Source, 2, null, 0), token);
        if (!registry.TryGetLog(Source.StorageId, out var late))
            throw new InvalidOperationException("Missing source log.");
        await SeedAsync(late, Source, token);
        await AppendAsync(late, Freeze, token);
        var origin = new ReplicaEntryOrigin(Source.GroupId, 1);
        view.Track("cache", "first", token);
        await harness.Cache.SetEntryAsync(NewOperationId(), key, Entry("source").WithReplicaOrigin(in origin), null, (true, null), token);
        _ = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(target.CatchUpAsync(log, 3, 4, token), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        await VerifyBarrierAsync(harness, origin, "source", token);
        await appliers.For(Source.StorageId).CatchUpAsync(late, 1, 2, token);
        await target.CatchUpAsync(log, 3, 4, token);
        _ = await Assert.That((await late.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(Cut.Index);
        _ = await Assert.That(target.AppliedIndex).IsEqualTo(4UL);
        await VerifyBarrierAsync(harness, new ReplicaEntryOrigin(Target.GroupId, 4), "first", token);
    }

    internal static async Task<(IFollowerLog Log, CatalogCheckpoint State)> StageValuesAsync(
        ReplicaGroupRegistry registry,
        RangeTransferPayload payload,
        CancellationToken token)
    {
        var bytes = await ExportValuesAsync(token);
        var chunk = new RangeTransferRecord(Identity, new(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var seal = new RangeTransferRecord(
            Identity,
            new(3, 2),
            RangeTransferStep.Seal,
            Cut,
            1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
            Seal: new(3, 2));
        var activate = seal with { Position = new(4, 2), Step = RangeTransferStep.Activate, Decision = new(8, 3) };
        var log = await OpenAsync(registry, Target, token);
        await SeedAsync(log, Target, token);
        var participant = new RangeParticipant(
            ClusterId,
            Target.GroupId,
            static () => Catalog(new RangeDecision(Change, 6)),
            payload,
            static (_, _) => throw new InvalidOperationException());
        _ = await participant.RestoreAsync(log, 1, token);
        foreach (var record in new[] { chunk, seal })
        {
            await AppendAsync(log, record, token);
            _ = await participant.ApplyAsync(record, token);
            _ = await Assert.That((await log.AdvanceAppliedAsync(record.Position.Index, token)).Success).IsTrue();
        }

        await AppendAsync(log, activate, token);
        return (log, Catalog(new RangeDecision(Change, 6, Cut, seal.Position, seal.Digest, 8, DecisionTerm: 3)) with { Groups = BarrierGroups() });
    }

    private static async Task VerifyBarrierAsync(FusedWriteHarness harness, ReplicaEntryOrigin origin, string value, CancellationToken token)
    {
        var current = harness.Physical.GetEntry(new CacheKey("cache", "first"), token);
        _ = await Assert.That(current?.ReplicaOrigin).IsEqualTo(origin);
        _ = await Assert.That(Encoding.UTF8.GetString(current!.Value.Memory.Span)).IsEqualTo(value);
    }

    private static CatalogGroupDirectory BarrierGroups()
    {
        var membership = CatalogMembership.Bootstrap(RangeHostingManifest.Create(ClusterId, [Node("a"), Node("b"), Node("c")]), 1);
        return new CatalogGroupDirectory([], membership, 1).Declare(Source, membership, 2).Declare(Target, membership, 3);

        static CatalogNodeIdentity Node(string id)
        {
            return new(
            id,
            Guid.NewGuid(),
            new Uri($"https://{id}:7001"),
            new Uri($"https://{id}:7002"),
            new Uri($"rediss://{id}:7003"));
        }
    }
}
