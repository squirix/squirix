using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Replays the production catalog journal against the range model across a leader-term change.</summary>
public sealed class CatalogRangeConformanceTests
{
    private static readonly Guid Cluster = Id(101);
    private static readonly CatalogGroupPlan Source = new(Id(102), Id(103), "n1", ["n1", "n2", "n3"]);
    private static readonly CatalogGroupPlan Target = new(Id(104), Id(105), "n2", Source.Voters);
    private static readonly CatalogTransferDecision Ready = new(new(29, 4), new(33, 7), new string('a', 64));
    private static readonly CatalogTransferRange Span = new(0, 2);

    /// <summary>A replacement leader recovers both children and advances each slot through its own cursor.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReplayedRangeTraceMatchesModel(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-conformance");
        var manifest = new GenesisManifest(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", manifest, token);
        var model = new SlotRangeTrace([Stable(0), Stable(1), Stable(2)]);
        await ReplayBeforeReplacementAsync(directory, genesis, model, token);
        await ReplayAfterReplacementAsync(directory, genesis, model, token);
    }

    /// <summary>Replaying a grouped append preserves only the first reservation, in either order.</summary>
    /// <param name="reverse">Whether the higher range arrives first.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OverlapSurvivesTermChange(bool reverse, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-overlap");
        var manifest = new GenesisManifest(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", manifest, token);
        var model = new SlotRangeTrace([Stable(0), Stable(1), Stable(2)]);
        var other = Claim() with { Slot = 1, Range = new CatalogTransferRange(1, 3) };
        var (first, second) = reverse ? (other, Claim()) : (Claim(), other);
        await using (var log = Open(directory))
        {
            await log.OpenSeededAsync(token);
            await PrepareGroupsAsync(log, genesis, token);
            var entries = new[]
            {
                new FollowerLogEntry(7, 1, CatalogLogCodec.Encode(Command(7, 1, CatalogOperation.Transfer) with { Transfer = first })),
                new FollowerLogEntry(8, 1, CatalogLogCodec.Encode(Command(8, 1, CatalogOperation.Transfer) with { Transfer = second })),
            };
            var request = new FollowerLogAppendRequest("n1", 1, 6, 1, 6, entries);
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(8, token)).Success).IsTrue();
        }

        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var store = new CatalogCheckpointStore(directory);
        _ = await Assert.That(Advance(model, first, 7)).IsTrue();
        _ = await Assert.That(Advance(model, second, 8)).IsFalse();
        _ = await Assert.That(model.Accepts(Observe((await store.ReplayCommittedAsync(reopened, genesis, token))!))).IsTrue();
        CatalogTransferCommand[] steps =
        [
            second,
            new(CatalogTransferAction.BeginBatch, 1, 8, 0),
            new(CatalogTransferAction.Decide, 1, 8, 10, Decision: Ready),
            new(CatalogTransferAction.ObserveActivation, 1, 8, 10, Observation: new(34, 7)),
            new(CatalogTransferAction.BeginBatch, 1, 7, 0),
        ];
        await ReplayStepsAsync((reopened, store, genesis, model), steps, 2, token);
        var final = Observe((await store.ReplayCommittedAsync(reopened, genesis, token))!);
        _ = await Assert.That(final[1]).IsEqualTo(new SlotRangeObservation(1, Source.GroupId, 1, 7, 0, 13, false));
        var untouched = reverse ? 0 : 2;
        _ = await Assert.That(final[untouched]).IsEqualTo(Stable(untouched));
    }

    /// <summary>Compaction preserves the epoch fence even when a slot returns to its original owner.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RecycledSlotRejectsOldAttempt(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-recycled");
        var manifest = new GenesisManifest(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", manifest, token);
        var model = new SlotRangeTrace([Stable(0), Stable(1), Stable(2)]);
        var claim = Claim() with { Range = null };
        CatalogTransferCommand[] moves =
        [
            claim,
            new(CatalogTransferAction.BeginBatch, 0, 7, 0),
            new(CatalogTransferAction.Decide, 0, 7, 8, Decision: Ready),
            new(CatalogTransferAction.ObserveActivation, 0, 7, 8, Observation: new(34, 7)),
            claim with { Source = Target.GroupId, Target = Source.GroupId, Epoch = 2 },
            new(CatalogTransferAction.BeginBatch, 0, 11, 0),
            new(CatalogTransferAction.Decide, 0, 11, 12, Decision: Ready),
            new(CatalogTransferAction.ObserveActivation, 0, 11, 12, Observation: new(35, 7)),
        ];
        await using (var log = Open(directory))
        {
            await log.OpenSeededAsync(token);
            await PrepareGroupsAsync(log, genesis, token);
            var store = new CatalogCheckpointStore(directory);
            await ReplayStepsAsync((log, store, genesis, model), moves, 1, token);
            await CompactAsync(log, store, genesis, token);
        }

        File.Delete(Path.Join(directory, CatalogCheckpointStore.FirstName));
        File.Delete(Path.Join(directory, CatalogCheckpointStore.SecondName));
        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var restored = new CatalogCheckpointStore(directory);
        var checkpoint = (await restored.ReplayCommittedAsync(reopened, genesis, token))!;
        _ = await Assert.That(checkpoint.Transfers.IsEmpty).IsTrue();
        _ = await Assert.That(Observe(checkpoint)[0]).IsEqualTo(Stable(0) with { Epoch = 3 });
        CatalogTransferCommand[] steps =
        [
            claim,
            claim with { Epoch = 3 },
            moves[1],
            new(CatalogTransferAction.BeginBatch, 0, 16, 0),
            moves[2],
            moves[3],
        ];
        await ReplayStepsAsync((reopened, restored, genesis, model), steps, 2, token);
        var final = Observe((await restored.ReplayCommittedAsync(reopened, genesis, token))!);
        _ = await Assert.That(final[0]).IsEqualTo(new SlotRangeObservation(0, Source.GroupId, 3, 16, 0, 18, false));
    }

    private static async Task CompactAsync(FollowerLog log, CatalogCheckpointStore store, CatalogGenesisFile genesis, CancellationToken token)
    {
        var replica = new CatalogReplicaState(store, genesis, log);
        await replica.RecoverAsync(token);
        var (outcome, cut) = await log.CaptureCompactionAsync(14, token);
        _ = await Assert.That(outcome).IsEqualTo(GroupCompactionOutcome.Compacted);
        var capture = cut!.Value;
        var initial = capture.Snapshot;
        capture = capture with { Snapshot = replica.AttachImage(in initial)!.Value };
        using var publication = (await log.PrepareCompactionAsync(capture, token))!;
        _ = await Assert.That(await log.CompactPreparedAsync(capture, publication, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
    }

    private static async Task ReplayBeforeReplacementAsync(
        string directory, CatalogGenesisFile genesis, SlotRangeTrace model, CancellationToken token)
    {
        await using var log = Open(directory);
        await log.OpenSeededAsync(token);
        var store = new CatalogCheckpointStore(directory);
        await PrepareGroupsAsync(log, genesis, token);
        CatalogTransferCommand[] steps =
        [
            Claim(),
            new(CatalogTransferAction.BeginBatch, 1, 7, 0),
            new(CatalogTransferAction.BeginBatch, 0, 7, 0, Upper: new HandoffBoundary("ff", "af")),
            new(CatalogTransferAction.Decide, 0, 7, 9, Decision: Ready),
            new(CatalogTransferAction.ObserveActivation, 0, 7, 9, Observation: Ready.Ready),
            new(CatalogTransferAction.ObserveActivation, 0, 7, 9, Observation: new(34, 7)),
        ];
        await ReplayStepsAsync((log, store, genesis, model), steps[..4], 1, token);
        await AssertRetunedAttemptAsync((log, store, genesis, model), token);
        await ReplayStepsAsync((log, store, genesis, model), steps[4..], 1, token);
    }

    private static async Task AssertRetunedAttemptAsync(
        (FollowerLog Log, CatalogCheckpointStore Store, CatalogGenesisFile Genesis, SlotRangeTrace Model) context, CancellationToken token)
    {
        var checkpoint = (await context.Store.ReplayCommittedAsync(context.Log, context.Genesis, token))!;
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var throttle = new CatalogHandoffThrottle(4, clock);
        throttle.Observe(false, HandoffPressure.Foreground | HandoffPressure.Storage | HandoffPressure.Quorum);
        var paused = new CatalogHandoffThrottle(0, clock);
        paused.Observe(false, HandoffPressure.None);

        var recovered = CatalogCheckpointStore.Decode(CatalogCheckpointStore.Pack(checkpoint));
        var before = CatalogTransferLedger.Find(checkpoint.Transfers, 0);
        var decided = CatalogTransferLedger.Find(recovered.Transfers, 0);
        var pending = CatalogTransferLedger.Find(recovered.Transfers, 1);
        _ = await Assert.That(throttle.KeyBudget < HandoffFields.MaximumPlannedKeys && !paused.CanStart).IsTrue();
        _ = await Assert.That(decided).IsEqualTo(before);
        _ = await Assert.That(decided?.Batch?.Decision).IsEqualTo(Ready);
        _ = await Assert.That(((int)RangeBatchScheduler.Classify(decided!.Batch?.DecisionIndex, decided.Cursor != null),
            (int)RangeBatchScheduler.Classify(pending!.Batch?.DecisionIndex, pending.Cursor != null))).IsEqualTo((0, 1));
        _ = await Assert.That(context.Model.Accepts(Observe(recovered))).IsTrue();
    }

    private static async Task ReplayAfterReplacementAsync(
        string directory, CatalogGenesisFile genesis, SlotRangeTrace model, CancellationToken token)
    {
        await using var log = Open(directory);
        await log.OpenAsync(token);
        var store = new CatalogCheckpointStore(directory);
        var checkpoint = await store.ReplayCommittedAsync(log, genesis, token);
        var resumed = CatalogCheckpointStore.Decode(CatalogCheckpointStore.Pack(checkpoint!));
        _ = await Assert.That(model.Accepts(Observe(resumed))).IsTrue();
        _ = await Assert.That(CatalogTransferLedger.First(resumed.Transfers)?.CursorIndex).IsEqualTo(12UL);
        _ = await Assert.That(CatalogTransferLedger.Find(resumed.Transfers, 1)?.Batch?.AttemptIndex).IsEqualTo(8UL);

        CatalogTransferCommand[] steps =
        [
            new(CatalogTransferAction.BeginBatch, 0, 7, 0),
            new(CatalogTransferAction.BeginBatch, 1, 7, 0),
            new(CatalogTransferAction.BeginBatch, 0, 7, 0, CursorIndex: 12),
            new(CatalogTransferAction.Decide, 0, 7, 15, Decision: Ready),
            new(CatalogTransferAction.ObserveActivation, 0, 7, 15, Observation: new(35, 7)),
            Claim(),
            new(CatalogTransferAction.ObserveActivation, 0, 7, 15, Observation: new(36, 7)),
            new(CatalogTransferAction.BeginBatch, 1, 7, 0),
            new(CatalogTransferAction.Decide, 1, 7, 15, Decision: Ready),
            new(CatalogTransferAction.Decide, 1, 7, 8, Decision: Ready),
            new(CatalogTransferAction.ObserveActivation, 1, 7, 15, Observation: new(37, 7)),
            new(CatalogTransferAction.ObserveActivation, 1, 7, 8, Observation: new(37, 7)),
            new(CatalogTransferAction.Claim, 1, 0, 0, Target.GroupId, Source.GroupId, 2, Range: new CatalogTransferRange(1, 3)),
        ];
        await ReplayStepsAsync((log, store, genesis, model), steps, 2, token);

        var final = Observe((await store.ReplayCommittedAsync(log, genesis, token))!);
        _ = await Assert.That(final[0].Owner == Target.GroupId && final[1].Owner == Target.GroupId && final[2] == Stable(2)).IsTrue();
        final[2] = final[2] with { Owner = Target.GroupId, Epoch = 2 };
        _ = await Assert.That(model.Accepts(final)).IsFalse();
    }

    private static async Task ReplayStepsAsync(
        (FollowerLog Log, CatalogCheckpointStore Store, CatalogGenesisFile Genesis, SlotRangeTrace Model) context,
        CatalogTransferCommand[] steps,
        ulong term,
        CancellationToken token)
    {
        foreach (var transfer in steps)
        {
            var revision = (await context.Log.GetStatusAsync(token)).LastLogIndex + 1;
            var previous = await context.Store.ReplayCommittedAsync(context.Log, context.Genesis, token);
            var final = CatalogTransferLedger.Find(previous!.Transfers, transfer.Slot)?.Batch?.Upper == null;
            var expected = Advance(context.Model, transfer, revision, final);
            await CommitAsync(context.Log, Command(revision, term, CatalogOperation.Transfer) with { Transfer = transfer }, token);
            var current = await context.Store.ReplayCommittedAsync(context.Log, context.Genesis, token);
            _ = await Assert.That(context.Model.Accepts(Observe(current!))).IsTrue().Because("the committed catalog trace must match the model");
            _ = await Assert.That(!Observe(previous).AsSpan().SequenceEqual(Observe(current!).AsSpan())).IsEqualTo(expected);
        }
    }

    private static bool Advance(SlotRangeTrace model, CatalogTransferCommand command, ulong revision, bool final = true) =>
        command.Action switch
        {
            CatalogTransferAction.Claim => model.Reserve(command.Slot, command.Range?.End ?? command.Slot + 1, command.Source, command.Target, command.Epoch, revision),
            CatalogTransferAction.BeginBatch => model.Begin(command.Slot, command.ClaimIndex, command.CursorIndex, revision),
            CatalogTransferAction.Decide => model.Decide(command.Slot, command.ClaimIndex, command.AttemptIndex),
            CatalogTransferAction.ObserveActivation => command.Observation!.Value.Index > 33 &&
                model.Publish(command.Slot, command.ClaimIndex, command.AttemptIndex, revision, final),
            _ => throw new ArgumentOutOfRangeException(nameof(command)),
        };

    private static SlotRangeObservation[] Observe(CatalogCheckpoint state)
    {
        var result = new SlotRangeObservation[3];
        for (var slot = 0; slot < result.Length; slot++)
        {
            var owner = state.Slots!.Find(slot);
            var claim = CatalogTransferLedger.Find(state.Transfers, slot);
            result[slot] = new SlotRangeObservation(
                slot,
                owner.GroupId,
                owner.Epoch,
                claim?.ClaimIndex ?? 0,
                claim?.CursorIndex ?? 0,
                claim?.Batch?.AttemptIndex ?? 0,
                claim?.Batch?.Decision != null);
        }

        return result;
    }

    private static async Task PrepareGroupsAsync(FollowerLog log, CatalogGenesisFile genesis, CancellationToken token)
    {
        await CommitAsync(log, Command(1, 1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
        await CommitAsync(log, Command(2, 1, CatalogOperation.DeclareGroup) with { Plan = Source }, token);
        await CommitAsync(log, Command(3, 1, CatalogOperation.DeclareGroup) with { Plan = Target }, token);
        await CommitAsync(log, Command(4, 1, CatalogOperation.GroupReady) with { Proof = new(Source.GroupId, Source.OperationId, 2, 2, 1) }, token);
        await CommitAsync(log, Command(5, 1, CatalogOperation.GroupReady) with { Proof = new(Target.GroupId, Target.OperationId, 2, 2, 1) }, token);
        await CommitAsync(log, Command(6, 1, CatalogOperation.PublishSlots) with { InitialOwners = [Source.GroupId] }, token);
    }

    private static async Task CommitAsync(FollowerLog log, CatalogLogCommand command, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        var request = new FollowerLogAppendRequest(command.Term == 1 ? "n1" : "n2", command.Term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(command.Index, token)).Success).IsTrue();
    }

    private static CatalogTransferCommand Claim() => new(CatalogTransferAction.Claim, 0, 0, 0, Source.GroupId, Target.GroupId, 1, Range: Span);

    private static CatalogLogCommand Command(ulong index, ulong term, CatalogOperation operation) =>
        new(CatalogLogCommand.CurrentVersion, Cluster, index, term, operation, null, null, null);

    private static FollowerLog Open(string directory) =>
        new(directory, CatalogLogCommand.GroupId, GroupComposition.Create(CatalogLogCommand.GroupId), NullLogger<FollowerLog>.Instance, TimeProvider.System);

    private static CatalogNodeIdentity Node(string name, int incarnation) =>
        new(name, Id(incarnation), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6000"), new Uri($"rediss://{name}.example:7200"));

    private static SlotRangeObservation Stable(int slot) => new(slot, Source.GroupId, 1, 0, 0, 0, false);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
