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
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeReplaySetup;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies durable recovery, replay ordering, and quota enforcement.</summary>
public sealed partial class RangeParticipantReplayTests
{
    /// <summary>X08/X10/X18/X24. Discard the sealing journal, interrupt a survivor at an item boundary, and replay its committed activation.</summary>
    /// <param name="stopAfter">Number of installed values before the interrupted apply returns.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The expected installation boundary was skipped.</exception>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task SurvivorReplaysUnpublishedActivation(int stopAfter, CancellationToken token)
    {
        using var root = new TempDirectory("range-survivor");
        using var data = new TempDirectory("range-survivor-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var interrupted = new InterruptedInstall(harness.Cache, stopAfter);
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, interrupted);
        var bytes = await ExportValuesAsync(token, includeTail: true);
        var previous = Entry("prior").WithReplicaOrigin(new ReplicaEntryOrigin(Target.GroupId, 1));
        inventory.Set(new SlotKey("cache", "first"), new SlotEntry<SlotValue>(SlotValue.FromText("first")), token);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", "first"), previous, null, (true, null), token);
        var (chunk, seal) = Recovery.CreateRecords(bytes);
        var activate = seal with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(8, 3) };
        var publish = activate with { Position = new HandoffLogPosition(5, 2), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(10, 3) };
        var decision = new RangeDecision(Change, 6);
        decision = await Recovery.StageLeaderAsync(root, decision, (chunk, seal, bytes), Create, token);

        await Recovery.InterruptInstallAsync(root, Create, (seal, activate), interrupted, stopAfter, token);

        await Recovery.ReplayActivationAsync(root, (Create, Publish), (activate, publish), inventory, harness, token);

        var key = new CacheKey("cache", "first");
        var overwrite = new NodeCacheEntry<StoredValue>(StoredValue.FromText("newer"), 13)
            .WithReplicaOrigin(new ReplicaEntryOrigin(Target.GroupId, 6));
        await harness.Cache.SetEntryAsync(NewOperationId(), key, overwrite, null, (true, null), token);
        await using var reopened = Registry(root);
        var compacted = await OpenAsync(reopened, Target, token);
        var published = decision;
        decision = new RangeDecision(Change, 6);
        _ = await Assert.That(Create().RestoreAsync(compacted, 5, token).AsTask()).Throws<ReplicaUnseededException>();
        decision = published;
        var restored = await Create().RestoreAsync(compacted, 5, token);
        _ = await Assert.That(restored!.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(publish);
        await VerifyImportedOutcomeAsync(restored.Image);
        _ = await Assert.That(restored.Image.Receipts[0].OperationId).IsEqualTo("00000000000a70008000000000000000");
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((restored, activate), static input => input.restored.ForkReplay().Append(input.activate.Encode(), input.activate.Position));
        var duplicate = activate with { Position = new HandoffLogPosition(7, 3) };
        _ = NodeExceptionAssert.For<ServerCallException>().Throws((restored, duplicate), static input => ReplicaGroupCommitterCommits.PreviewRangeProposal(input.restored, input.duplicate.Encode(), input.duplicate.Position));
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(key, token)!.Version).IsEqualTo(13L);

        await Recovery.VerifyObsoleteAsync((harness, journal), (inventory, payload), previous, restored, publish, token);
        return;

        void Publish()
        {
            decision = decision with { Applied = activate.Position, Published = 10, PublicationTerm = 3 };
        }

        RangeParticipant Create()
        {
            return new RangeParticipant(ClusterId, Target.GroupId, () => Catalog(decision), payload, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>X09/X11. Releasing a later transfer never releases the earlier journal pin or permits a voting generation change.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task EarlierSourcePinSurvivesSiblingRelease(CancellationToken token)
    {
        using var root = new TempDirectory("range-shared-journal");
        using var data = new TempDirectory("range-shared-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var left = Parent with { End = 1UL << 63 };
        var right = Parent with { Id = Guid.NewGuid(), Start = 1UL << 63 };
        var first = Recovery.Reserve(in left, 6);
        var second = Recovery.Reserve(in right, 7);
        var a = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, first.Change) };
        var b = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, second.Change), Freeze = new HandoffLogPosition(3, 2), Position = new HandoffLogPosition(3, 2) };
        var releaseB = b with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.ReleaseFence, Decision = new HandoffLogPosition(8, 3) };
        var releaseA = a with { Position = new HandoffLogPosition(5, 2), Step = RangeTransferStep.ReleaseFence, Decision = new HandoffLogPosition(9, 3) };
        var seed = Image(Source) with { Owned = [left, right] };
        await Recovery.ReleaseSiblingAsync(root, seed, (a, b, releaseB), Create, Release, token);

        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, Source, token);
        var successor = Create();
        var state = await successor.RestoreAsync(durable, 4, token);
        var replay = state!.ForkReplay();
        _ = await Assert.That(replay.Pins(2)).IsTrue();
        _ = await Assert.That(replay.Latest(b.Identity.Attempt)!.Step).IsEqualTo(RangeTransferStep.ReleaseFence);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(replay, static input => input.Reconfigure(5));
        await Recovery.VerifyPinAsync(state, durable, a, token);
        first = first with { Aborted = true, Decision = 9, DecisionTerm = 3 };
        await AppendAsync(durable, releaseA, token);
        var released = await successor.ApplyAsync(releaseA, token);
        _ = await durable.AdvanceAppliedAsync(5, token);
        _ = await Assert.That(released.ForkReplay().Reconfigure(6).Pins(5)).IsFalse();
        durable.BindRangeCapture(ClusterId, successor.Capture);
        _ = await Assert.That(await durable.CompactThroughAsync(5, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        return;

        void Release()
        {
            second = second with { Aborted = true, Decision = 8, DecisionTerm = 3 };
        }

        RangeParticipant Create()
        {
            return new RangeParticipant(
                ClusterId,
                Source.GroupId,
                () => new CatalogCheckpoint(ClusterId, 10, null)
                {
                    Ranges = new RangeCatalogState(
                        5,
                        [left, right],
                        new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []) { Decisions = [first, second] }),
                },
                payload,
                static (_, _) => throw new InvalidOperationException("Unexpected source activation."));
        }
    }

    /// <summary>X20. One generation must account for the full mutation suffix, including a deletion and the last pre-fence write.</summary>
    [Test]
    public async Task PrecopyCannotSpliceReplacementExporter()
    {
        var anchor = new HandoffLogPosition(1, 1);
        var codec = new RangeMutationCodec(ClusterId, Parent, 1);
        var fence = Freeze with { Freeze = new HandoffLogPosition(5, 3), Position = new HandoffLogPosition(5, 3) };
        var write = new ReplicaLogRecord(
            2,
            2,
            "op",
            "scope",
            ReadOnlyMemory<byte>.Of(1),
            "kind",
            "cache",
            System.Text.Encoding.UTF8.GetBytes("first"),
            "set",
            System.Text.Encoding.UTF8.GetBytes("new"),
            ReadOnlyMemory<byte>.Of(4),
            5,
            6,
            7);
        var deleted = write with { LogIndex = 3, OperationId = "delete", KeyPayload = System.Text.Encoding.UTF8.GetBytes("gone"), MutationKind = "remove" };
        var last = write with { LogIndex = 4, Term = 3, OperationId = "latest", MutationPayload = System.Text.Encoding.UTF8.GetBytes("latest") };
        FollowerLogEntry[] suffix =
        [
            new(2, 2, codec.Encode(in write)), new(3, 2, codec.Encode(in deleted)), new(4, 3, codec.Encode(in last)), new(5, 3, fence.Encode()),
        ];
        var complete = new FollowerLogEntriesRead(true, 1, 1, 5, 5, suffix);
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in complete, anchor, fence)!.Count).IsEqualTo(4);
        var missing = complete with { Entries = [suffix[0], suffix[2], suffix[3]] };
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in missing, anchor, fence)).IsNull();
        var duplicate = complete with { Entries = [suffix[0], suffix[1], suffix[1], suffix[3]] };
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in duplicate, anchor, fence)).IsNull();
        var foreign = codec with { Route = Parent with { Epoch = 2 } };
        var replaced = complete with { Entries = [suffix[0], new FollowerLogEntry(3, 2, foreign.Encode(in deleted)), suffix[2], suffix[3]] };
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in replaced, anchor, fence)).IsNull();
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(complete with { CommitIndex = 4 }, anchor, fence)).IsNull();
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in complete, anchor with { Term = 2 }, fence)).IsNull();
    }

    /// <summary>Replay must split the physical effects of a single WAL entry at the committed cursor.</summary>
    /// <param name="atomic">Whether to replay an atomic removal.</param>
    /// <param name="moveVictim">Whether the victim belongs to the moved range.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task ReplaySeparatesRetiredAndRetainedKeys(bool atomic, bool moveVictim, CancellationToken token)
    {
        using var root = new TempDirectory("range-split-replay");
        using var data = new TempDirectory("range-split-data");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var fixture = new QuotaFixture(harness);
        await using var registry = Registry(root);
        var log = await fixture.OpenGroupAsync(registry, token);
        var victim = new CacheKey("cache", "held");
        var incoming = new CacheKey("cache", "gone");
        var factory = fixture.Factory(fixture.Owner.InspectGrant);
        var image = await fixture.CommitAsync(log, fixture.Set(factory, victim, 2), token);
        var change = fixture.Move;
        if (!moveVictim)
            change = change with { After = change.Through, Through = change.After };

        var mutation = fixture.Set(factory, incoming, 3).CanonicalPayload;
        var (entry, replay) = await Recovery.RestoreRetiredAsync((fixture, harness), log, (change, image), (mutation, atomic), token);
        var moved = moveVictim ? victim : incoming;
        var retained = moveVictim ? incoming : victim;
        await SeedKeyAsync(moved, Target.GroupId, 99);
        if (!moveVictim || atomic)
            await SeedKeyAsync(retained, fixture.Plan.GroupId, 2);

        _ = await Assert.That(replay.ApplyMutationAsync(entry, harness.Cache, null, token, 4).AsTask()).Throws<ReplicaUnseededException>();
        _ = await Assert.That(Read(moved)?.Value.Integer).IsEqualTo(99L);
        _ = await Assert.That(Read(retained)?.Value.Integer).IsEqualTo(moveVictim && !atomic ? default(long?) : 2L);
        var next = await replay.ApplyMutationAsync(entry, harness.Cache, null, token, 5);
        _ = await Assert.That(next.Image.Receipts.Length).IsEqualTo(2);
        _ = await Assert.That(Read(moved)?.Value.Integer).IsEqualTo(99L);
        _ = await Assert.That(Read(moved)?.ReplicaOrigin.Group).IsEqualTo(Target.GroupId);
        _ = await Assert.That(Read(retained)?.Value.Integer).IsEqualTo(moveVictim && !atomic ? 3L : default(long?));
        return;

        NodeCacheEntry<StoredValue>? Read(CacheKey key)
        {
            return harness.Physical.RawReader.GetEntryRaw(key, token);
        }

        async Task SeedKeyAsync(CacheKey key, Guid group, long number)
        {
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(number), 1)
                .WithReplicaOrigin(new ReplicaEntryOrigin(group, Convert.ToUInt64(number)));
            await ReplicaCacheApplier.SetReplicaEntryAsync(harness.Cache, Guid.NewGuid().ToString("N"), key, value, null, token);
        }
    }
}
