using System;
using System.IO;
using System.Text;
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

public sealed partial class RangeParticipantTransferTests
{
    /// <summary>Checks that retirement needs matching freeze.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RetirementNeedsMatchingFreeze(CancellationToken token)
    {
        using var root = new TempDirectory("range-retired-prefix");
        using var data = new TempDirectory("range-retired-entries");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var view = new ReceiverView(harness);
        var lower = RangePartitioner.Hash("alpha") < RangePartitioner.Hash("omega") ? "alpha" : "omega";
        var upper = string.Equals(lower, "alpha", StringComparison.Ordinal) ? "omega" : "alpha";
        var change = Change with { Through = HandoffBoundary.FromKey("cache", Encoding.UTF8.GetBytes(lower)) };
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, change) };
        var retire = freeze with
        {
            Position = new HandoffLogPosition(3, 2),
            Step = RangeTransferStep.Retire,
            Seal = new HandoffLogPosition(90, 4),
            Decision = new HandoffLogPosition(8, 3),
            Publication = new HandoffLogPosition(9, 3),
        };
        var decision = new RangeDecision(change, 6);
        var catalog = Catalog(decision);
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            var participant = Create();
            _ = await participant.RestoreAsync(log, 1, token);
            var held = await ApplyStageAsync(log, participant, freeze, token);
            var wrong = retire with { Freeze = new HandoffLogPosition(2, 3) };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((held, wrong), static input => input.held.ForkReplay().Append(input.wrong.Encode(), input.wrong.Position));
            _ = await Assert.That(held.HasSourceFence("cache", lower)).IsTrue();
            _ = await Assert.That(held.HasSourceFence("cache", upper)).IsFalse();
            catalog = PublishRetirement(catalog, change, retire);
            _ = await ApplyStageAsync(log, participant, retire, token);
            log.BindRangeCapture(ClusterId, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var recovered = Registry(root);
        var durable = await OpenAsync(recovered, Source, token);
        var prefix = (await Create().RestoreAsync(durable, 3, token))!;
        _ = await Assert.That(prefix.ForkReplay().Latest(change.Attempt)).IsEqualTo(retire);
        _ = await Assert.That(prefix.HasSourceFence("cache", lower)).IsFalse();
        _ = await Assert.That(prefix.Covers(ClusterId, 3, 1, 2, "cache", lower)).IsFalse();
        _ = await Assert.That(prefix.Covers(ClusterId, 3, 1, 2, "cache", upper)).IsTrue();
        _ = await Assert.That(prefix.Image.Owned[0]).IsEqualTo(Parent);
        return;

        RangeParticipant Create()
        {
            return new RangeParticipant(
            ClusterId,
            Source.GroupId,
            () => catalog,
            view.Payload,
            static (_, _) => throw new InvalidOperationException());
        }
    }

    /// <summary>Checks that retirement reclaims only retired generation.</summary>
    /// <param name="restored">Whether to restore the persisted state.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RetirementReclaimsOnlyRetiredGeneration(bool restored, CancellationToken token)
    {
        using var root = new TempDirectory("range-retirement-restart");
        using var data = new TempDirectory("range-retirement-physical");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var view = new ReceiverView(harness);
        const string ns = "cache";
        string[] names = ["a", "b", "c", "d", "e", "f"];
        Array.Sort(names, static (left, right) => RangePartitioner.Hash(left).CompareTo(RangePartitioner.Hash(right)));
        var (freeze, retire, state) = Retirement(names, ns);
        var old = new ReplicaEntryOrigin(Source.GroupId, 1);
        (string Key, ReplicaEntryOrigin Origin)[] retained =
        [
            (names[2], new ReplicaEntryOrigin(Target.GroupId, 1)), (names[3], new ReplicaEntryOrigin(Source.GroupId, 7)),
            (names[4], default), (names[5], old),
        ];
        foreach (var key in names)
            view.Track(ns, key, token);
        await SeedValueAsync(names[0], old);
        var deadline = harness.Clock.GetUtcNow().AddSeconds(1).UtcDateTime;
        await harness.Cache.SetEntryAsync(
            NewOperationId(),
            new CacheKey(ns, names[1]),
            new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("expired"), ExpiresUtc = deadline, Version = 1, ReplicaOrigin = old },
            null,
            (true, null),
            token);
        harness.Clock.Advance(TimeSpan.FromSeconds(2));
        foreach (var (key, origin) in retained)
            await SeedValueAsync(key, origin);

        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);
        await AppendAsync(log, freeze, token);
        await AppendAsync(log, retire, token);
        var through = restored ? 3UL : 2UL;
        _ = await Assert.That((await log.AdvanceAppliedAsync(through, token)).Success).IsTrue();
        var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Source.StorageId, "a")
        {
            ReplicaGroup = Source.GroupId,
            RangeCluster = ClusterId,
            RangeParticipant = new RangeParticipant(ClusterId, Source.GroupId, () => state, view.Payload, static (_, _) => throw new InvalidOperationException()),
        };
        await applier.CatchUpAsync(log, through, 3, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        await journal.ShutdownAsync();
        _ = await Assert.That(harness.ReadFrames(token).FindAll(static frame =>
            frame.Operation == Storage.Journaling.Abstractions.JournalOperationKind.Remove)).Count().IsEqualTo(2);
        await AssertRetiredAsync(harness.Physical, names[0], retained, token);
        await AssertRetiredAsync(await harness.RecoverAsync(token), names[0], retained, token);
        return;

        ValueTask SeedValueAsync(string key, ReplicaEntryOrigin origin)
        {
            return harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey(ns, key), Entry("identical-value").WithReplicaOrigin(in origin), null, (true, null), token);
        }
    }

    private static async Task AssertRetiredAsync(
        ICacheOwner<StoredValue> physical,
        string reclaimed,
        (string Key, ReplicaEntryOrigin Origin)[] retained,
        CancellationToken token)
    {
        const string ns = "cache";
        _ = await Assert.That(physical.GetEntry(new CacheKey(ns, reclaimed), token)).IsNull();
        foreach (var (key, origin) in retained)
        {
            var entry = physical.GetEntry(new CacheKey(ns, key), token);
            _ = await Assert.That(entry).IsNotNull();
            _ = await Assert.That(entry!.ReplicaOrigin == origin).IsTrue();
            _ = await Assert.That(Encoding.UTF8.GetString(entry.Value.Memory.Span)).IsEqualTo("identical-value");
        }
    }

    private static CatalogCheckpoint PublishRetirement(CatalogCheckpoint catalog, RangeChange change, RangeTransferRecord retire)
    {
        var decision = new RangeDecision(
            change,
            6,
            Cut,
            retire.Seal,
            retire.Digest,
            8,
            false,
            new HandoffLogPosition(91, 4),
            9,
            DecisionTerm: 3,
            PublicationTerm: 3);
        var ranges = catalog.Ranges!;
        return catalog with
        {
            Ranges = ranges with
            {
                Metadata = ranges.Metadata with { Decisions = [decision], Overlays = [RangeBatchLedger.Overlay(decision)] },
            },
        };
    }

    private static (RangeTransferRecord Freeze, RangeTransferRecord Retire, CatalogCheckpoint State) Retirement(string[] names, string ns)
    {
        var change = Change with { Through = HandoffBoundary.FromKey(ns, Encoding.UTF8.GetBytes(names[4])) };
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, change) };
        var retire = freeze with
        {
            Position = new HandoffLogPosition(3, 2),
            Step = RangeTransferStep.Retire,
            Seal = new HandoffLogPosition(90, 4),
            Decision = new HandoffLogPosition(8, 3),
            Publication = new HandoffLogPosition(9, 3),
        };
        var decision = new RangeDecision(
            change,
            6,
            Cut,
            retire.Seal,
            retire.Digest,
            8,
            false,
            new HandoffLogPosition(91, 4),
            9,
            retire.Position,
            10,
            3,
            3);
        var state = Catalog(decision);
        var ranges = state.Ranges!;
        state = state with { Ranges = ranges with { Routes = [Parent], Metadata = ranges.Metadata with { Overlays = [RangeBatchLedger.Overlay(decision)] } } };
        return (freeze, retire, state);
    }
}
