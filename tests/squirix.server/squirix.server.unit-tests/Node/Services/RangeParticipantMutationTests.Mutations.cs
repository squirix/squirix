using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantTests;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies mutation authority, installation, and retry collection.</summary>
public sealed partial class RangeParticipantMutationTests
{
    /// <summary>X20. A cold source replays the committed removal and its exact retry receipt before the final fence.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task MutationBeforeFreezeRestoresExactReceipt(CancellationToken token)
    {
        using var root = new TempDirectory("range-mutation-source");
        using var data = new TempDirectory("range-mutation-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var mutation = Removal(2);
        var expected = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        var authority = new RangeMutationCodec(ClusterId, Parent, 1);
        var freeze = Freeze with { Position = new(3, 2), Freeze = new(3, 2) };
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            var foreign = authority with { Route = Parent with { Owner = Target.GroupId } };
            _ = await Assert.That(await TryAppendAsync(registry, foreign, mutation, token)).IsFalse();
            _ = await Assert.That(await TryAppendAsync(registry, authority, mutation with { Term = 1 }, token)).IsFalse();
            _ = await Assert.That(await TryAppendAsync(registry, authority, mutation, token)).IsTrue();
            _ = await log.AdvanceCommitAsync(2, token);
            _ = await log.AdvanceAppliedAsync(2, token);
            await AppendAsync(log, freeze, token);
            _ = await log.AdvanceAppliedAsync(3, token);
        }

        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, Source, token);
        var source = MutationParticipant(harness);
        var current = await source.RestoreAsync(durable, 3, token);
        _ = await Assert.That(current!.Image.Applied).IsEqualTo(freeze.Position);
        _ = await Assert.That(current.Image.Receipts.Length).IsEqualTo(1);
        var actual = current.Image.Receipts[0];
        _ = await Assert.That(actual.OperationScope).IsEqualTo(expected.OperationScope);
        _ = await Assert.That(actual.OperationId).IsEqualTo(expected.OperationId);
        _ = await Assert.That(actual.Kind).IsEqualTo(expected.Kind);
        _ = await Assert.That((actual.LogIndex, actual.Term)).IsEqualTo((2UL, 2UL));
        _ = await Assert.That(actual.OperationFingerprint.Span.SequenceEqual(expected.OperationFingerprint.Span)).IsTrue();
        _ = await Assert.That(actual.RoutingKey.Span.SequenceEqual("gone"u8)).IsTrue();
        _ = await Assert.That(actual.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
        _ = await Assert.That(current.Covers(ClusterId, 3, 1, 2, "cache", "gone")).IsFalse();
        var suffix = await RangeLogSuffix.ReadSuffixAsync(durable, Identity, new(1, 1), freeze, 3, token);
        _ = await Assert.That(suffix!.Count).IsEqualTo(2);
        _ = await Assert.That(authority.Decode(suffix[0].Payload, Cut).OperationId).IsEqualTo(actual.OperationId);
        _ = await Assert.That(suffix[1].PayloadSpan.SequenceEqual(freeze.Encode())).IsTrue();
    }

    /// <summary>X04/X20. A well-formed record cannot cross an ownership epoch or mutate a frozen source interval.</summary>
    /// <param name="frozen">Use the current generation after the fence instead of a different generation.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ColdRecoveryRefusesUnauthorizedMutation(bool frozen, CancellationToken token)
    {
        using var root = new TempDirectory("range-invalid-mutation");
        using var data = new TempDirectory("range-invalid-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var index = frozen ? 3UL : 2UL;
        var authority = new RangeMutationCodec(ClusterId, frozen ? Parent : Parent with { Epoch = 2 }, 1);
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            if (frozen)
            {
                await AppendAsync(log, Freeze, token);
                _ = await log.AdvanceAppliedAsync(2, token);
            }

            _ = await Assert.That(await TryAppendAsync(registry, authority, Removal(index), token)).IsTrue();
            _ = await log.AdvanceCommitAsync(index, token);
            _ = await log.AdvanceAppliedAsync(index, token);
        }

        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, Source, token);
        var source = MutationParticipant(harness);
        _ = await Assert.That(source.RestoreAsync(durable, index, token).AsTask()).Throws<InvalidDataException>();
        _ = await Assert.That(source.Capture(index).IsEmpty).IsTrue();
        _ = await Assert.That(source.Capture(index - 1).IsEmpty).IsTrue();
    }

    /// <summary>X14. A frozen second member excludes the entire remove and cannot become an eviction victim.</summary>
    [Test]
    public async Task RevalidateEveryMemberAtSerialization()
    {
        var anchor = Removal(3) with { KeyPayload = System.Text.Encoding.UTF8.GetBytes("alpha"), RangeFramed = true };
        var keys = ReplicaAtomicRemove.ValidateKeys(["omega", "alpha"]);
        var atomic = anchor with
        {
            MutationKind = ReplicaAtomicRemove.Kind,
            MutationPayload = ReplicaAtomicRemove.EncodeKeys(keys),
            OutcomePayload = ReplicaAtomicRemove.EncodeRemoved(2),
        };
        var initial = Image(Source);
        var bytes = RangeMutationAuthority.Prepare(new RangeServingPrefix(initial), null, in atomic);
        var decoded = RangeMutationCodec.Read(bytes, new(3, 2), out var authority);
        _ = await Assert.That(authority.Route).IsEqualTo(Parent);
        _ = await Assert.That(ReplicaAtomicRemove.ReadKeys(in decoded).AsSpan().SequenceEqual(keys)).IsTrue();

        var policy = new ReplicaEntryPolicy(ClusterId, true);
        var owner = Parent.Owner.ToString("N");
        _ = await Assert.That(policy.IsWellFormed(owner, new FollowerLogEntry(3, 2, bytes))).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(owner, new FollowerLogEntry(3, 2, ReplicaLogCodec.Encode(in atomic)))).IsFalse();
        _ = await Assert.That(RangeMutationAuthority.Resolve(new RangeServingPrefix(initial), null, atomic with { RangeFramed = false })).IsNull();

        // A group can own both children. A single authority frame may still cover only one child.
        var boundary = Math.Max(RangePartitioner.Hash("alpha"), RangePartitioner.Hash("omega"));
        var left = new RangeRoute(Guid.NewGuid(), 0, boundary, Parent.Owner, 2);
        var right = new RangeRoute(Guid.NewGuid(), boundary, Parent.End, Parent.Owner, 2);
        var split = new RangeServingPrefix(initial with { Owned = [left, right] });
        _ = await Assert.That(RangeMutationAuthority.Resolve(split, null, anchor)).IsNotNull();
        _ = await Assert.That(RangeMutationAuthority.Resolve(split, null, anchor with { KeyPayload = System.Text.Encoding.UTF8.GetBytes("omega") })).IsNotNull();
        _ = await Assert.That(RangeMutationAuthority.Resolve(split, null, decoded)).IsNull();
        _ = NodeExceptionAssert.For<ServerCallException>().Throws((split, atomic), static input => RangeMutationAuthority.Prepare(input.split, null, in input.atomic));

        var interval = RangePartitioner.Hash("alpha") < RangePartitioner.Hash("omega")
            ? Identity with { After = HandoffBoundary.FromKey("cache", "alpha"u8) }
            : Identity with { Through = HandoffBoundary.FromKey("cache", "omega"u8) };
        var fence = Freeze with { Identity = interval };
        var held = new RangeServingPrefix(initial with { Applied = Cut, History = [fence.Encode()] });
        _ = await Assert.That(RangeMutationAuthority.Resolve(held, null, anchor)).IsNotNull();
        _ = await Assert.That(RangeMutationAuthority.Resolve(held, null, atomic)).IsNull();
        _ = await Assert.That(RangeMutationAuthority.Resolve(held, null, anchor with { EvictedKey = "omega" })).IsNull();
        var expiration = anchor with
        {
            KeyPayload = System.Text.Encoding.UTF8.GetBytes("omega"),
            OperationScope = ReplicaExpirationOperationId.OperationScope,
            RecordKind = GroupRecordKinds.Expiration,
            MutationKind = ReplicaMutationKinds.Expire,
        };
        _ = await Assert.That(RangeMutationAuthority.Resolve(held, null, expiration)).IsNull();
        _ = NodeExceptionAssert.For<ServerCallException>().Throws((held, expiration), static input => RangeMutationAuthority.Prepare(input.held, null, in input.expiration));
        _ = NodeExceptionAssert.For<ServerCallException>().Throws((held, atomic), static input => RangeMutationAuthority.Prepare(input.held, null, in input.atomic));
    }

    internal static ReplicaLogRecord Removal(ulong index)
    {
        var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var operation = Guid.CreateVersion7(time).ToString("N");
        return new ReplicaLogRecord(
            index,
            2,
            operation,
            "cache",
            ReplicaOperationFingerprints.Remove(operation, "cache", "gone"),
            GroupRecordKinds.UserMutation,
            "cache",
            System.Text.Encoding.UTF8.GetBytes("gone"),
            ReplicaMutationKinds.Remove,
            default,
            ReplicaOutcomeCodec.Applied,
            0,
            time.UtcTicks,
            0);
    }

    internal static async Task<bool> TryAppendAsync(
        ReplicaGroupRegistry registry,
        RangeMutationCodec authority,
        ReplicaLogRecord mutation,
        CancellationToken token)
    {
        var index = mutation.LogIndex;
        var entry = new FollowerLogEntry(index, 2, authority.Encode(in mutation));
        var follower = new ReplicaFollower(registry, new SourceMembers());
        var batch = new FollowerBatch([entry], "b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1);
        return (await follower.AppendAsync(Source.StorageId, registry.TopologyFingerprint, 1, batch, token)).Success;
    }

    private static RangeParticipant MutationParticipant(FusedWriteHarness harness)
    {
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        return new RangeParticipant(
            ClusterId,
            Source.GroupId,
            static () => Catalog(new RangeDecision(Change, 6)),
            payload,
            static (_, _) => throw new InvalidOperationException("Unexpected source activation."));
    }

    private sealed class SourceMembers : IReplicaMembership
    {
        public bool IsMember(string groupId, string nodeId) => string.Equals(groupId, Source.StorageId, StringComparison.Ordinal) &&
            (string.Equals(nodeId, "a", StringComparison.Ordinal) || string.Equals(nodeId, "b", StringComparison.Ordinal) || string.Equals(nodeId, "c", StringComparison.Ordinal));
    }
}
