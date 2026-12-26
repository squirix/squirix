using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Projects quorum, prefix recovery and ReadIndex decisions into the response model. Leaders and log deliveries are supplied by the fixture.</summary>
public sealed partial class RangeServingResponseTests
{
    private const string Cache = "cache";
    private const string Key = "moving";
    private static readonly Guid Cluster = Guid.NewGuid();
    private static readonly Guid Source = Guid.NewGuid();
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);

    private static readonly Guid Target = Guid.NewGuid();
    private static readonly RangeResponseVoter[] Voters = [new(Guid.NewGuid(), 1), new(Guid.NewGuid(), 1), new(Guid.NewGuid(), 1)];

    /// <summary>X05, X14, X19. A frozen key loses authority while a disjoint key remains writable across recovery.</summary>
    /// <param name="hit">Whether the held read initially had a value.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HeldLookupCannotSurviveFenceOrRetirement(bool hit, CancellationToken token)
    {
        var trace = await StartAsync();
        var hash = RangePartitioner.Hash(Key);
        var route = Parent with { Start = hash, End = (UInt128)hash + 1 };
        const string stationary = "stationary";
        var otherHash = RangePartitioner.Hash(stationary);
        var other = new RangeRoute(Guid.NewGuid(), otherHash, (UInt128)otherHash + 1, Source, 1);
        RangeRoute[] owned = hash < otherHash ? [route, other] : [other, route];
        var before = Image(Source, new HandoffLogPosition(3, 1), owned, []);
        var prefix = Recover(before);
        _ = await Assert.That(trace.Serve(Cache, stationary, Source, 1)).IsTrue();
        _ = await Assert.That(Covers(prefix, Key) && Covers(prefix, stationary)).IsTrue();
        if (hit)
            await ApplyAsync(trace, Write(Source, 1, 1, 1, 3, "before", "old"), 0);

        _ = await Assert.That(trace.InvokeRead(Cache, Key, "held", 2)).IsTrue();
        var rounds = new ReplicaReadIndexRound(1, 3, 0);
        var held = rounds.ConfirmAsync(3UL, static i => i, static _ => { }, token);
        var reply = new FollowerLogAppendResult(true, string.Empty, 1, 3);
        rounds.Observe(rounds.Ticket(), 1, in reply);
        var heldIndex = await held;
        _ = await Assert.That(heldIndex).IsEqualTo(3UL);
        var id = new RangeTransferIdentity(Cluster, Guid.NewGuid(), Guid.NewGuid(), route, hash, route.End, Target, 1, 1, null, null);
        var barrier = new HandoffLogPosition(4, 1);
        var freeze = new RangeTransferRecord(id, barrier, RangeTransferStep.Freeze, barrier, 0, ReplicaTargetStageDigest.Empty);
        var frozen = Recover(before with { Applied = barrier, History = [freeze.Encode()] });
        _ = await Assert.That(Covers(frozen, Key)).IsFalse();
        _ = await Assert.That(Covers(frozen, stationary)).IsTrue();
        _ = await Assert.That(trace.Fence(Cache, Key, Source, 1)).IsTrue();

        var seal = new RangeTransferRecord(
            id,
            new HandoffLogPosition(2, 1),
            RangeTransferStep.Seal,
            barrier,
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(2, 1));
        var activate = seal with { Position = new HandoffLogPosition(3, 1), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(8, 1) };
        var publish = activate with { Position = new HandoffLogPosition(4, 1), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(9, 1) };
        var target = Image(Target, activate.Position, [], [seal.Encode(), activate.Encode()]);
        _ = await Assert.That(Covers(Recover(target), Key)).IsFalse();
        var successor = route with { Id = Guid.NewGuid(), Owner = Target, Epoch = 2 };
        var published = Recover(target with { Owned = [successor], Applied = publish.Position, History = [.. target.History, publish.Encode()] });
        _ = await Assert.That(Covers(published, Key)).IsTrue();
        _ = await Assert.That(trace.Establish(Target, 1, 1, in Voters[0], Voters)).IsTrue();
        _ = await Assert.That(trace.Serve(Cache, Key, Target, 2)).IsTrue();
        await ApplyAsync(trace, Write(Target, 1, 2, 4, 5, "overwrite", "new"), 0);

        await VerifyRetiredAsync(trace, before, other, freeze, publish, heldIndex, stationary);
        await VerifyOldResponseAsync(trace, heldIndex, hit, stationary);
    }

    /// <summary>X04. A durable success for a replacement item cannot fill the displaced leader's quorum.</summary>
    [Test]
    public async Task ReplacementCannotCompleteOldRequest()
    {
        var trace = await StartAsync();
        var original = Write(Source, 1, 1, 1, 4, "queued", "old");
        var replacement = Write(Source, 2, 1, 2, 4, "replacement", "new");
        var old = Prepare(original);
        var other = Prepare(replacement);
        var quorum = new ReplicaCommitQuorum(3, 3);
        _ = await Assert.That(quorum.TryRecord(0, Ack(old), old)).IsTrue();
        _ = await Assert.That(quorum.TryRecord(1, Ack(old) with { Term = replacement.Term }, old)).IsFalse();
        _ = await Assert.That(quorum.TryRecord(1, Ack(other), old)).IsFalse();
        _ = await Assert.That(quorum.TryRecord(2, Ack(other) with { Term = 1 }, old)).IsFalse();
        _ = await Assert.That(quorum.FindCommitIndex(3, 4)).IsEqualTo(3UL);
        _ = await Assert.That(trace.Apply(original, in Voters[0], [new RangeResponseReply(original, Voters[0], 1, true), new RangeResponseReply(replacement, Voters[1], 2, true)]))
                        .IsFalse();
        _ = await Assert.That(trace.Establish(Source, 2, 1, in Voters[1], Voters)).IsTrue();
        await ApplyAsync(trace, replacement, 1);
        _ = await Assert.That(trace.Acknowledge(original)).IsFalse();
        _ = await Assert.That(trace.Acknowledge(replacement with { Operation = original.Operation })).IsFalse();
        _ = await Assert.That(trace.Establish(Source, 3, 1, in Voters[2], Voters)).IsTrue();
        _ = await Assert.That(trace.Acknowledge(original)).IsFalse();
        _ = await Assert.That(trace.Acknowledge(replacement)).IsTrue();
    }

    /// <summary>X21. The second read arrives after the write but before the preceding round has finished.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(5000)]
    public async Task WarmConnectionRequiresNewRoundAfterAck(CancellationToken token)
    {
        var trace = await StartAsync();
        var rounds = new ReplicaReadIndexRound(1, 3, 0);
        var started = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = rounds.ConfirmAsync(3UL, static i => i, static _ => { }, token);
        var ticket = rounds.Ticket();
        await ApplyAsync(trace, Write(Source, 1, 1, 2, 4, "write", "latest"), 0);
        _ = await Assert.That(trace.InvokeRead(Cache, Key, "read", 3)).IsTrue();
        var second = rounds.ConfirmAsync(4UL, static i => i, _ => started.SetResult(rounds.Ticket()), token);
        var old = new FollowerLogAppendResult(true, string.Empty, 1, 3);
        rounds.Observe(ticket, 1, in old);
        _ = await Assert.That(await first).IsEqualTo(3UL);
        var current = await started.Task.WaitAsync(token);
        _ = await Assert.That(current > ticket).IsTrue();
        rounds.Observe(ticket, 2, in old);
        _ = await Assert.That(second.IsCompleted).IsFalse();
        var borrowed = Write(Source, 1, 1, 1, 3, "read", null);
        _ = await Assert.That(trace.Read(borrowed, in Voters[0], Votes(borrowed), 4, "latest")).IsFalse();
        var reply = new FollowerLogAppendResult(true, string.Empty, 1, 4);
        rounds.Observe(current, 1, in reply);
        var index = await second;
        _ = await Assert.That(index).IsEqualTo(4UL);
        var fresh = borrowed with { Sequence = 4, Index = index };
        _ = await Assert.That(trace.Read(fresh, in Voters[0], Votes(fresh), index, null)).IsFalse();
        _ = await Assert.That(trace.Read(fresh, in Voters[0], Votes(fresh), index, "latest")).IsTrue();
    }

    private static ReplicaDurableAcknowledgement Ack(PreparedReplicaMutation mutation) => new(
        mutation.GroupId,
        mutation.Term,
        mutation.LogIndex,
        mutation.OperationFingerprint,
        mutation.PayloadChecksum,
        true,
        true);

    private static async Task ApplyAsync(RangeResponseTrace trace, RangeResponseRound round, int leader)
    {
        var mutation = Prepare(round);
        var quorum = new ReplicaCommitQuorum(3, mutation.LogIndex - 1);
        var ack = Ack(mutation);
        var votes = new RangeResponseReply[2];
        for (var slot = 0; slot < votes.Length; slot++)
        {
            var recorded = quorum.TryRecord(slot, in ack, mutation);
            votes[slot] = new RangeResponseReply(round, Voters[slot], ack.Term, recorded);
        }

        _ = await Assert.That(quorum.FindCommitIndex(mutation.LogIndex - 1, mutation.LogIndex)).IsEqualTo(round.Index);
        _ = await Assert.That(trace.Apply(round, in Voters[leader], votes)).IsTrue();
        _ = await Assert.That(trace.Acknowledge(round)).IsTrue();
    }

    private static bool Covers(RangeServingPrefix prefix, string key) => prefix.Covers(Cluster, prefix.Image.Applied.Index, 1, prefix.Image.Applied.Term, Cache, key);

    private static RangeGroupImage Image(Guid group, HandoffLogPosition applied, RangeRoute[] owned, ReadOnlyMemory<byte>[] history) => new(
        Cluster,
        group,
        1,
        applied,
        owned,
        [new RangeRejectionFloor(0, RangeBoundaryCodec.EndOfSpace, -1)],
        [],
        history)
    {
        Grants = [new RangeGrantState(Cache, 1, 10, 5, 5, 1, [])],
    };

    private static PreparedReplicaMutation Prepare(RangeResponseRound round) => new(
        new ReplicaOperationIdentity(round.Group.ToString("N"), round.Cache, round.Operation, Encoding.UTF8.GetBytes(round.Operation)),
        round.Term,
        round.Index,
        new ReplicaMutationPayload(Encoding.UTF8.GetBytes(round.Value!), Encoding.UTF8.GetBytes("ok"), 1));

    private static RangeServingPrefix Recover(RangeGroupImage image) =>
        RangeServingPrefix.Recover(Cluster, image.Group.ToString("N"), image.Configuration, image.Applied, image.Pack());

    private static async Task<RangeResponseTrace> StartAsync()
    {
        var trace = new RangeResponseTrace();
        _ = await Assert.That(trace.Establish(Source, 1, 1, in Voters[0], Voters)).IsTrue();
        _ = await Assert.That(trace.Serve(Cache, Key, Source, 1)).IsTrue();
        return trace;
    }

    private static async Task VerifyOldResponseAsync(RangeResponseTrace trace, ulong heldIndex, bool hit, string stationary)
    {
        var old = Write(Source, 1, 1, 3, heldIndex, "held", null);
        _ = await Assert.That(trace.Read(old, in Voters[0], Votes(old), heldIndex, hit ? "old" : null)).IsFalse();
        var denied = Write(Source, 2, 1, 5, 7, "batch-0", "forbidden");
        _ = await Assert.That(trace.Apply(denied, in Voters[1], Votes(denied))).IsFalse();
        var independent = denied with { Key = stationary, Operation = "batch-1", Ordinal = 1, Value = "allowed" };
        await ApplyAsync(trace, independent, 1);
        _ = await Assert.That(trace.Acknowledge(denied)).IsFalse();
        _ = await Assert.That(trace.Acknowledge(independent with { Ordinal = 0 })).IsFalse();
        _ = await Assert.That(trace.InvokeRead(Cache, Key, "fresh", 6)).IsTrue();
        var fresh = Write(Target, 1, 2, 7, 5, "fresh", null);
        _ = await Assert.That(trace.Read(fresh, in Voters[0], Votes(fresh), 5, "new")).IsTrue();
    }

    private static async Task VerifyRetiredAsync(
        RangeResponseTrace trace,
        RangeGroupImage before,
        RangeRoute other,
        RangeTransferRecord freeze,
        RangeTransferRecord publish,
        ulong heldIndex,
        string stationary)
    {
        var retire = publish with { Position = new HandoffLogPosition(5, 1), Step = RangeTransferStep.Retire };
        var retired = Recover(before with { Owned = [other], Applied = new HandoffLogPosition(6, 2), History = [freeze.Encode(), retire.Encode()] });
        _ = await Assert.That(trace.Establish(Source, 2, 1, in Voters[1], Voters)).IsTrue();
        _ = await Assert.That(retired.Covers(Cluster, heldIndex, 1, 1, Cache, Key)).IsFalse();
        _ = await Assert.That(Covers(retired, Key)).IsFalse();
        _ = await Assert.That(Covers(retired, stationary)).IsTrue();
        var compacted = Recover(retired.Image with { History = [] });
        _ = await Assert.That(Covers(compacted, Key)).IsFalse();
        _ = await Assert.That(Covers(compacted, stationary)).IsTrue();
    }

    private static RangeResponseReply[] Votes(RangeResponseRound round) => [new(round, Voters[0], round.Term, true), new(round, Voters[1], round.Term, true)];

    private static RangeResponseRound Write(Guid group, ulong term, ulong epoch, ulong sequence, ulong index, string operation, string? value) =>
        new(group, term, 1, sequence, index, 0, epoch, Cache, Key, operation, value);
}
