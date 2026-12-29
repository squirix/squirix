using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range participant entries remain bound to the exact Raft participant and committed prefix.</summary>
public sealed class RangeParticipantWalTests
{
    private static readonly Guid Cluster = Guid.NewGuid();
    private static readonly HandoffLogPosition FreezeStamp = new(2, 1);
    private static readonly Guid Source = Guid.NewGuid();
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly Guid Target = Guid.NewGuid();
    private static readonly RangeTransferIdentity Identity = new(Cluster, Guid.NewGuid(), Guid.NewGuid(), Parent, 0, Parent.End, Target, 1, 1, null, null);
    private static readonly RangeTransferRecord Freeze = new(Identity, FreezeStamp, RangeTransferStep.Freeze, FreezeStamp, 0, ReplicaTargetStageDigest.Empty);

    /// <summary>Only a fully restored effect advances the applier. A retry of that position remains possible.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FailedApplyBlocksServiceAndAdvance(CancellationToken token)
    {
        var participant = new Participant();
        var applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance, Source.ToString("N"))
        {
            RangeCluster = Cluster,
            ReplicaGroup = Source,
            RangeParticipant = participant,
        };
        applier.ResetTo(1);
        var original = Image(new HandoffLogPosition(1, 1), []);
        applier.RecoverRangePrefix(Cluster, 1, original.Applied, original.Pack());
        var bytes = Freeze.Encode();

        _ = await Assert.That(Invoke1Async()).Throws<InvalidDataException>();
        _ = await Assert.That(participant.Calls).IsEqualTo(0);

        _ = await Assert.That(Invoke2Async()).Throws<InvalidDataException>();
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(1UL);
        _ = await Assert.That(applier.RangePrefix).IsNull();
        await applier.ApplyAsync(2, bytes, token, term: 1);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(2UL);
        _ = await Assert.That(applier.RangePrefix!.ForkReplay().Latest(Identity.Attempt)!.Encode().AsSpan().SequenceEqual(bytes)).IsTrue();
        return;

        async Task Invoke1Async()
        {
            await applier.ApplyAsync(2, bytes, token, term: 2);
        }

        async Task Invoke2Async()
        {
            await applier.ApplyAsync(2, bytes, token, term: 1);
        }
    }

    /// <summary>A frame for another term, node, or cluster must not enter the recovered proposal tail.</summary>
    [Test]
    public async Task TailRequiresExactParticipant()
    {
        var group = Source.ToString("N");
        var policy = new ReplicaEntryPolicy(Cluster, true, 3);
        var frame = new FollowerLogEntry(2, 1, Freeze.Encode());
        var factory = new ReplicaMutationFactory(new StubCache(), group, 2, TimeProvider.System, NullLogger.Instance) { EntryPolicy = policy };
        _ = await Assert.That(factory.Rebuild(frame).IsControlRecord).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((factory, frame), static input => input.factory.Rebuild(input.frame with { Term = 2 }));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((factory, frame), static input => input.factory.Rebuild(input.frame with { LogIndex = 3 }));
        _ = await Assert.That(policy.IsWellFormed(Target.ToString("N"), in frame)).IsFalse();
        _ = await Assert.That(new ReplicaEntryPolicy(Target, true, 3).IsWellFormed(group, in frame)).IsFalse();
        _ = await Assert.That(new ReplicaEntryPolicy(Cluster).IsWellFormed(group, in frame)).IsFalse();
        _ = await Assert.That(policy.IsWellFormed(group, frame with { Payload = frame.Payload[..10] })).IsFalse();
    }

    private static RangeGroupImage Image(HandoffLogPosition applied, ReadOnlyMemory<byte>[] history) => new(
        Cluster,
        Source,
        1,
        applied,
        [Parent],
        [new RangeRejectionFloor(0, Parent.End, -1)],
        [],
        history);

    private sealed class Participant : IRangeParticipant
    {
        internal int Calls { get; private set; }

        public ValueTask<RangeServingPrefix?> AdvanceAsync(HandoffLogPosition applied, ReplicaVotingRecord? voting, CancellationToken token) => throw new NotSupportedException();

        public ValueTask<RangeServingPrefix> ApplyAsync(RangeTransferRecord record, CancellationToken token, ulong replayThrough = 0)
        {
            var image = Image(record.Position, ++Calls == 1 ? [] : [record.Encode()]);
            return ValueTask.FromResult(RangeServingPrefix.Recover(Cluster, Source.ToString("N"), 1, record.Position, image.Pack()));
        }

        public bool Authorizes(RangeTransferRecord record) => false;

        public ValueTask<RangeServingPrefix?> RestoreAsync(IFollowerLog log, ulong appliedIndex, CancellationToken token) => throw new NotSupportedException();
    }
}
