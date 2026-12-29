using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks the peer protocol's distinction between temporary overload and hard handoff faults.</summary>
public sealed class CatalogHandoffPeerClientTests
{
    /// <summary>A pending apply leaves the activation eligible for retry, while a different resource error still surfaces.</summary>
    /// <param name="pendingApply">Whether the participant reported temporary overload.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [Timeout(10_000)]
    public async Task OnlyTemporaryOverloadCanRetry(bool pendingApply, CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var client = new CatalogHandoffPeerClient("coordinator", new StaticLeaderTable("coordinator"), pool, new UnexpectedLocalCall(), TimeProvider.System);
        var cluster = Guid.NewGuid();
        var target = Guid.NewGuid();
        var parent = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);
        var identity = new RangeTransferIdentity(cluster, Guid.NewGuid(), Guid.NewGuid(), parent, 0, parent.End, target, 1, 1, null, null);
        var activate = new RangePeerFrame
        {
            Group = target,
            Term = 2,
            Action = RangePeerAction.Append,
            Identity = identity,
            Record = new RangeTransferRecord(
                identity,
                default,
                RangeTransferStep.Activate,
                new HandoffLogPosition(8, 2),
                0,
                ReplicaTargetStageDigest.Empty,
                Seal: new HandoffLogPosition(9, 2),
                Decision: new HandoffLogPosition(5, 2)),
        };

        _ = await Assert.That(activate.IsRequest()).IsTrue();
        var outcome = client.ContactRangeAsync(NativePeerFixture.Node, activate, token);
        await using var stream = await remote.AcceptTlsAsync(token);
        _ = await Assert.That((await NativePeerFixture.ReadAsync(stream, token)).Operation).IsEqualTo(PeerOperation.RangeHandoff);
        var response = BinaryResponse.FromError(pendingApply ? ServerOpContract.TooManyRequests("replica_apply_pending") : ServerOpContract.JournalDiskQuota());
        var payload = response.Payload!.ToByteArray();
        var header = GC.AllocateUninitializedArray<byte>(PeerFrames.ReplyBytes);
        PeerFrames.WriteReply(header, Unsafe.BitCast<FrameStatus, int>(response.Status), payload.Length);
        await stream.WriteAsync(header, token);
        await stream.WriteAsync(payload, token);

        if (pendingApply)
            _ = await Assert.That(await outcome.WaitAsync(token)).IsNull();
        else
            _ = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(outcome, TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }

    /// <summary>A route belongs to one participant and attempt. A later quorum read replaces the old leader.</summary>
    [Test]
    public async Task DiscoveryFollowsParticipantAndAttempt()
    {
        var routes = new CatalogHandoffPeerClient.ParticipantRoutes();
        var parent = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);
        var id = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), parent, 0, parent.End, Guid.NewGuid(), 1, 1, null, null);
        var source = new RangePeerFrame { Group = parent.Owner, Identity = id, Action = RangePeerAction.Read, Term = 2 };
        var target = new RangePeerFrame { Group = id.Target, Identity = id, Action = RangePeerAction.Read, Term = 3 };
        routes.Observe("n1", source);
        routes.Observe("n2", target);
        _ = await Assert.That(routes.Find(parent.Owner, id)?.Node).IsEqualTo("n1");
        _ = await Assert.That(routes.Find(id.Target, id)?.Node).IsEqualTo("n2");
        _ = await Assert.That(routes.Find(Guid.NewGuid(), id)).IsNull();
        _ = await Assert.That(routes.Find(parent.Owner, id with { Attempt = Guid.NewGuid() })).IsNull();
        _ = await Assert.That(routes.Find(id.Target, id with { TargetConfiguration = 2 })).IsNull();

        routes.Observe("n3", new RangePeerFrame { Group = parent.Owner, Identity = id, Action = RangePeerAction.Read, Term = 4 });
        var replacement = await Assert.That(routes.Find(parent.Owner, id)).IsNotNull();
        _ = await Assert.That((replacement.Node, replacement.Frame.Term)).IsEqualTo(("n3", 4UL));
    }

    private sealed class UnexpectedLocalCall : IRangeHandoffHandler
    {
        public Task<RangePeerFrame?> ExecuteRangeAsync(string peer, RangePeerFrame request, CancellationToken token) =>
            throw new InvalidOperationException("The activation must go through the remote peer channel.");
    }
}
