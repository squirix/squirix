using System;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Exercises correlation and independent transfer progress on real loopback TLS sessions.</summary>
public sealed class PeerMultiplexingTests
{
    private const int TestTimeoutMilliseconds = 15_000;
    private static readonly TimeSpan BallotTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CompletionTimeout = TimeSpan.FromSeconds(5);

    /// <summary>A broken connection fails every outstanding ballot and a replacement starts with no inherited replies.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(TestTimeoutMilliseconds)]
    public async Task DisconnectFailsOutstandingBallots(CancellationToken token)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        using var lease = pool.LeaseChannel(NativePeerFixture.Node, token);
        var first = VoteAsync(lease.Client, lease.Token);
        Task<ReplicaVoteResponse> second;
        await using (var stream = await peer.AcceptTlsAsync(token))
        {
            _ = await NativePeerFixture.ReadFrameAsync(stream, token);
            second = VoteAsync(lease.Client, lease.Token);
            _ = await NativePeerFixture.ReadFrameAsync(stream, token);
        }

        foreach (var pending in new[] { first, second })
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, CompletionTimeout, TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.Unavailable);
            _ = await Assert.That(failure.InnerException).IsNull();
        }

        var fresh = VoteAsync(lease.Client, lease.Token);
        await using var replacement = await peer.AcceptTlsAsync(token);
        var (_, _, _, currentId) = await NativePeerFixture.ReadFrameAsync(replacement, token);
        await ReplyAsync(replacement, currentId, 7, false, token);
        _ = await Assert.That((await fresh).Granted).IsFalse();
    }

    /// <summary>A late positive ballot cannot authorize a different round or disconnect another caller.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(TestTimeoutMilliseconds)]
    public async Task LateVoteCannotGrantNextRound(CancellationToken token)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        using var lease = pool.LeaseChannel(NativePeerFixture.Node, token);
        using var expired = CancellationTokenSource.CreateLinkedTokenSource(lease.Token);
        var first = VoteAsync(lease.Client, expired.Token);
        await using var stream = await peer.AcceptTlsAsync(token);
        var (_, _, _, aId) = await NativePeerFixture.ReadFrameAsync(stream, token);
        var second = VoteAsync(lease.Client, lease.Token);
        var (_, _, _, bId) = await NativePeerFixture.ReadFrameAsync(stream, token);
        await expired.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(first, CompletionTimeout, TimeProvider.System, token);
        await ReplyAsync(stream, aId, 10, true, token);
        await ReplyAsync(stream, bId, 11, false, token);
        var result = await second;
        _ = await Assert.That((result.Term, result.Granted)).IsEqualTo((11UL, false));
        _ = await Assert.That(pool.OpenConnections).IsEqualTo(1);
    }

    /// <summary>Two concurrent ballots share a socket even when the second reply arrives first.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(TestTimeoutMilliseconds)]
    public async Task RepliesFollowIdsNotArrivalOrder(CancellationToken token)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        using var lease = pool.LeaseChannel(NativePeerFixture.Node, token);
        var first = VoteAsync(lease.Client, lease.Token);
        await using var stream = await peer.AcceptTlsAsync(token);
        var (_, _, _, aId) = await NativePeerFixture.ReadFrameAsync(stream, token);
        var second = VoteAsync(lease.Client, lease.Token);
        var (_, _, _, bId) = await NativePeerFixture.ReadFrameAsync(stream, token);
        _ = await Assert.That(aId).IsGreaterThan(0L);
        _ = await Assert.That(bId).IsGreaterThan(aId);
        _ = await Assert.That(pool.OpenConnections).IsEqualTo(1);

        await ReplyAsync(stream, bId, 42, false, token);
        var refused = await second;
        _ = await Assert.That((refused.Term, refused.Granted)).IsEqualTo((42UL, false));
        _ = await Assert.That(first.IsCompleted).IsFalse();
        await ReplyAsync(stream, aId, 41, true, token);
        var granted = await first;
        _ = await Assert.That((granted.Term, granted.Granted)).IsEqualTo((41UL, true));
    }

    /// <summary>A pending state transfer leaves the existing election session free for a second ballot.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(TestTimeoutMilliseconds)]
    public async Task StateTransferNeverOccupiesBallotStream(CancellationToken token)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        using var lease = pool.LeaseChannel(NativePeerFixture.Node, token);
        var warm = VoteAsync(lease.Client, lease.Token);
        await using var control = await peer.AcceptTlsAsync(token);
        var (_, _, _, firstId) = await NativePeerFixture.ReadFrameAsync(control, token);
        await ReplyAsync(control, firstId, 1, true, token);
        _ = await warm;

        var transfer = lease.Client.SendAsync(PeerOperation.TransferReplicaState, new TransferReplicaStateRequest(), TransferReplicaStateResponse.Parser, lease.Token);
        await using var bulk = await peer.AcceptTlsAsync(token);
        var (stateOp, _, _, stateId) = await NativePeerFixture.ReadFrameAsync(bulk, token);
        _ = await Assert.That(stateOp).IsEqualTo(PeerOperation.TransferReplicaState);
        var ballot = VoteAsync(lease.Client, lease.Token);
        var (nextOp, _, _, nextId) = await NativePeerFixture.ReadFrameAsync(control, token);
        _ = await Assert.That(nextOp).IsEqualTo(PeerOperation.RequestVote);
        await ReplyAsync(control, nextId, 2, true, token);
        _ = await Assert.That((await ballot).Term).IsEqualTo(2UL);
        _ = await Assert.That(transfer.IsCompleted).IsFalse();
        var response = new TransferReplicaStateResponse { Term = 2, Success = true };
        await NativePeerFixture.ReplyAsync(bulk, response.ToByteArray(), token, stateId);
        _ = await Assert.That((await transfer).Success).IsTrue();
    }

    /// <summary>A reply outside the pending window must never grant a ballot.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(TestTimeoutMilliseconds)]
    public async Task UnknownReplyFailsOutstandingBallots(CancellationToken token)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        using var lease = pool.LeaseChannel(NativePeerFixture.Node, token);
        var first = VoteAsync(lease.Client, lease.Token);
        await using var stream = await peer.AcceptTlsAsync(token);
        _ = await NativePeerFixture.ReadFrameAsync(stream, token);
        var second = VoteAsync(lease.Client, lease.Token);
        var (_, _, _, id) = await NativePeerFixture.ReadFrameAsync(stream, token);
        await ReplyAsync(stream, id + 1, 7, true, token);
        foreach (var pending in new[] { first, second })
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, CompletionTimeout, TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.DataLoss);
        }
    }

    private static Task ReplyAsync(SslStream stream, long id, ulong term, bool granted, CancellationToken token) => NativePeerFixture.ReplyAsync(
        stream,
        new ReplicaVoteResponse { Term = term, Granted = granted }.ToByteArray(),
        token,
        id);

    private static Task<ReplicaVoteResponse> VoteAsync(IPeerClient client, CancellationToken token) => client.SendElectionAsync(
        PeerOperation.RequestVote,
        new ReplicaVoteRequest(),
        ReplicaVoteResponse.Parser,
        (BallotTimeout, TimeProvider.System),
        token);
}
