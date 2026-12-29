using System;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Validation and pool-lifetime tests for <see cref="ReplicaRpcGateway" />.</summary>
[Immutable]
public sealed class ReplicaRpcGatewayTests : ServerUnitTestBase
{
    private const string PeerNodeId = "n0";

    /// <summary>The time sample survives serialization only for an accepted append with usable clocks.</summary>
    /// <param name="success">Whether the follower accepted the append.</param>
    /// <param name="ticks">The UTC ticks supplied by the follower.</param>
    /// <param name="sent">Local monotonic timestamp before the request.</param>
    /// <param name="sampled">Whether the response can supply a clock observation.</param>
    [Test]
    [Arguments(true, 638700000000000000UL, 123L, true)]
    [Arguments(false, 638700000000000000UL, 123L, false)]
    [Arguments(true, 638700000000000000UL, 0L, false)]
    [Arguments(true, 0UL, 123L, false)]
    [Arguments(true, 3155378976000000000UL, 123L, false)]
    [Arguments(true, ulong.MaxValue, 123L, false)]
    public async Task AppendClockSampleRoundTrips(bool success, ulong ticks, long sent, bool sampled)
    {
        var refusal = success ? string.Empty : FollowerLogRefusal.LogMismatch;
        var response = new AppendReplicaEntriesResponse
        {
            Success = success,
            Term = 7,
            LastLogIndex = 23,
            MemoryPressure = true,
            RefusalCode = refusal,
            ObservedUtcTicks = ticks,
        };
        var decoded = AppendReplicaEntriesResponse.Parser.ParseBorrowed(response.ToByteArray());
        _ = await Assert.That(decoded.ObservedUtcTicks).IsEqualTo(ticks);
        var result = ReplicaRpcGateway.MapAppendResponse(decoded, sent);
        _ = await Assert.That((result.Success, result.CurrentTerm, result.LastLogIndex, result.RefusalCode)).IsEqualTo((success, 7UL, 23UL, refusal));
        _ = await Assert.That(result.MemoryPressure).IsTrue();
        _ = await Assert.That(result.ObservedUtcTicks).IsEqualTo(sampled ? long.CreateChecked(ticks) : 0);
        _ = await Assert.That(result.SentTimestamp).IsEqualTo(sampled ? sent : 0);
    }

    /// <summary>The memory pressure flag of a reply reaches the outcome of the leader; a reply that omits it, as one of an older node, reads as no pressure.</summary>
    [Test]
    public async Task AppendReplyCarriesMemoryPressure()
    {
        var flagged = ReplicaRpcGateway.MapAppendResponse(new AppendReplicaEntriesResponse { Success = true, Term = 3, LastLogIndex = 9, MemoryPressure = true }, 1);
        var plain = ReplicaRpcGateway.MapAppendResponse(new AppendReplicaEntriesResponse { Success = true, Term = 3, LastLogIndex = 9 }, 1);

        _ = await Assert.That((flagged.Success, flagged.CurrentTerm, flagged.LastLogIndex, flagged.MemoryPressure)).IsEqualTo((true, 3UL, 9UL, true));
        _ = await Assert.That(plain.MemoryPressure).IsFalse();
    }

    /// <summary>Maps the leader identity through the append wire request and leaves older static requests unchanged.</summary>
    [Test]
    public async Task AppendRoundTripsEffectiveVoting()
    {
        var stable = ReplicaVotingConfiguration.Stable(3);
        var configuration = new ReplicaVotingRecord(1, 1, [PeerNodeId, "n1", "n2"], in stable);
        var header = Header();
        var plain = ReplicaRpcGateway.MapRequest(in header, Batch());
        var staticBytes = new byte[plain.CalculateSize()];
        plain.WriteTo(staticBytes);

        var dynamicHeader = header with { EffectiveVotingBytes = ReplicaVotingRecordCodec.Encode(configuration) };
        var request = ReplicaRpcGateway.MapRequest(in dynamicHeader, Batch());
        var bytes = new byte[request.CalculateSize()];
        request.WriteTo(bytes);
        var parsed = AppendReplicaEntriesRequest.Parser.ParseFrom(bytes, 0, bytes.Length);
        var batch = SquirixReplicationServiceAdapter.BuildFollowerBatch(parsed, parsed.Header!);
        _ = await Assert.That(batch.EffectiveVoting!.SameConfiguration(configuration)).IsTrue();
        _ = await Assert.That((parsed.PrevLogIndex, parsed.PrevLogTerm, parsed.LeaderCommitIndex)).IsEqualTo((plain.PrevLogIndex, plain.PrevLogTerm, plain.LeaderCommitIndex));
        _ = await Assert.That((staticBytes[0] & 32) == 0).IsTrue();
        _ = await Assert.That((bytes[0] & 32) != 0).IsTrue();
        _ = await Assert.That(AppendReplicaEntriesRequest.Parser.ParseFrom(staticBytes, 0, staticBytes.Length).EffectiveVoting.IsEmpty).IsTrue();
    }

    /// <summary>An append to a learner whose channel is pending registration reports transport unavailability.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendToUnregisteredPeerIsUnavailable(CancellationToken cancellationToken)
    {
        using var meter = new Meter("Squirix");
        using var parking = new ParkingClient();
        await using var pool = CreatePool(parking, meter);
        var gateway = new ReplicaRpcGateway(pool);

        var call = gateway.AppendEntriesAsync("n4", Header(), Batch(), cancellationToken);

        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(parking.Arrived.IsCompleted).IsFalse();
    }

    /// <summary>A call issued after the pool started to dispose is refused without reaching the transport.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CallAfterPoolDisposeIsRefused(CancellationToken cancellationToken)
    {
        using var meter = new Meter("Squirix");
        using var parking = new ParkingClient();
        var pool = CreatePool(parking, meter);
        var gateway = new ReplicaRpcGateway(pool);
        await pool.DisposeAsync();

        var call = gateway.AppendEntriesAsync(PeerNodeId, Header(), Batch(), cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(call, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(parking.Arrived.IsCompleted).IsFalse();
    }

    /// <summary>Verifies that the gateway requires a client pool.</summary>
    [Test]
    public void GatewayRequiresPool()
    {
        IServerClientPool? pool = null;

        _ = NodeExceptionAssert.For<ArgumentNullException>().Throws(pool, static p => _ = new ReplicaRpcGateway(p!));
    }

    /// <summary>Disposing the pool cancels a replication call in flight, which fails, and disposes the call's client only after that.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PoolDisposeCancelsInFlightCall(CancellationToken cancellationToken)
    {
        using var meter = new Meter("Squirix");
        using var parking = new ParkingClient();
        var pool = CreatePool(parking, meter);
        var gateway = new ReplicaRpcGateway(pool);
        var call = gateway.AppendEntriesAsync(PeerNodeId, Header(), Batch(), cancellationToken);
        await parking.Arrived.WaitAsync(cancellationToken);

        await pool.DisposeAsync();

        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(call, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        await parking.Cancelled.WaitAsync(cancellationToken);
        _ = await Assert.That(parking.Disposed).IsTrue();
        _ = await Assert.That(parking.DisposedAfterCancel).IsTrue().Because("The client must outlive the call it was cancelled under.");
    }

    /// <summary>Disposing the pool fails a vote in flight instead of reporting an answer, and disposes the client only after that.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PoolDisposeCancelsInFlightVote(CancellationToken cancellationToken)
    {
        using var meter = new Meter("Squirix");
        using var parking = new ParkingClient();
        var pool = CreatePool(parking, meter);
        var gateway = new ReplicaRpcGateway(pool);
        var call = gateway.RequestVoteAsync(PeerNodeId, Header(), 0, 0, cancellationToken);
        await parking.Arrived.WaitAsync(cancellationToken);

        await pool.DisposeAsync();

        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(call, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        await parking.Cancelled.WaitAsync(cancellationToken);
        _ = await Assert.That(parking.DisposedAfterCancel).IsTrue().Because("The client must outlive the call it was cancelled under.");
    }

    /// <summary>The request of a batch carries each entry as its position and the bytes of the entry, which are the very buffer of the entry.</summary>
    [Test]
    public async Task RequestCarriesCanonicalBytes()
    {
        byte[] first = [1, 2, 3];
        byte[] second = [4, 5];
        FollowerLogEntry[] entries = [new(5, 2, first), new(6, 3, second)];
        var batch = new FollowerBatch(entries, PeerNodeId, 3, 4, 2, 5);
        var header = Header();

        var request = ReplicaRpcGateway.MapRequest(in header, in batch);

        _ = await Assert.That(request.Entries.Count).IsEqualTo(2);
        _ = await Assert.That((request.Entries[0].LogIndex, request.Entries[0].Term)).IsEqualTo((5UL, 2UL));
        _ = await Assert.That((request.Entries[1].LogIndex, request.Entries[1].Term)).IsEqualTo((6UL, 3UL));
        _ = await Assert.That(request.Entries[0].Payload.Equals(first)).IsTrue().Because("The payload must be wrapped, not copied.");
        _ = await Assert.That(request.Entries[1].Payload.Equals(second)).IsTrue().Because("The payload must be wrapped, not copied.");
        _ = await Assert.That((request.PrevLogIndex, request.PrevLogTerm, request.LeaderCommitIndex)).IsEqualTo((4UL, 2UL, 5UL));

        // Change the test-owned array after mapping to distinguish borrowing from a shallow copy.
        entries[0] = entries[1];
        _ = await Assert.That(batch.Entries[0]).IsEqualTo(entries[1]);
        _ = await Assert.That(request.Entries[0]).IsEqualTo(entries[1]);
    }

    /// <summary>The header of an append and of a vote carries the bytes of the topology fingerprint, wrapped instead of copied.</summary>
    [Test]
    public async Task RequestHeaderWrapsTopologyFingerprint()
    {
        byte[] fingerprint = [9, 8, 7, 6];
        var header = Header() with { TopologyFingerprint = fingerprint };

        var mapped = ReplicaRpcGateway.MapHeader(in header);
        var request = ReplicaRpcGateway.MapRequest(in header, Batch());

        await SequenceAssert.EqualAsync(fingerprint, mapped.TopologyFingerprint.ToArray());
        await SequenceAssert.EqualAsync(fingerprint, request.Header!.TopologyFingerprint.ToArray());
        _ = await Assert.That(request.Header.TopologyFingerprint.Equals(fingerprint)).IsTrue().Because("The fingerprint must be wrapped, not copied.");
    }

    /// <summary>A socket failure during peer connection is reported to replication as an unavailable peer.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SocketFailureIsReportedAsUnavailable(CancellationToken cancellationToken)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool(
            resolve: static _ => ValueTask.FromException<EndPoint>(new SocketException(Unsafe.BitCast<SocketError, int>(SocketError.NotConnected))));
        var gateway = new ReplicaRpcGateway(pool);

        var call = gateway.RequestVoteAsync(NativePeerFixture.Node, Header(), 0, 0, cancellationToken);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(error.InnerException?.InnerException).IsTypeOf<SocketException>();
    }

    /// <summary>Vote and pre-vote calls issued after the pool started to dispose are refused without reaching the transport.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VoteCallAfterPoolDisposeIsRefused(CancellationToken cancellationToken)
    {
        using var meter = new Meter("Squirix");
        using var parking = new ParkingClient();
        var pool = CreatePool(parking, meter);
        var gateway = new ReplicaRpcGateway(pool);
        await pool.DisposeAsync();

        var preVote = gateway.PreVoteAsync(PeerNodeId, Header(), 0, 0, cancellationToken);
        var vote = gateway.RequestVoteAsync(PeerNodeId, Header(), 0, 0, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(preVote, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(vote, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(parking.Arrived.IsCompleted).IsFalse();
    }

    /// <summary>A vote whose header carries no leader identity still reaches the transport, because none is sent.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VoteWithoutLeaderIdReachesTransport(CancellationToken cancellationToken)
    {
        using var meter = new Meter("Squirix");
        using var parking = new ParkingClient();
        var pool = CreatePool(parking, meter);
        var gateway = new ReplicaRpcGateway(pool);

        // A default header leaves the leader identity null, as an unset field of a caller would.
        var header = default(ReplicaRpcHeader) with { GroupId = PeerNodeId, ConfigurationGeneration = 1, Term = 2, SenderNodeId = PeerNodeId };

        var call = gateway.RequestVoteAsync(PeerNodeId, header, 0, 0, cancellationToken);
        var first = await Task.WhenAny(call, parking.Arrived).WaitAsync(cancellationToken);

        _ = await Assert.That(first).IsSameReferenceAs(parking.Arrived).Because("The vote must reach the transport instead of failing while it is built.");
        await pool.DisposeAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(call, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
    }

    private static FollowerBatch Batch() => new([], PeerNodeId, 1, 0, 0, 0);

    private static ServerClientPool CreatePool(ParkingClient client, Meter meter)
    {
        var args = new ServerClientPoolArgs
        {
            TimeProvider = TimeProvider.System,
            PolicyFactory = static _ => new IdleCallPolicy(),
            ChannelsOverride = (_, _) => new PeerChannels(client, client, null, client),
        };
        var peer = new ServerPeer { NodeId = PeerNodeId, Uri = new Uri("https://localhost:6500") };
        return new ServerClientPool([peer], args, new ServerClientPoolMetrics(meter), NullLogger<ServerClientPool>.Instance, NullLogger<PeerHandshakeVerifier>.Instance);
    }

    private static ReplicaRpcHeader Header() => new(PeerNodeId, ReadOnlyMemory<byte>.Empty, 1, 1, PeerNodeId, PeerNodeId);

    /// <summary>Parks every request until its token is cancelled, then fails it as the transport would.</summary>
    private sealed class ParkingClient : IPeerClient, IDisposable
    {
        private readonly TaskCompletionSource _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly TaskCompletionSource _cancelled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Gets a task that completes once a request reached the client.</summary>
        internal Task Arrived => _arrived.Task;

        /// <summary>Gets a task that completes once the parked request observed its cancellation.</summary>
        internal Task Cancelled => _cancelled.Task;

        internal bool Disposed { get; private set; }

        /// <summary>Gets a value indicating whether the parked request had already observed its cancellation when the client was disposed.</summary>
        internal bool DisposedAfterCancel { get; private set; }

        public void Dispose()
        {
            DisposedAfterCancel = _cancelled.Task.IsCompleted;
            Disposed = true;
        }

        public async Task<T> SendAsync<T>(PeerOperation operation, WireMessage request, WireParser<T> parser, CancellationToken cancellationToken)
            where T : WireMessage
        {
            _ = _arrived.TrySetResult();
            var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using (cancellationToken.UnsafeRegister(static state => Release(state), released))
                await released.Task.ConfigureAwait(false);

            _ = _cancelled.TrySetResult();
            throw new OperationCanceledException(cancellationToken);
        }

        private static void Release(object? state)
        {
            if (state is TaskCompletionSource released)
                _ = released.TrySetResult();
        }
    }
}
