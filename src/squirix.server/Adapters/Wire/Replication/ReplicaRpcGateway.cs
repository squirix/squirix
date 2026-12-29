using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Adapters.Wire.Replication;

/// <summary>Owner-side replication RPCs and candidate-side election RPCs over pooled internode channels.</summary>
[Immutable]
internal sealed class ReplicaRpcGateway : IReplicaRpcGateway, IReplicaHeartbeatGateway, IReplicaVoteGateway, IReplicaTrafficSource
{
    private readonly IServerClientPool _pool;

    /// <summary>Initializes a new instance of the <see cref="ReplicaRpcGateway" /> class.</summary>
    /// <param name="pool">Pooled internode channels keyed by node identifier.</param>
    internal ReplicaRpcGateway(IServerClientPool pool)
    {
        ArgumentNullException.ThrowIfNull(pool);
        _pool = pool;
    }

    public ReplicaTraffic Traffic { get; } = new();

    /// <inheritdoc />
    public async Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        using var lease = _pool.LeaseChannel(nodeId, cancellationToken);
        var request = MapRequest(in header, in batch);
        var entries = batch.Entries;
        Traffic.Sending(header.GroupId, in entries);
        var sentTimestamp = TimeProvider.System.GetTimestamp();
        var response = await lease.Client.SendAsync(PeerOperation.AppendReplicaEntries, request, AppendReplicaEntriesResponse.Parser, lease.Token).ConfigureAwait(false);
        return MapAppendResponse(response, sentTimestamp);
    }

    /// <inheritdoc />
    public Task<FollowerLogVoteResult> AskVoteAsync(
        bool preVote,
        string nodeId,
        ReplicaRpcHeader header,
        (ulong Index, ulong Term) last,
        (TimeSpan Timeout, TimeProvider Clock) replyBudget,
        CancellationToken cancellationToken) => SendBallotAsync(preVote, nodeId, header, last, replyBudget, cancellationToken);

    /// <inheritdoc />
    public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
        SendBallotAsync(true, nodeId, header, (lastLogIndex, lastLogTerm), null, cancellationToken);

    /// <inheritdoc />
    public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
        SendBallotAsync(false, nodeId, header, (lastLogIndex, lastLogTerm), null, cancellationToken);

    /// <inheritdoc />
    public Task SendTransferAsync(string target, ReplicaRpcHeader header, CancellationToken cancellationToken) => RequestTransferAsync(target, header, cancellationToken);

    /// <inheritdoc />
    public async Task<ulong> HeartbeatAsync(string nodeId, ReplicaRpcHeader header, CancellationToken token)
    {
        using var lease = _pool.LeaseChannel(nodeId, token);
        var request = new ReplicaHeartbeatRequest { Header = MapHeader(in header), EffectiveVoting = header.EffectiveVotingBytes };
        var reply = await lease.Client.SendAsync(PeerOperation.ReplicaHeartbeat, request, ReplicaHeartbeatReply.Parser, lease.Token).ConfigureAwait(false);
        return reply.Term;
    }

    /// <summary>Maps the wire reply of an append to the outcome the leader works with.</summary>
    /// <param name="response">The wire reply.</param>
    /// <param name="sentTimestamp">The leader's local monotonic timestamp immediately before sending the request.</param>
    /// <returns>The append outcome and an optional time sample from a successful responder.</returns>
    internal static FollowerLogAppendResult MapAppendResponse(AppendReplicaEntriesResponse response, long sentTimestamp)
    {
        ArgumentNullException.ThrowIfNull(response);
        var sampled = response.Success && sentTimestamp > 0 && response.ObservedUtcTicks > 0 && response.ObservedUtcTicks <= ulong.CreateChecked(DateTime.MaxValue.Ticks);
        return new FollowerLogAppendResult(response.Success, response.RefusalCode, response.Term, response.LastLogIndex)
        {
            MemoryPressure = response.MemoryPressure,
            CampaignDeferred = response.CampaignDeferred,
            ObservedUtcTicks = sampled ? long.CreateChecked(response.ObservedUtcTicks) : 0,
            SentTimestamp = sampled ? sentTimestamp : 0,
        };
    }

    /// <summary>Maps the replication envelope identity to its wire message.</summary>
    /// <param name="header">The envelope identity.</param>
    /// <returns>The wire header.</returns>
    internal static EnvelopeHeader MapHeader(in ReplicaRpcHeader header) => new()
    {
        SchemaVersion = EnvelopeSchema.Version,
        GroupId = header.GroupId,
        TopologyFingerprint = header.TopologyFingerprint,
        ConfigurationGeneration = header.ConfigurationGeneration,
        Term = header.Term,
        LeaderNodeId = header.LeaderNodeId,
        SenderNodeId = header.SenderNodeId,
    };

    /// <summary>Maps an append batch to its wire request; the entry payloads are wrapped, not copied.</summary>
    /// <param name="header">The replication header.</param>
    /// <param name="batch">The batch to send.</param>
    /// <returns>The wire request.</returns>
    internal static AppendReplicaEntriesRequest MapRequest(in ReplicaRpcHeader header, in FollowerBatch batch) => new()
    {
        Header = MapHeader(in header),
        EffectiveVoting = header.EffectiveVotingBytes,
        PrevLogIndex = batch.PrevLogIndex,
        PrevLogTerm = batch.PrevLogTerm,
        LeaderCommitIndex = batch.LeaderCommitIndex,
        Entries = batch.Entries,
    };

    internal async Task<bool> RequestTransferAsync(string target, ReplicaRpcHeader header, CancellationToken cancellationToken)
    {
        using var lease = _pool.LeaseChannel(target, cancellationToken);
        var request = new LeadershipTransferRequest
        {
            Header = MapHeader(in header),
            Target = target,
            TransferIntent = header.TransferIntent == Guid.Empty ? default(ReadOnlyMemory<byte>?) : header.TransferIntent.ToByteArray(true),
            EffectiveVoting = header.EffectiveVoting is { } voting ? ReplicaVotingRecordCodec.Encode(voting) : null,
        };
        var response = await lease.Client.SendAsync(PeerOperation.TransferLeadership, request, ReplicaVoteResponse.Parser, lease.Token).ConfigureAwait(false);
        return response.Granted;
    }

    private static ReplicaVoteRequest MapVoteRequest(in ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm)
    {
        // A candidate makes no claim to leadership in a vote request.
        return new ReplicaVoteRequest
        {
            Header = new EnvelopeHeader
            {
                SchemaVersion = EnvelopeSchema.Version,
                GroupId = header.GroupId,
                TopologyFingerprint = header.TopologyFingerprint,
                ConfigurationGeneration = header.ConfigurationGeneration,
                Term = header.Term,
                LeaderNodeId = string.Empty,
                SenderNodeId = header.SenderNodeId,
            },
            LastLogIndex = lastLogIndex,
            LastLogTerm = lastLogTerm,
            TransferIntent = header.TransferIntent == Guid.Empty ? default(ReadOnlyMemory<byte>?) : header.TransferIntent.ToByteArray(true),
            EffectiveVoting = header.EffectiveVoting is { } voting ? ReplicaVotingRecordCodec.Encode(voting) : null,
        };
    }

    private async Task<FollowerLogVoteResult> SendBallotAsync(
        bool preVote,
        string nodeId,
        ReplicaRpcHeader header,
        (ulong Index, ulong Term) last,
        (TimeSpan Timeout, TimeProvider Clock)? replyBudget,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        using var lease = _pool.LeaseChannel(nodeId, cancellationToken);
        var request = MapVoteRequest(in header, last.Index, last.Term);
        var operation = PeerOperation.RequestVote;
        if (preVote)
        {
            operation = PeerOperation.PreVote;
            if (header.TransferSource is { } source)
            {
                request.Header!.LeaderNodeId = source;
                operation = PeerOperation.TransferPreVote;
            }
        }

        var response = replyBudget is { } budget
            ? await lease.Client.SendElectionAsync(operation, request, ReplicaVoteResponse.Parser, budget, lease.Token).ConfigureAwait(false)
            : await lease.Client.SendAsync(operation, request, ReplicaVoteResponse.Parser, lease.Token).ConfigureAwait(false);
        return new FollowerLogVoteResult(response.Granted, response.RefusalCode, response.Term);
    }
}
