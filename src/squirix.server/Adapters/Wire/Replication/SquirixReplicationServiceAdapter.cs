using System;
using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Adapters.Wire.Replication;

/// <summary>Closed replication gRPC adapter. Identity-checked; without a group registry it stays a refusing stub.</summary>
[Immutable]
internal sealed class SquirixReplicationServiceAdapter
{
    private readonly ulong _configurationGeneration;
    private readonly bool _dynamic;
    private readonly ReplicaFollower? _follower;
    private readonly ICriticalMemoryPressureReader? _memoryPressure;
    private readonly MtlsOptions _mtlsOptions;
    private readonly string _nodeId;
    private readonly VerifiedPeerCertificates? _peers;
    private readonly TopologyFingerprint _topologyFingerprint;
    private readonly ReplicaTransferReceiver? _transfers;
    private readonly bool _votesEnabled;

    /// <summary>Initializes a new instance of the <see cref="SquirixReplicationServiceAdapter" /> class.</summary>
    /// <param name="cluster">Cluster topology configuration.</param>
    /// <param name="mtlsOptions">Cluster mTLS options of this node.</param>
    /// <param name="peers">
    /// The verifier of the caller certificates of open connections; <see langword="null" /> when internode mTLS is disabled, which makes the internal listener
    /// unavailable.
    /// </param>
    /// <param name="groups">Replica group registry of this node; <see langword="null" /> keeps the adapter a refusing stub.</param>
    /// <param name="members">The replica sets of the served groups, which bound who may ask for a vote; required whenever <paramref name="groups" /> is given.</param>
    /// <param name="transfers">The receiver of state transfers of this node; <see langword="null" /> refuses every transfer message as not ready.</param>
    /// <param name="memoryPressure">
    /// Reports whether this node is at critical memory pressure, which accepted and refused append replies carry to the leader; <see langword="null" />
    /// reports no pressure.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="cluster" /> or <paramref name="mtlsOptions" /> is <see langword="null" />, or
    /// <paramref name="groups" /> is given without <paramref name="members" />.
    /// </exception>
    internal SquirixReplicationServiceAdapter(
        TopologyOptions cluster,
        MtlsOptions mtlsOptions,
        VerifiedPeerCertificates? peers,
        ReplicaGroupRegistry? groups = null,
        IReplicaMembership? members = null,
        ReplicaTransferReceiver? transfers = null,
        ICriticalMemoryPressureReader? memoryPressure = null)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(mtlsOptions);
        _mtlsOptions = mtlsOptions;
        _transfers = transfers;
        _memoryPressure = memoryPressure;
        _peers = peers;
        _follower = groups == null ? null : new ReplicaFollower(groups, members ?? throw new ArgumentNullException(nameof(members)));

        // The static leader resumes at the durable term of its log, so a network vote must not raise that term: it would let the
        // static leader lead a new term no election granted. Votes stay disabled while automatic failover is off, and for the group
        // this node owns while no election driver runs for it, so its leader term never comes from an election.
        _votesEnabled = cluster.AutomaticFailoverEnabled;
        _nodeId = cluster.NodeId;

        _dynamic = groups is { ExplicitMetadataGenesis: true };
        _topologyFingerprint = _dynamic ? TopologyFingerprint.FromDigest(groups!.TopologyFingerprint.Span) : TopologyFingerprint.CreateFromTopology(cluster, _mtlsOptions);
        _configurationGeneration = cluster.ConfigurationGeneration;
    }

    internal bool TransferEnabled { private get; init; } = LeadershipTransfer.Enabled;

    internal RangeVoluntaryTransfer.Authorize? VoluntaryTransfer { private get; init; }

    /// <summary>Builds the follower append batch from a wire request.</summary>
    /// <param name="request">The append request.</param>
    /// <param name="header">Validated replication envelope identity.</param>
    /// <returns>The follower batch to append.</returns>
    /// <exception cref="ServerCallException">The request has a malformed voting configuration.</exception>
    internal static FollowerBatch BuildFollowerBatch(AppendReplicaEntriesRequest request, EnvelopeHeader header)
    {
        ReplicaVotingRecord? voting = null;
        var parsed = request.EffectiveVoting.IsEmpty || ReplicaVotingRecordCodec.TryDecode(request.EffectiveVoting.Span, out voting);
        return parsed
            ? new FollowerBatch(request.Entries, header.LeaderNodeId, header.Term, request.PrevLogIndex, request.PrevLogTerm, request.LeaderCommitIndex)
            {
                EffectiveVoting = voting,
            }
            : throw new ServerCallException(FrameStatus.InvalidArgument, "Append carries an invalid voting configuration.");
    }

    internal async Task<AppendReplicaEntriesResponse> AppendReplicaEntriesAsync(AppendReplicaEntriesRequest request, PeerCallContext context)
    {
        var header = EnsureHeader(request.Header, context, true);
        if (_follower == null)
            return StubAppendRefusal(header);

        var batch = BuildFollowerBatch(request, header);
        if (_dynamic && batch.EffectiveVoting == null)
            throw new ServerCallException(FrameStatus.InvalidArgument, "A dynamic append requires the effective voting configuration.");

        var result = await _follower.AppendAsync(header.GroupId, header.TopologyFingerprint, header.ConfigurationGeneration, batch, context.RequestAborted).ConfigureAwait(false);
        return new AppendReplicaEntriesResponse
        {
            Term = result.CurrentTerm,
            LastLogIndex = result.LastLogIndex,
            Success = result.Success,
            RefusalCode = result.RefusalCode,
            MemoryPressure = _memoryPressure?.IsCritical() == true,
            ObservedUtcTicks = result.Success ? ulong.CreateChecked(_follower.ObservedUtcTicks) : 0,
            CampaignDeferred = result.CampaignDeferred,
        };
    }

    internal ReplicaHeartbeatReply Heartbeat(ReplicaHeartbeatRequest request, PeerCallContext context)
    {
        var header = EnsureHeader(request.Header, context, true);
        context.RequestAborted.ThrowIfCancellationRequested();
        if (!ReplicaVotingRecordCodec.TryDecode(request.EffectiveVoting.Span, out var voting))
            throw new ServerCallException(FrameStatus.InvalidArgument, "Missing or invalid heartbeat voting configuration.");

        var term = _follower != null && TopologyIdentityMatches(header)
            ? _follower.RenewContact(header.GroupId, header.LeaderNodeId, header.Term, voting)
            : 0UL;
        return new ReplicaHeartbeatReply { Term = term };
    }

    internal async Task<GetReplicaStatusResponse> GetReplicaStatusAsync(GetReplicaStatusRequest request, PeerCallContext context)
    {
        var header = EnsureHeader(request.Header, context, false);
        _follower?.NotePeerContact(header.SenderNodeId);
        var status = _follower == null ? null : await _follower.GetStatusAsync(header.GroupId, context.RequestAborted).ConfigureAwait(false);
        if (status == null)
        {
            return new GetReplicaStatusResponse
            {
                Term = header.Term,

                // When refusing to report status, keep the stub shape: an explicit unknown readiness
                // rather than conflating with the refusal code. Tests assert RefusalCode separately.
                Role = "follower",
                LastLogIndex = 0,
                CommitIndex = 0,
                Readiness = "unknown",
                TopologyFingerprint = WireReader.CopyBytes(_topologyFingerprint.Bytes),
                ConfigurationGeneration = _configurationGeneration,
                RefusalCode = RefusalCodes.NotReady,
            };
        }

        var current = status.Value;
        return new GetReplicaStatusResponse
        {
            Term = current.CurrentTerm,
            Role = _follower?.RoleOf(header.GroupId, current.CurrentTerm) ?? "follower",
            LastLogIndex = current.LastLogIndex,
            CommitIndex = current.CommitIndex,
            Readiness = ReplicaReadinessNames.Of(current.Readiness),
            TopologyFingerprint = current.TopologyFingerprint.ToArray(),
            ConfigurationGeneration = current.ConfigurationGeneration,
            RefusalCode = string.Empty,
            LastLogTerm = current.LastLogTerm,
            AppliedIndex = current.LastAppliedIndex,
            MemberState = GroupMemberStateNames.Of(current.MemberState),
            CommittedVoting = current.VotingConfiguration is { } voting && voting.Index <= current.CommitIndex ? ReplicaVotingRecordCodec.Encode(voting) : null,
        };
    }

    internal async Task<OfferReplicaBootstrapResponse> OfferReplicaBootstrapAsync(OfferReplicaBootstrapRequest request, PeerCallContext context)
    {
        var h = EnsureHeader(request.Header, context, false);
        _follower?.NotePeerContact(h.SenderNodeId);
        var result = _follower == null
            ? new ReplicaBootstrapOfferResult(false, null, RefusalCodes.NotReady)
            : await _follower.AcceptOfferAsync(h.GroupId, h.SenderNodeId, h.TopologyFingerprint, h.ConfigurationGeneration, context.RequestAborted).ConfigureAwait(false);
        return new OfferReplicaBootstrapResponse
        {
            Accepted = result.Accepted,
            MemberState = result.MemberState is { } state ? GroupMemberStateNames.Of(state) : string.Empty,
            RefusalCode = result.RefusalCode,
        };
    }

    internal async Task<ReplicaVoteResponse> PreVoteAsync(ReplicaVoteRequest request, PeerCallContext context, bool transfer = false)
    {
        var h = EnsureHeader(request.Header, context, false);
        if (RefusesVotes(h.GroupId))
            return StubVoteRefusal();

        // Graceful leadership transfer ADR, D4: the authenticated candidate forwards a hint it accepted from the retiring leader.
        // Under the crash-fault model, voters trust that candidate and independently check their known leader, term and configuration.
        var ballot = Ballot(h, request);
        var transferred = transfer && h.Term > 1 && !string.Equals(h.SenderNodeId, h.LeaderNodeId, StringComparison.Ordinal);
        if (request.TransferIntent is { } intent)
        {
            if (!transferred || ballot.EffectiveVoting == null || VoluntaryOffer(h, h.SenderNodeId, h.Term - 1, intent, ballot.EffectiveVoting) == null)
                return StubVoteRefusal();
        }
        else
        {
            transferred = transferred && await CanTransferAsync(h, h.SenderNodeId, h.Term - 1, context.RequestAborted).ConfigureAwait(false);
        }

        var result = await _follower.PreVoteAsync(h.GroupId, h.TopologyFingerprint, h.ConfigurationGeneration, ballot, context.RequestAborted, transferred ? h.LeaderNodeId : null)
                                    .ConfigureAwait(false);
        return MapVote(in result);
    }

    internal async Task<ReplicaVoteResponse> RequestVoteAsync(ReplicaVoteRequest request, PeerCallContext context)
    {
        var header = EnsureHeader(request.Header, context, false);
        if (RefusesVotes(header.GroupId) || request.TransferIntent != null)
            return StubVoteRefusal();

        var result = await _follower.RequestVoteAsync(header.GroupId, header.TopologyFingerprint, header.ConfigurationGeneration, Ballot(header, request), context.RequestAborted)
                                    .ConfigureAwait(false);
        return MapVote(in result);
    }

    internal async Task<ReplicaVoteResponse> TransferLeadershipAsync(LeadershipTransferRequest request, PeerCallContext context)
    {
        var h = EnsureHeader(request.Header, context, true);
        if (RefusesVotes(h.GroupId) || !string.Equals(request.Target, _nodeId, StringComparison.Ordinal) || string.Equals(h.SenderNodeId, _nodeId, StringComparison.Ordinal))
            return StubVoteRefusal();

        ReplicaVotingRecord? voting = null;
        if (!request.EffectiveVoting.IsEmpty && !ReplicaVotingRecordCodec.TryDecode(request.EffectiveVoting.Span, out voting))
            return StubVoteRefusal();

        RangeVoluntaryTransfer? offer = null;
        if (request.TransferIntent is { } intent)
        {
            if (!string.Equals(h.SenderNodeId, h.LeaderNodeId, StringComparison.Ordinal) || voting == null || VoluntaryOffer(h, _nodeId, h.Term, intent, voting) is not { } valid)
                return StubVoteRefusal();

            offer = valid;
        }
        else if (!await CanTransferAsync(h, _nodeId, h.Term, context.RequestAborted).ConfigureAwait(false))
        {
            return StubVoteRefusal();
        }

        var header = new ReplicaRpcHeader(h.GroupId, h.TopologyFingerprint, h.ConfigurationGeneration, h.Term, h.LeaderNodeId, h.SenderNodeId)
        {
            EffectiveVoting = voting,
        };
        var accepted = await _follower.AcceptTransferAsync(header, context.RequestAborted, offer).ConfigureAwait(false);
        return new ReplicaVoteResponse { Granted = accepted };
    }

    internal async Task<TransferReplicaStateResponse> TransferReplicaStateAsync(TransferReplicaStateRequest request, PeerCallContext context)
    {
        _ = EnsureHeader(request.Header, context, true);
        if (_transfers == null)
            return new TransferReplicaStateResponse { Term = 0, Success = false, RefusalCode = RefusalCodes.NotReady };

        var missingVoting = _dynamic && request is { StepCase: TransferReplicaStateRequest.StepOneofCase.Begin, Begin.EffectiveVoting: null };
        return missingVoting
            ? throw new ServerCallException(FrameStatus.InvalidArgument, "A dynamic transfer requires the effective voting configuration.")
            : await ReplicaTransferWire.ApplyAsync(_transfers, request, context.RequestAborted).ConfigureAwait(false);
    }

    /// <summary>Builds the ballot of a vote request; the candidate is the verified sender, never the claimed leader.</summary>
    /// <param name="header">Validated replication envelope identity.</param>
    /// <param name="request">The vote request.</param>
    /// <returns>The ballot for the follower.</returns>
    /// <exception cref="ServerCallException">The supplied voting configuration cannot be decoded.</exception>
    private static ElectionVoteRequest Ballot(EnvelopeHeader header, ReplicaVoteRequest request)
    {
        ReplicaVotingRecord? voting = null;
        var parsed = request.EffectiveVoting.IsEmpty || ReplicaVotingRecordCodec.TryDecode(request.EffectiveVoting.Span, out voting);
        return parsed
            ? new ElectionVoteRequest(header.SenderNodeId, header.Term, request.LastLogIndex, request.LastLogTerm) { EffectiveVoting = voting }
            : throw new ServerCallException(FrameStatus.InvalidArgument, "Ballot carries an invalid voting configuration.");
    }

    private static ReplicaVoteResponse MapVote(in FollowerLogVoteResult result) => new()
    {
        Term = result.CurrentTerm,
        Granted = result.Granted,
        RefusalCode = result.RefusalCode,
    };

    private static AppendReplicaEntriesResponse StubAppendRefusal(EnvelopeHeader header) => new()
    {
        Term = header.Term,

        // When refusing to append entries, report the follower's last log index as a conflict hint. This stub follower has no log; return 0 rather than
        // echoing the leader's PrevLogIndex which would mislead the leader.
        LastLogIndex = 0,
        Success = false,
        RefusalCode = RefusalCodes.NotReady,
    };

    /// <summary>Refuses a vote without reaching storage: this node serves no groups, automatic failover is off, or this node leads the group statically.</summary>
    /// <returns>A refusal reporting term zero, which observes no term.</returns>
    private static ReplicaVoteResponse StubVoteRefusal() => new()
    {
        Term = 0,
        Granted = false,
        RefusalCode = RefusalCodes.NotReady,
    };

    private async ValueTask<bool> CanTransferAsync(EnvelopeHeader header, string candidate, ulong sourceTerm, CancellationToken token) => TopologyIdentityMatches(header) &&
        (TransferEnabled || (_follower != null && await _follower.AllowsStartupTransferAsync(header.GroupId, candidate, sourceTerm, token).ConfigureAwait(false)));

    private EnvelopeHeader EnsureHeader(EnvelopeHeader? header, PeerCallContext context, bool requireLeader)
    {
        if (header == null || string.IsNullOrWhiteSpace(header.SenderNodeId))
            throw new ServerCallException(FrameStatus.InvalidArgument, "Replication envelope header with sender_node_id is required.");

        if (requireLeader && string.IsNullOrWhiteSpace(header.LeaderNodeId))
            throw new ServerCallException(FrameStatus.InvalidArgument, "Replication envelope header with leader_node_id is required.");

        _ = PeerAuth.EnsureTrustedPeer(context, _mtlsOptions, _peers, header.SenderNodeId, requireLeader ? header.LeaderNodeId : null);

        const string unsupported = "Unsupported replication envelope schema version.";
        var checkedHeader = header.SchemaVersion == EnvelopeSchema.Version ? header : throw new ServerCallException(FrameStatus.InvalidArgument, unsupported);
        return !_dynamic || TopologyIdentityMatches(checkedHeader)
            ? checkedHeader
            : throw new ServerCallException(FrameStatus.FailedPrecondition, "Replication envelope does not match the configured dynamic cluster identity.");
    }

    /// <summary>Checks whether votes for a group are refused before storage is reached.</summary>
    /// <param name="groupId">Replica group identifier of the vote.</param>
    /// <returns>
    /// <see langword="true" /> when this node serves no groups, automatic failover is off, or the group is the one this node owns,
    /// whose identifier is this node's identifier, and no election driver runs for it, so this node leads it statically.
    /// </returns>
    [MemberNotNullWhen(false, nameof(_follower))]
    private bool RefusesVotes(string groupId) =>
        _follower == null || !_votesEnabled || (string.Equals(groupId, _nodeId, StringComparison.Ordinal) && !_follower.IsElectionDriven(groupId));

    private bool TopologyIdentityMatches(EnvelopeHeader header) =>
        header.ConfigurationGeneration == _configurationGeneration && header.TopologyFingerprint.Span.SequenceEqual(_topologyFingerprint.Bytes);

    private RangeVoluntaryTransfer? VoluntaryOffer(EnvelopeHeader header, string target, ulong term, ReadOnlyMemory<byte> intent, ReplicaVotingRecord voting)
    {
        if (!_dynamic || !TopologyIdentityMatches(header) || VoluntaryTransfer == null || intent.Length != 16 || voting.IsJoint || !voting.CanVote(header.LeaderNodeId) ||
            !voting.CanVote(target))
            return null;

        var offer = new RangeVoluntaryTransfer(header.GroupId, header.LeaderNodeId, target, term, voting.Index, new Guid(intent.Span, true), VoluntaryTransfer);
        return offer.Authorized ? offer : null;
    }

    /// <summary>Enforces internal-listener + mTLS NodeId binding for closed replication RPCs.</summary>
    internal static class PeerAuth
    {
        /// <summary>
        /// Ensures the call arrived on the internal mTLS listener with a peer certificate whose NodeId is in
        /// <see cref="TopologyOptions.Peers" /> and matches <paramref name="claimedSenderNodeId" />. When
        /// <paramref name="claimedLeaderNodeId" /> is supplied, also binds the claimed leader identity to the same
        /// certificate. Host-header spoofing is ignored; <see cref="PeerCallContext.LocalPort" /> is authoritative.
        /// </summary>
        /// <param name="context">gRPC server call context.</param>
        /// <param name="options">Cluster mTLS options.</param>
        /// <param name="peers">
        /// The certificates of open connections already verified against the cluster trust root and the configured peers; <see langword="null" />
        /// when mTLS is not configured.
        /// </param>
        /// <param name="claimedSenderNodeId">Sender node id claimed by the request envelope.</param>
        /// <param name="claimedLeaderNodeId">Leader node id claimed by the request envelope; null when the operation is not leader-authorized.</param>
        /// <returns>Validated peer node id from the client certificate.</returns>
        /// <exception cref="ServerCallException">Thrown when the call is not a trusted internal replication peer.</exception>
        internal static string EnsureTrustedPeer(
            PeerCallContext context,
            MtlsOptions options,
            VerifiedPeerCertificates? peers,
            string claimedSenderNodeId,
            string? claimedLeaderNodeId = null)
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(claimedSenderNodeId);

            if (peers == null || options.InternalListenPort <= 0)
                throw new ServerCallException(FrameStatus.Unavailable, "Internal replication listener is not configured.");

            if (!context.InternalListener || context.LocalPort != options.InternalListenPort)
                throw new ServerCallException(FrameStatus.PermissionDenied, "Replication service is bound to the internal mTLS listener only.");

            var certificate = context.ClientCertificate ?? ThrowHelper.Throw<X509Certificate2>(
                new ServerCallException(FrameStatus.Unauthenticated, "Replication requires a trusted peer client certificate."));

            // The chain is built on the first call of a connection only; later calls reuse its verdict while the certificate stays valid.
            if (!peers.TryVerify(certificate, out var certificateNodeId))
                throw new ServerCallException(FrameStatus.Unauthenticated, "Replication peer certificate is not a configured cluster member.");

            var senderMatches = string.Equals(certificateNodeId, claimedSenderNodeId, StringComparison.Ordinal);
            var leaderMatches = claimedLeaderNodeId == null || string.Equals(certificateNodeId, claimedLeaderNodeId, StringComparison.Ordinal);
            return (senderMatches, leaderMatches) switch
            {
                (false, _) => throw new ServerCallException(FrameStatus.Unauthenticated, "Replication sender_node_id does not match the peer certificate NodeId."),
                (true, false) => throw new ServerCallException(FrameStatus.PermissionDenied, "Replication leader_node_id does not match the peer certificate NodeId."),
                (true, true) => certificateNodeId,
            };
        }
    }
}
