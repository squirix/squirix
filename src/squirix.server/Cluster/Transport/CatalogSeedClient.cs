using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Utils;

namespace Squirix.Server.Cluster.Transport;

/// <summary>Connects to authenticated metadata seeds in configured order.</summary>
[Immutable]
internal sealed class CatalogSeedClient
{
    private static readonly TimeSpan AdmissionRetryBudget = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan AdmissionRetryInterval = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan SeedTimeout = TimeSpan.FromSeconds(3);
    private readonly PeerChainCache _chains;
    private readonly TimeProvider _clock;
    private readonly MtlsCertificate _material;

    internal CatalogSeedClient(MtlsCertificate material, TimeProvider clock)
    {
        _material = material;
        _chains = material.PeerChains ?? ThrowHelper.Throw<PeerChainCache>(new InvalidOperationException("Catalog admission requires a cluster trust root."));
        _clock = clock;
    }

    internal async Task<CatalogJoinReply> JoinAnyAsync(IReadOnlyList<(string NodeId, Uri Address)> seeds, CatalogJoinRequest request, CancellationToken cancellationToken)
    {
        CatalogJoinReply? accepted = null;
        CatalogJoinReply? rejection = null;
        List<(string NodeId, Uri Address)>? referred = null;
        for (var index = 0; index < seeds.Count + (referred?.Count ?? 0); index++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var seed = index < seeds.Count ? seeds[index] : referred![index - seeds.Count];
            var reply = await ContactSeedAsync(seed, request, cancellationToken).ConfigureAwait(false);
            if (reply is { Status: CatalogJoinStatus.Unavailable, Manifest: { } manifest } && request.KnownRevision == 0 && referred == null &&
                manifest.ClusterId == request.ClusterId)
                referred = ReadReferrals(seeds, request.Node.NodeId, manifest, reply);
            if (reply?.Status == CatalogJoinStatus.Accepted)
            {
                if (reply.Checkpoint is { Length: > 0 } || request.KnownRevision == 0)
                    return reply;

                accepted = reply;
            }

            if (reply?.Status == CatalogJoinStatus.Rejected)
                rejection = reply;
        }

        return accepted ?? rejection ?? new CatalogJoinReply(CatalogJoinStatus.Unavailable, null, null);
    }

    internal async Task<CatalogJoinReply> JoinAsync((string NodeId, Uri Address) seed, CatalogJoinRequest request, CancellationToken cancellationToken)
    {
        var address = seed.Address;
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(new DnsEndPoint(address.IdnHost, address.Port), cancellationToken).ConfigureAwait(false);
        var stream = new SslStream(new NetworkStream(socket, false));
        await using var disposal = stream.ConfigureAwait(false);
        var tls = PeerClientTls.Create(
            address.IdnHost,
            _material,
            CatalogJoinWire.Protocol,
            (_, presented, _, _) => presented is X509Certificate2 certificate && _chains.TryVerify(certificate, _clock.GetUtcNow(), out var verdict) &&
                                    string.Equals(verdict.NodeId, seed.NodeId, StringComparison.Ordinal));
        await stream.AuthenticateAsClientAsync(tls, cancellationToken).ConfigureAwait(false);
        if (stream.NegotiatedApplicationProtocol != CatalogJoinWire.Protocol)
            throw new InvalidDataException("Seed does not support the catalog admission protocol.");

        await CatalogJoinWire.WriteRequestAsync(stream, request, cancellationToken).ConfigureAwait(false);
        var reply = await CatalogJoinWire.ReadReplyAsync(stream, cancellationToken).ConfigureAwait(false);
        return (reply.Status == CatalogJoinStatus.Accepted || reply.Manifest != null) && !reply.Matches(request)
            ? new CatalogJoinReply(CatalogJoinStatus.Rejected, null, null)
            : reply;
    }

    internal async Task<CatalogJoinReply> JoinForAdmissionAsync(IReadOnlyList<(string NodeId, Uri Address)> seeds, CatalogJoinRequest request, CancellationToken cancellationToken)
    {
        var reply = await JoinAnyAsync(seeds, request, cancellationToken).ConfigureAwait(false);
        if (reply.Status != CatalogJoinStatus.Unavailable || seeds.Count == 0)
            return reply;

        // The persisted operation and incarnation are reused even if an earlier commit lost its reply.
        using var deadline = new CancellationTokenSource(AdmissionRetryBudget, _clock);
        using var retry = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, cancellationToken);
        try
        {
            do
            {
                await Task.Delay(AdmissionRetryInterval, _clock, retry.Token).ConfigureAwait(false);
                reply = await JoinAnyAsync(seeds, request, retry.Token).ConfigureAwait(false);
            }
            while (reply.Status == CatalogJoinStatus.Unavailable);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            return reply;
        }

        return reply;
    }

    private static List<(string NodeId, Uri Address)> ReadReferrals(
        IReadOnlyList<(string NodeId, Uri Address)> configured,
        string localNodeId,
        GenesisManifest manifest,
        CatalogJoinReply reply)
    {
        var alternatives = new List<(string NodeId, Uri Address)>(GenesisManifest.MetadataVoters);
        try
        {
            var canonical = manifest.Canonicalize();
            var tried = new HashSet<string>(StringComparer.Ordinal) { localNodeId };
            foreach (var (nodeId, _) in configured)
                _ = tried.Add(nodeId);

            var voters = reply.Referrals.IsDefaultOrEmpty ? canonical.Voters : reply.Referrals;
            if (voters.Length is < GenesisManifest.MetadataVoters or > GenesisManifest.MetadataVoters + 1)
                return alternatives;

            var addresses = new HashSet<(string Host, int Port)>();
            var identities = new HashSet<string>(StringComparer.Ordinal);
            foreach (var voter in voters)
            {
                if (voter == null || !identities.Add(voter.NodeId) || !voter.TryAddAddresses(addresses))
                    return [];
            }

            foreach (var voter in voters)
            {
                if (tried.Add(voter.NodeId))
                    alternatives.Add((voter.NodeId, voter.PeerAddress));
            }
        }
        catch (InvalidDataException)
        {
            // A malformed referral contributes no endpoints.
        }

        return alternatives;
    }

    private async Task<CatalogJoinReply?> ContactSeedAsync((string NodeId, Uri Address) seed, CatalogJoinRequest request, CancellationToken caller)
    {
        using var timeout = new CancellationTokenSource(SeedTimeout, _clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, caller);
        try
        {
            return await JoinAsync(seed, request, attempt.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !caller.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is IOException or InvalidDataException or AuthenticationException or SocketException)
        {
            caller.ThrowIfCancellationRequested();
            return null;
        }
    }
}
