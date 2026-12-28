using System;
using System.IO;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Admits cluster-CA identities using an elected and authorized metadata leader.</summary>
internal sealed class CatalogJoinService
{
    private static readonly CatalogJoinReply Rejected = new(CatalogJoinStatus.Rejected, null, null);
    private static readonly CatalogJoinReply Unavailable = new(CatalogJoinStatus.Unavailable, null, null);
    private readonly CatalogHostState _catalog;
    private readonly VerifiedPeerCertificates _certificates;
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupCommitters _committers;

    internal CatalogJoinService(CatalogHostState catalog, ReplicaGroupCommitters committers, VerifiedPeerCertificates certificates, TimeProvider clock)
    {
        _catalog = catalog;
        _committers = committers;
        _certificates = certificates;
        _clock = clock;
    }

    internal async Task ServeAsync(SslStream stream, CancellationToken graceful, CancellationToken abort)
    {
        if (stream.RemoteCertificate is not X509Certificate2 certificate || !_certificates.TryVerifyCandidate(certificate, out var peer))
            return;

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10), _clock);
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, graceful, abort);
        var token = budget.Token;
        CatalogJoinRequest request;
        try
        {
            request = await CatalogJoinWire.ReadRequestAsync(stream, token).ConfigureAwait(false);
        }
        catch (InvalidDataException)
        {
            await CatalogJoinWire.WriteReplyAsync(stream, Rejected, token).ConfigureAwait(false);
            return;
        }

        var reply = await AdmitAsync(request, peer, token).ConfigureAwait(false);
        await CatalogJoinWire.WriteReplyAsync(stream, reply, token).ConfigureAwait(false);
    }

    private static CatalogJoinReply BuildReply(CatalogJoinRequest request, CatalogCheckpoint current, CatalogAdmission admission, GenesisManifest manifest) => new(
        CatalogJoinStatus.Accepted,
        admission,
        manifest,
        current.Revision > request.KnownRevision ? CatalogCheckpointStore.Pack(current) : null)
    {
        Agreement = request.Agreement,
    };

    private static CatalogJoinReply ReadGenesisMember(CatalogJoinRequest request, GenesisManifest manifest, CatalogCheckpoint? current) => current switch
    {
        { Membership: { } membership } when membership.FindGenesisAdmission(request.Node) is { } admission => BuildReply(request, current, admission, manifest),
        { Membership: not null } => Rejected,
        _ => Unavailable,
    };

    private async Task<CatalogJoinReply> AdmitAsync(CatalogJoinRequest request, string authenticatedNode, CancellationToken token)
    {
        var manifest = _catalog.Manifest;
        var ranges = manifest.Version == GenesisManifest.RangeVersion;
        if (!request.Matches(manifest.ClusterId, ranges, manifest.DataReplicaCount) || request.Node == null ||
            !string.Equals(request.Node.NodeId, authenticatedNode, StringComparison.Ordinal))
            return Rejected;

        var current = _catalog.Current;
        if (current?.Membership == null)
            return Unavailable;
        if (current.Membership.IsRetired(authenticatedNode))
            return Rejected;
        if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is not { } committer)
            return CatalogJoinReply.Redirect(manifest, current);

        try
        {
            if (request.OperationId == Guid.Empty || current.Membership.FindReceipt(request, authenticatedNode) != null)
                return await VerifyMemberAsync(request, committer, token).ConfigureAwait(false);

            var command = new CatalogLogCommand(
                ranges ? CatalogLogCommand.RangeVersion : CatalogLogCommand.CurrentVersion,
                request.ClusterId,
                0,
                0,
                CatalogOperation.Admit,
                null,
                request,
                authenticatedNode);
            var published = await committer.CommitCatalogAsync(command, token).ConfigureAwait(false);
            return published.Membership?.FindReceipt(request, authenticatedNode) is { } admitted ? BuildReply(request, published, admitted, manifest) : Rejected;
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
        {
            return CatalogJoinReply.Redirect(manifest, current);
        }
        catch (SquirixException error) when (error.Code is SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests)
        {
            return CatalogJoinReply.Redirect(manifest, current);
        }
    }

    private async Task<CatalogJoinReply> VerifyMemberAsync(CatalogJoinRequest request, ReplicaGroupCommitter committer, CancellationToken token)
    {
        var manifest = _catalog.Manifest;
        var tenure = committer.Tenure;
        await committer.ConfirmReadAsync(token).ConfigureAwait(false);
        var verified = committer.Applier.Catalog?.Current;
        if (verified?.Membership == null || !ReferenceEquals(tenure, committer.Tenure) || tenure?.Authorized != true)
            return Unavailable;

        if (request.OperationId == Guid.Empty)
            return ReadGenesisMember(request, manifest, verified);

        var receipt = verified.Membership.FindReceipt(request, request.Node.NodeId);
        return receipt is { } previous ? BuildReply(request, verified, previous, manifest) : Rejected;
    }
}
