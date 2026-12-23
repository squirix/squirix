using System;
using System.IO;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Replication;

/// <summary>Persists a join attempt before contacting peers and validates its separately committed receipt.</summary>
/// <remarks>Use under the same exclusive data-directory lock as genesis and follower storage.</remarks>
[Immutable]
internal sealed class CatalogJoinStore
{
    internal const string RequestName = "cluster-join-request";
    internal const string ReceiptName = "cluster-join-receipt";

    private readonly string _directory;
    private readonly string _requestPath;
    private readonly string _receiptPath;
    private readonly bool _rangeFormat;

    internal CatalogJoinStore(string dataDirectory, bool rangeFormat = false)
    {
        _rangeFormat = rangeFormat;
        _directory = FilePathValidator.ResolveValidatedDirectoryPath(dataDirectory);
        _requestPath = PathEx.Combine(_directory, RequestName);
        _receiptPath = PathEx.Combine(_directory, ReceiptName);
    }

    internal async Task CheckFreshStartupAsync(CancellationToken token)
    {
        if (await ReadRequestAsync(token).ConfigureAwait(false) == null)
            RequireFreshVolume();
    }

    internal async Task<CatalogJoinRequest> PrepareAsync(Guid clusterId, CatalogNodeIdentity configured, CancellationToken token, int replicaCount = 0)
    {
        var request = await ReadRequestAsync(token).ConfigureAwait(false);
        if (request != null)
        {
            return request.Matches(clusterId, _rangeFormat, replicaCount) && request.Node == configured with { Incarnation = request.Node.Incarnation }
                ? request
                : throw new InvalidDataException("The configured cluster or advertised node differs from the durable join attempt.");
        }

        RequireFreshVolume();
        var local = configured with { Incarnation = Guid.NewGuid() };
        var pending = _rangeFormat
            ? CatalogJoinRequest.ForRange(clusterId, Guid.NewGuid(), local, replicaCount)
            : new CatalogJoinRequest(clusterId, Guid.NewGuid(), CatalogMembership.AdmissionVersion, local);
        ValidateRequest(pending);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(pending, CatalogGenesisJsonContext.Default.CatalogJoinRequest);
        await PublishAsync(_requestPath, bytes, token).ConfigureAwait(false);
        return pending;
    }

    internal async Task<CatalogJoinReceipt?> ReadReceiptAsync(CancellationToken token)
    {
        var receipt = await ReadAsync(_receiptPath, CatalogGenesisJsonContext.Default.CatalogJoinReceipt, token).ConfigureAwait(false);
        if (receipt == null)
            return null;

        var request = await ReadRequestAsync(token).ConfigureAwait(false);
        return request == null
            ? throw new InvalidDataException("The durable join receipt has no matching local request.")
            : ValidateReceipt(request, receipt);
    }

    internal async Task<CatalogJoinReceipt> CompleteAsync(CatalogJoinReply reply, CancellationToken token)
    {
        if (reply is not { Status: CatalogJoinStatus.Accepted, Admission: { } admission, Manifest: { } manifest })
            throw new InvalidDataException("The seed did not return a committed catalog admission.");

        var request = await ReadRequestAsync(token).ConfigureAwait(false)
                      ?? ThrowHelper.Throw<CatalogJoinRequest>(new InvalidDataException("A join receipt requires a durable local request."));

        if (!reply.Matches(request))
            throw new InvalidDataException("The seed returned an incompatible admission contract.");

        var receipt = ValidateReceipt(request, new CatalogJoinReceipt(admission, manifest, CatalogGenesisStore.ComputeDigest(manifest.Canonicalize())));
        var previous = await ReadReceiptAsync(token).ConfigureAwait(false);
        if (previous != null)
        {
            return receipt.Admission == previous.Admission && string.Equals(receipt.Digest, previous.Digest, StringComparison.Ordinal)
                ? previous
                : throw new InvalidDataException("The seed returned conflicting committed join identities.");
        }

        if (_rangeFormat)
        {
            // The receipt permits seedless restart. Persist its voter directory first, preserving
            // any newer checkpoint from a prior attempt interrupted before receipt publication.
            var mirror = new CatalogJoinedReplica(new CatalogCheckpointStore(_directory, rangeFormat: true), receipt);
            await mirror.RestoreAsync(token).ConfigureAwait(false);
            await mirror.InstallAsync(reply, token).ConfigureAwait(false);
        }

        var bytes = JsonSerializer.SerializeToUtf8Bytes(receipt, CatalogGenesisJsonContext.Default.CatalogJoinReceipt);
        await PublishAsync(_receiptPath, bytes, token).ConfigureAwait(false);
        return receipt;
    }

    private static Task<T?> ReadAsync<T>(string path, JsonTypeInfo<T> schema, CancellationToken token)
        where T : class =>
        CatalogGenesisStore.ReadOptionalIdentityFileAsync(path, bytes => Decode(bytes.Span, schema), token);

    private static T Decode<T>(ReadOnlySpan<byte> bytes, JsonTypeInfo<T> schema)
        where T : class
    {
        try
        {
            return JsonSerializer.Deserialize(bytes, schema) ?? ThrowHelper.Throw<T>(new InvalidDataException("The cluster join identity file is empty."));
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("The cluster join identity file is malformed.", exception);
        }
    }

    private static CatalogJoinReceipt ValidateReceipt(CatalogJoinRequest request, CatalogJoinReceipt receipt)
    {
        var manifest = receipt.Manifest.Canonicalize();
        var prefix = CatalogMembership.Bootstrap(manifest, 1);
        var (_, verified) = prefix.ApplyAdmission(request, request.Node.NodeId, receipt.Admission.Revision);
        return verified != null && verified == receipt.Admission && string.Equals(receipt.Digest, CatalogGenesisStore.ComputeDigest(manifest), StringComparison.Ordinal)
            ? receipt with { Manifest = manifest }
            : throw new InvalidDataException("The committed join receipt differs from the durable identity or cluster.");
    }

    private static Task PublishAsync(string path, byte[] bytes, CancellationToken token) =>
        CatalogGenesisStore.PublishIdentityFileAsync(path + FileExtensions.Temp, path, bytes, token);

    private void ValidateRequest(CatalogJoinRequest request)
    {
        if (!request.Matches(request.ClusterId, _rangeFormat, request.ExpectedReplicaCount) || request.OperationId == Guid.Empty || request.KnownRevision != 0 ||
            request.Node?.TryAddAddresses([]) != true)
            throw new InvalidDataException("The cluster join request is invalid.");
    }

    private void RequireFreshVolume()
    {
        if (File.Exists(PathEx.Combine(_directory, CatalogGenesisStore.GenesisName)) || File.Exists(_receiptPath))
            throw new InvalidDataException("The volume already has durable cluster identity.");

        CatalogGenesisStore.EnsureFreshDirectory(_directory);
    }

    private async Task<CatalogJoinRequest?> ReadRequestAsync(CancellationToken token)
    {
        var request = await ReadAsync(_requestPath, CatalogGenesisJsonContext.Default.CatalogJoinRequest, token).ConfigureAwait(false);
        if (request != null)
            ValidateRequest(request);

        return request;
    }
}
