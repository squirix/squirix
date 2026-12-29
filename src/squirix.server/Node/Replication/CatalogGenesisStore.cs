using System;
using System.Buffers;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Replication;

/// <summary>Persists or recovers the initial local voter identity before metadata election.</summary>
/// <remarks>The caller holds the exclusive data-directory lock when authorizing genesis.</remarks>
[Immutable]
internal sealed class CatalogGenesisStore
{
    internal const string GenesisName = "cluster-genesis";
    internal const string TempName = GenesisName + FileExtensions.Temp;

    private const int MaximumBytes = 64 * 1024;
    private readonly string _directory;
    private readonly string _path;
    private readonly string _tempPath;

    internal CatalogGenesisStore(string dataDirectory)
    {
        _directory = FilePathValidator.ResolveValidatedDirectoryPath(dataDirectory);
        _path = PathEx.Combine(_directory, GenesisName);
        _tempPath = PathEx.Combine(_directory, TempName);
    }

    internal static string ComputeDigest(GenesisManifest manifest)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest);
        if (manifest.Version == GenesisManifest.RangeVersion)
            bytes = [.. RangeVolume.Agreement(manifest.ClusterId), .. bytes];
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        _ = SHA256.HashData(bytes, digest);
        return Convert.ToHexString(digest);
    }

    internal static byte[] EncodeIdentity(CatalogGenesisFile genesis)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.CatalogGenesisFile);
        return bytes.Length > MaximumBytes ? throw new InvalidDataException("Cluster identity file length is invalid.") : bytes;
    }

    internal static void EnsureFreshDirectory(string directory)
    {
        var hasLegacyState = LegacyVolume.HasStamp(directory) || File.Exists(PathEx.Combine(directory, Ledger.CurrentFileName)) ||
                             Directory.Exists(PathEx.Combine(directory, GroupStoragePaths.RootSegment)) || LegacyVolume.HasDurableCacheJournalState(directory);
        var hasOrphanCatalog = File.Exists(PathEx.Combine(directory, CatalogCheckpointStore.FirstName)) ||
                               File.Exists(PathEx.Combine(directory, CatalogCheckpointStore.SecondName));
        if (hasLegacyState || hasOrphanCatalog)
            throw new InvalidDataException("A new cluster identity requires an empty data volume. Configure a new data directory for the dynamic cluster.");
    }

    internal static async Task PublishIdentityFileAsync(string tempPath, string path, byte[] bytes, CancellationToken cancellationToken)
    {
        if (bytes.Length > MaximumBytes)
            throw new InvalidDataException("Cluster identity file length is invalid.");

        var published = false;
        try
        {
            using (var handle = FileEx.OpenPrivate(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                await RandomAccess.WriteAsync(handle, bytes, 0, cancellationToken).ConfigureAwait(false);
                RandomAccess.FlushToDisk(handle);
            }

            cancellationToken.ThrowIfCancellationRequested();
            _ = FileEx.PublishFile(tempPath, path, TimeProvider.System);
            published = true;
        }
        finally
        {
            if (!published)
                _ = FileEx.TryDeleteFile(tempPath);
        }
    }

    internal static Task<GenesisManifest> ReadExplicitManifestAsync(string path, CancellationToken cancellationToken) => ReadFileAsync(
        FilePathValidator.ResolveValidatedFilePath(path),
        static bytes => DecodeExplicit(bytes.Span),
        cancellationToken);

    internal static async Task<T?> ReadOptionalIdentityFileAsync<T>(string path, Func<ReadOnlyMemory<byte>, T> decode, CancellationToken cancellationToken)
        where T : class
    {
        try
        {
            return await ReadFileAsync(path, decode, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
    }

    internal async Task<CatalogGenesisFile> AuthorizeAsync(string localNodeId, GenesisManifest? explicitGenesis, CancellationToken cancellationToken)
    {
        var previous = await ReadAsync(cancellationToken).ConfigureAwait(false);
        if (previous != null)
            return Restore(previous, localNodeId, explicitGenesis);

        if (explicitGenesis == null)
            throw new InvalidDataException("A fresh cluster member requires an explicit genesis manifest.");

        EnsureFreshDirectory(_directory);
        if (File.Exists(Path.Join(_directory, CatalogJoinStore.RequestName)) || File.Exists(Path.Join(_directory, CatalogJoinStore.ReceiptName)))
            throw new InvalidDataException("The volume already has a durable cluster join identity.");

        var manifest = explicitGenesis.Canonicalize();
        if (manifest.Version == GenesisManifest.RangeVersion)
            _ = RangeGroupAdmission.Initial(manifest);
        var voter = manifest.RequireMember(localNodeId);
        var genesis = new CatalogGenesisFile(voter.NodeId, voter.Incarnation, manifest, ComputeDigest(manifest));
        var bytes = EncodeIdentity(genesis);
        await PublishIdentityFileAsync(_tempPath, _path, bytes, cancellationToken).ConfigureAwait(false);
        return genesis;
    }

    internal async Task<GenesisManifest?> CheckFreshStartupAsync(CancellationToken cancellationToken)
    {
        var previous = await ReadAsync(cancellationToken).ConfigureAwait(false);
        if (previous == null)
            EnsureFreshDirectory(_directory);

        return previous?.Manifest;
    }

    internal Task<CatalogGenesisFile?> ReadAsync(CancellationToken cancellationToken) =>
        ReadOptionalIdentityFileAsync(_path, static bytes => Decode(bytes.Span), cancellationToken);

    private static CatalogGenesisFile Decode(ReadOnlySpan<byte> bytes)
    {
        CatalogGenesisFile? genesis;
        try
        {
            genesis = JsonSerializer.Deserialize(bytes, CatalogGenesisJsonContext.Default.CatalogGenesisFile);
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("Cluster genesis file format is invalid.", exception);
        }

        if (genesis == null)
            throw new InvalidDataException("Cluster genesis file is empty.");

        var manifest = genesis.Manifest.Canonicalize();
        var voter = manifest.RequireMember(genesis.LocalNodeId);
        return voter.Incarnation == genesis.LocalIncarnation && string.Equals(genesis.Digest, ComputeDigest(manifest), StringComparison.Ordinal)
            ? genesis with { Manifest = manifest }
            : throw new InvalidDataException("Local voter identity or manifest digest differs from the committed genesis.");
    }

    private static GenesisManifest DecodeExplicit(ReadOnlySpan<byte> bytes)
    {
        try
        {
            var manifest = JsonSerializer.Deserialize(bytes, CatalogGenesisJsonContext.Default.GenesisManifest);
            return manifest != null ? manifest.Canonicalize() : throw new InvalidDataException("Explicit genesis manifest is empty.");
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("Explicit genesis manifest format is invalid.", exception);
        }
    }

    private static async Task<T> ReadFileAsync<T>(string path, Func<ReadOnlyMemory<byte>, T> decode, CancellationToken cancellationToken)
    {
        using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.SequentialScan);
        var size = RandomAccess.GetLength(handle);
        if (size is <= 0 or > MaximumBytes)
            throw new InvalidDataException("Cluster identity file length is invalid.");

        var count = int.CreateChecked(size);
        var bytes = ArrayPool<byte>.Shared.Rent(count);
        try
        {
            var read = await HandleEx.ReadExactAsync(handle, bytes.AsMemory(0, count), 0, cancellationToken).ConfigureAwait(false);
            return read != null ? decode(bytes.AsMemory(0, count)) : throw new InvalidDataException("Cluster identity file was truncated.");
        }
        finally
        {
            ArrayPool<byte>.Shared.ReturnCleared(bytes);
        }
    }

    private static CatalogGenesisFile Restore(CatalogGenesisFile previous, string localNodeId, GenesisManifest? configured)
    {
        if (!string.Equals(previous.LocalNodeId, localNodeId, StringComparison.Ordinal))
            throw new InvalidDataException("The configured node does not match the durable genesis voter.");

        var digest = configured == null ? previous.Digest : ComputeDigest(configured.Canonicalize());
        return string.Equals(previous.Digest, digest, StringComparison.Ordinal)
            ? previous
            : throw new InvalidDataException("The configured genesis manifest does not match the durable cluster identity.");
    }
}
