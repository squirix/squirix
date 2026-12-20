using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Replication;

/// <summary>Holds the root lock for a range-format volume. Only its data subtree may contain mutable state.</summary>
internal sealed class RangeVolume : IDisposable
{
    internal const string DescriptorName = "cluster-format";
    internal const string DataName = "range-data";
    internal const string PendingName = DescriptorName + ".pending";
    private const string TempName = PendingName + ".tmp";
    private readonly DataDirectoryLock _lease;

    private RangeVolume(DataDirectoryLock lease)
    {
        _lease = lease;
        DataDirectory = Path.Join(lease.Directory, DataName);
    }

    internal string DataDirectory { get; }

    public void Dispose() => _lease.Dispose();

    // Schema, partitioner, layout, policy, canonical format, durability, hash family, placement, protocol,
    // followed by the cluster UUID in network order. The exact same bytes bind the peer agreement.
    internal static byte[] Agreement(Guid cluster)
    {
        if (cluster == Guid.Empty)
            throw new InvalidDataException("A range volume requires a cluster UUID.");

        byte[] bytes = [.. "SQR3"u8, 1, 1, 1, 1, 3, 3, 3, 3, 2, .. cluster.ToByteArray(bigEndian: true)];
        return bytes;
    }

    internal static async Task<RangeVolume> OpenAsync(string directory, Guid cluster, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var root = FilePathValidator.ResolveValidatedDirectoryPath(directory);
        var agreement = Agreement(cluster);
        var existing = Inspect(root, agreement);
        var lease = DataDirectoryLock.Acquire(root);
        try
        {
            if (!lease.IsEnforced)
                throw new IOException("Range storage requires exclusive directory locking.");

            // Repeat under the writer lock. A concurrent opener may have initialized another cluster.
            var state = Inspect(root, agreement);
            if (state != VolumeState.Complete)
            {
                if (state < existing)
                    throw new InvalidDataException("The cluster descriptor disappeared during startup.");

                token.ThrowIfCancellationRequested();
                var pending = Path.Join(root, PendingName);
                // Publish a durable intent before creating the subtree. Only an exact intent with
                // no data can be resumed. A previously completed volume cannot be reinitialized.
                if (state == VolumeState.Empty)
                    await CatalogGenesisStore.PublishIdentityFileAsync(
                        Path.Join(root, TempName), pending, agreement, token).ConfigureAwait(false);

                token.ThrowIfCancellationRequested();
                _ = DirectoryEx.CreateDirectory(Path.Join(root, DataName));
                token.ThrowIfCancellationRequested();
                _ = FileEx.PublishFile(pending, Path.Join(root, DescriptorName), TimeProvider.System);
            }

            token.ThrowIfCancellationRequested();
            return new RangeVolume(lease);
        }
        catch
        {
            lease.Dispose();
            throw;
        }
    }

    internal static DataDirectoryLock AcquireLegacyLock(string directory)
    {
        var root = FilePathValidator.ResolveValidatedDirectoryPath(directory);
        RejectRangeState(root);
        var lease = DataDirectoryLock.Acquire(root);
        try
        {
            RejectRangeState(root);
            return lease;
        }
        catch
        {
            lease.Dispose();
            throw;
        }
    }

    private static void RejectRangeState(string root)
    {
        foreach (var name in new[] { DescriptorName, PendingName, TempName, DataName })
        {
            if (Path.Exists(Path.Join(root, name)))
                throw new InvalidDataException("This data directory belongs to a range cluster.");
        }
    }

    private static VolumeState Inspect(string root, byte[] agreement)
    {
        var directory = new DirectoryInfo(root);
        directory.Refresh();
        if (!directory.Exists)
            return VolumeState.Empty;

        var state = VolumeState.Empty;
        var data = false;
        foreach (var entry in directory.EnumerateFileSystemInfos())
        {
            if ((entry.Attributes & FileAttributes.ReparsePoint) != 0)
                throw new InvalidDataException("Range volume entries must not be links.");

            switch (entry.Name)
            {
                case DataDirectoryLock.LockFileName when entry is FileInfo { Length: 0 }:
                    break;
                case DescriptorName or PendingName when entry is FileInfo file && file.Length == agreement.Length:
                    if (state != VolumeState.Empty)
                        throw new InvalidDataException("Conflicting cluster descriptors.");

                    using (var stream = file.OpenRead())
                    {
                        var bytes = new byte[agreement.Length];
                        stream.ReadExactly(bytes);
                        if (!bytes.AsSpan().SequenceEqual(agreement) || stream.ReadByte() != -1)
                            throw new InvalidDataException("Incompatible range format or cluster identity.");
                    }

                    state = entry.Name == DescriptorName ? VolumeState.Complete : VolumeState.Pending;
                    break;
                case DataName when entry is DirectoryInfo:
                    data = true;
                    break;
                default:
                    throw new InvalidDataException("Range initialization requires an empty volume or an exact format match.");
            }
        }

        if (state == VolumeState.Pending && data)
        {
            using var entries = Directory.EnumerateFileSystemEntries(Path.Join(root, DataName)).GetEnumerator();
            if (entries.MoveNext())
                throw new InvalidDataException("Pending range initialization cannot contain storage data.");
        }

        if (state != VolumeState.Pending && data != (state == VolumeState.Complete))
            throw new InvalidDataException("The range volume is missing its descriptor or its data directory.");

        return state;
    }

    private enum VolumeState
    {
        Empty,
        Pending,
        Complete,
    }
}
