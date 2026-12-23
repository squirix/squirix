using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Walks the stored entries of the node by the replica group that owns each key.</summary>
/// <remarks>
/// The walk reads the entries the local cache reports as live, which includes an entry past its deadline that no committed record has
/// removed yet, and names the owner of each key through the node locator.
/// </remarks>
[Immutable]
internal sealed class ReplicaGroupEntries
{
    private readonly INodeLocator _locator;
    private readonly ICacheSnapshotReader<StoredValue> _reader;
    private readonly RangeKeyReader? _inventory;
    private readonly ICacheRawReader<StoredValue>? _raw;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupEntries" /> class.</summary>
    /// <param name="reader">The stored entries.</param>
    /// <param name="locator">The key owner lookup, which names the group of a key.</param>
    internal ReplicaGroupEntries(ICacheSnapshotReader<StoredValue> reader, INodeLocator locator)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(locator);
        _reader = reader;
        _locator = locator;
    }

    internal ReplicaGroupEntries(
        ICacheSnapshotReader<StoredValue> reader,
        INodeLocator locator,
        RangeKeyReader inventory,
        ICacheRawReader<StoredValue> raw)
        : this(reader, locator)
    {
        ArgumentNullException.ThrowIfNull(inventory);
        ArgumentNullException.ThrowIfNull(raw);
        _inventory = inventory;
        _raw = raw;
    }

    internal async IAsyncEnumerable<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)> EnumeratePhysicalAsync(
        [EnumeratorCancellation] CancellationToken token, RangeServingPrefix? required = null)
    {
        var (inventory, raw) = PhysicalReaders();
        await foreach (var key in inventory(0, RangeBoundaryCodec.EndOfSpace, token).ConfigureAwait(false))
        {
            if (raw.GetEntryRaw(key, token) is { } entry)
                yield return (key, entry);
            else if (required?.Image is { } image &&
                required.CoversPhysical(image.Cluster, image.Applied.Index, image.Configuration, image.Applied.Term, key.Namespace, key.Key))
                throw new InvalidDataException("A covered physical range key disappeared during capture.");
        }
    }

    /// <summary>Names the group that owns a key.</summary>
    /// <param name="cacheName">The cache the key belongs to.</param>
    /// <param name="key">The key.</param>
    /// <returns>The identifier of the owning group.</returns>
    internal string OwnerOf(string cacheName, string key) => _locator.GetOwner(cacheName, key);

    /// <summary>Enumerates the stored entries, in the order of the local cache, optionally of one group.</summary>
    /// <param name="groupId">The only group to yield, or <see langword="null" /> for every group.</param>
    /// <param name="cancellationToken">Cancellation token of the walk.</param>
    /// <returns>The matching entries.</returns>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken" /> was canceled.</exception>
    internal async IAsyncEnumerable<ReplicaGroupEntry> EnumerateAsync(string? groupId, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var (key, entry) in _reader.EnumerateLiveAsync(cancellationToken).ConfigureAwait(false))
        {
            var owner = _locator.GetOwner(key.Namespace, key.Key);
            if (groupId != null && !string.Equals(owner, groupId, StringComparison.Ordinal))
                continue;

            yield return new ReplicaGroupEntry(owner, key.Namespace, key.Key, entry);
        }
    }

    /// <summary>Enumerates the live keys owned by one group without materializing their entries.</summary>
    /// <param name="groupId">The group whose keys to yield.</param>
    /// <param name="cancellationToken">Cancellation token of the walk.</param>
    /// <returns>The matching keys in local cache order.</returns>
    internal async IAsyncEnumerable<CacheKey> EnumerateKeysAsync(string groupId, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var key in _reader.EnumerateLiveKeysAsync(cancellationToken).ConfigureAwait(false))
        {
            if (string.Equals(OwnerOf(key.Namespace, key.Key), groupId, StringComparison.Ordinal))
                yield return key;
        }
    }

    private (RangeKeyReader Inventory, ICacheRawReader<StoredValue> Raw) PhysicalReaders() =>
        _inventory != null && _raw != null
            ? (_inventory, _raw)
            : throw new InvalidOperationException("Range transfer requires the physical inventory.");

    /// <summary>Owned by one repair pass, from capture under the commit gate through the last gateway call.</summary>
    internal sealed class Frozen : IAsyncDisposable
    {
        private readonly ReplicaGroupEntries _entries;
        private Stream? _file;
        private ReadOnlyMemory<byte> _metadata;
        private ReplicaStateTotals _totals;

        internal Frozen(ReplicaGroupEntries entries)
        {
            _entries = entries;
        }

        public async ValueTask DisposeAsync()
        {
            _metadata = default;
            if (_file != null)
            {
                await _file.DisposeAsync().ConfigureAwait(false);
                _file = null;
            }
        }

        internal bool Matches(ReadOnlyMemory<byte> metadata) => !metadata.IsEmpty && metadata.Equals(_metadata) && _file != null;

        internal async Task<bool> CaptureAsync(RangeServingPrefix prefix, ReadOnlyMemory<byte> metadata, CancellationToken token)
        {
            var image = prefix.Image;
            if (_file != null || metadata.IsEmpty || prefix.ForkReplay().BlocksTransfer(image.Applied.Index) ||
                !metadata.Span.SequenceEqual(image.Pack()))
                return false;

            var checksum = new ReplicaStateChecksum();
            var file = RangeParticipantStage.CreateSpill();
            _file = file;
            await foreach (var (key, entry) in _entries.EnumeratePhysicalAsync(token, prefix).ConfigureAwait(false))
            {
                var origin = entry.ReplicaOrigin;
                var covered = prefix.CoversPhysical(image.Cluster, image.Applied.Index, image.Configuration, image.Applied.Term, key.Namespace, key.Key);
                if (!covered && origin.Group != image.Group)
                    continue;
                if (!covered || !origin.IsKnown || origin.Group != image.Group || origin.Index > image.Applied.Index)
                    return false;

                var item = new ReplicaStateEntry(
                    key.Namespace,
                    WireReader.Utf8.GetBytes(key.Key),
                    ReplicaCacheApplier.EncodeEntry(entry),
                    entry.ExpiresUtc?.Ticks ?? 0);
                var frame = ReplicaHandoffImageCodec.Encode(new ReplicaHandoffImageItem(item));
                await file.WriteAsync(frame, token).ConfigureAwait(false);
                checksum.Add(in item);
            }

            await file.FlushAsync(token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            file.Position = 0;
            _totals = checksum.Totals;
            _metadata = metadata;
            return true;
        }

        internal async IAsyncEnumerable<ReplicaStateEntry> ReadAsync([EnumeratorCancellation] CancellationToken token)
        {
            var file = OpenCapture();
            var checksum = new ReplicaStateChecksum();
            using var scratch = MemoryPool<byte>.Shared.Rent(sizeof(int));
            var size = scratch.Memory[..sizeof(int)];
            while (file.Position < file.Length)
            {
                await file.ReadExactlyAsync(size, token).ConfigureAwait(false);
                var length = ReplicaHandoffImageCodec.CheckedLength(BinaryPrimitives.ReadInt32LittleEndian(size.Span));
                var frame = GC.AllocateUninitializedArray<byte>(length);
                await file.ReadExactlyAsync(frame, token).ConfigureAwait(false);
                if (ReplicaHandoffImageCodec.Decode(frame).Entry is not { } entry)
                    throw new InvalidDataException("A range export contains a non-entry frame.");
                checksum.Add(in entry);
                yield return entry;
            }

            if (checksum.Totals != _totals)
                throw new InvalidDataException("The captured range export changed before transmission.");
        }

        private Stream OpenCapture() => _file is { Position: 0 } file && !_metadata.IsEmpty
            ? file
            : throw new InvalidOperationException("No sealed range export.");
    }
}
