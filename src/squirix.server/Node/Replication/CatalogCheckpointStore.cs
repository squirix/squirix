using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Replication;

/// <summary>Persists the dynamic catalog slot checkpoint in its own format.</summary>
/// <remarks>The caller holds the exclusive data-directory lock and serializes writes in catalog apply order.</remarks>
[Immutable]
internal sealed class CatalogCheckpointStore
{
    internal const string LearnerName = "cluster-catalog-learner-checkpoint";
    internal const string FirstName = "cluster-catalog-checkpoint.0";
    internal const string SecondName = "cluster-catalog-checkpoint.1";
    internal const string TempName = "cluster-catalog-checkpoint" + FileExtensions.Temp;

    private const int SlotRevisionOffset = sizeof(uint) + sizeof(ushort) + 16 + sizeof(ulong);
    private const int RangeCountOffset = SlotRevisionOffset + sizeof(ulong);
    private const int MembershipRevisionOffset = RangeCountOffset + sizeof(int);
    private const int HeaderSize = MembershipRevisionOffset + sizeof(ulong);
    private const int RangeSize = sizeof(int) + sizeof(int) + 16 + sizeof(ulong);
    private const int ChecksumSize = sizeof(uint);
    private const int ReplayBatch = 64;
    private const int MaximumStateBytes = 16 * 1024 * 1024;
    private const int MaximumLength = HeaderSize + (RedisHashSlot.Count * RangeSize) + MaximumStateBytes + ChecksumSize;
    private const uint Magic = 0x43435153U;
    private const ushort Version = 3;

    private readonly string _firstPath;
    private readonly string _secondPath;
    private readonly string _tempPath;
    private readonly GroupSnapshotStore _logSnapshots;

    private readonly bool _rangeFormat;

    internal bool RangeFormat => _rangeFormat;

    internal CatalogCheckpointStore(string dataDirectory, string? checkpointName = null, bool rangeFormat = false)
    {
        _rangeFormat = rangeFormat;
        var directory = FilePathValidator.ResolveValidatedDirectoryPath(dataDirectory);
        _firstPath = PathEx.Combine(directory, checkpointName == null ? FirstName : checkpointName + ".0");
        _secondPath = PathEx.Combine(directory, checkpointName == null ? SecondName : checkpointName + ".1");
        _tempPath = PathEx.Combine(directory, checkpointName == null ? TempName : checkpointName + FileExtensions.Temp);
        _logSnapshots = new GroupSnapshotStore(directory, CatalogLogCommand.GroupId);
    }

    internal static CatalogCheckpoint Decode(ReadOnlySpan<byte> bytes) => DecodeCore(bytes, false);

    internal static CatalogCheckpoint DecodeRange(ReadOnlySpan<byte> bytes) => DecodeCore(bytes, true);

    private static CatalogCheckpoint DecodeCore(ReadOnlySpan<byte> bytes, bool rangeFormat)
    {
        if (bytes.Length is < HeaderSize + ChecksumSize or > MaximumLength)
            throw new InvalidDataException("Catalog checkpoint length is invalid.");

        if (BinaryPrimitives.ReadUInt32LittleEndian(bytes) != Magic ||
            BinaryPrimitives.ReadUInt16LittleEndian(bytes[4..]) != (rangeFormat ? RangeCatalogCodec.Version : Version))
            throw new InvalidDataException("Catalog checkpoint format is invalid or unsupported.");

        var count = BinaryPrimitives.ReadInt32LittleEndian(bytes[RangeCountOffset..]);
        if (rangeFormat ? bytes.Length > MaximumStateBytes :
            count is < 0 or > RedisHashSlot.Count || bytes.Length < HeaderSize + (count * RangeSize) + ChecksumSize)
            throw new InvalidDataException("Catalog checkpoint range count does not match the file length.");

        var checksum = BinaryPrimitives.ReadUInt32LittleEndian(bytes[^ChecksumSize..]);
        if (checksum != Crc32C.Compute(bytes[..^ChecksumSize]))
            throw new InvalidDataException("Catalog checkpoint checksum is invalid.");

        var cluster = new Guid(bytes.Slice(6, 16), true);
        var revision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[22..]);
        var slotRevision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[SlotRevisionOffset..]);
        var membershipRevision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[MembershipRevisionOffset..]);
        var slotBytes = rangeFormat ? 0 : count * RangeSize;
        var ranges = rangeFormat ? RangeCatalogCodec.Read(bytes[HeaderSize..^ChecksumSize], count, slotRevision, out slotBytes) : null;
        var slots = rangeFormat ? null : ReadSlots(bytes.Slice(HeaderSize, slotBytes), slotRevision, count);
        var (membership, groups, transfers, voting, learners) = ReadState(bytes[(HeaderSize + slotBytes)..^ChecksumSize], cluster, membershipRevision, revision, rangeFormat);

        var checkpoint = new CatalogCheckpoint(cluster, revision, slots, membership)
        {
            Ranges = ranges,
            Groups = groups,
            Transfers = transfers,
            MetadataVoting = voting,
            MetadataLearners = learners,
        };
        checkpoint.Validate();
        return checkpoint;
    }

    internal static CatalogCheckpoint DecodeSnapshot(GenesisManifest manifest, in GroupSnapshot snapshot, bool rangeFormat = false)
    {
        var checkpoint = DecodeCore(snapshot.CatalogImage.Span, rangeFormat);
        if (checkpoint.Revision != snapshot.LastIncludedIndex || checkpoint.Membership == null ||
            !CatalogVotingProjection.Matches(checkpoint.MetadataVoting, snapshot.VotingConfiguration))
            throw new InvalidDataException("The metadata catalog image does not match the Raft snapshot boundary or voter set.");

        manifest.ValidateMembers(checkpoint.Membership);
        RangeGroupAdmission.RequireAgreement(manifest, checkpoint);
        return checkpoint;
    }

    internal static byte[] Pack(CatalogCheckpoint checkpoint)
    {
        checkpoint.Validate();
        var state = EncodeState(checkpoint);
        var bytes = GC.AllocateUninitializedArray<byte>(LengthOf(checkpoint, state.Length));
        Encode(checkpoint, bytes, state);
        return bytes;
    }

    internal async Task<CatalogCheckpoint?> ReadAsync(CancellationToken cancellationToken)
    {
        var (checkpoint, _) = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        return checkpoint;
    }

    internal async Task<CatalogGroupProof?> ObserveReadyGroupAsync(Guid groupId, IFollowerLog dataLog, ulong electedTerm, CancellationToken cancellationToken)
    {
        var checkpoint = await ReadAsync(cancellationToken).ConfigureAwait(false);
        return checkpoint?.Groups?.FindPlan(groupId) is { } plan
            ? await CatalogGroupReadiness.ObserveAsync(plan, dataLog, electedTerm, cancellationToken).ConfigureAwait(false)
            : null;
    }

    internal Task<CatalogCheckpoint?> ReplayCommittedAsync(IFollowerLog log, CatalogGenesisFile genesis, CancellationToken cancellationToken) =>
        ReplayThroughAsync(log, genesis, ulong.MaxValue, cancellationToken);

    internal async Task<CatalogCheckpoint?> ReplayThroughAsync(IFollowerLog log, CatalogGenesisFile genesis, ulong through, CancellationToken cancellationToken)
    {
        if (!string.Equals(log.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            throw new InvalidDataException("Catalog recovery requires the reserved metadata group.");

        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        var (checkpoint, position) = await ReadReplayStartAsync(log, genesis, status, through == ulong.MaxValue, cancellationToken).ConfigureAwait(false);
        if (position > status.LastAppliedIndex)
            await AdvanceAppliedAsync(log, position, cancellationToken).ConfigureAwait(false);

        var target = Math.Min(through, status.CommitIndex);
        while (position < target)
        {
            // After restart, entries through the durable applied watermark may only have retained disk offsets.
            var entries = position < status.LastAppliedIndex
                ? (await log.ReadEntriesAsync(position + 1, ReplayBatch, cancellationToken).ConfigureAwait(false)).Entries
                : await log.GetCommittedEntriesAsync(position, ReplayBatch, cancellationToken).ConfigureAwait(false);
            if (entries.Count == 0)
                throw new InvalidDataException("Catalog log is missing part of its committed suffix.");

            for (var i = 0; i < entries.Count && position < target; i++)
            {
                var entry = entries[i];
                if (entry.LogIndex != position + 1)
                    throw new InvalidDataException("Catalog replay cannot cross a gap in the committed suffix.");

                checkpoint = CatalogLogApply.Apply(checkpoint, genesis, in entry, _rangeFormat);
                position = entry.LogIndex;
            }

            if (checkpoint != null)
                checkpoint = await PersistAppliedAsync(log, checkpoint with { Revision = position }, status.LastAppliedIndex, cancellationToken).ConfigureAwait(false);
        }

        return checkpoint;
    }

    internal async Task WriteAsync(CatalogCheckpoint checkpoint, CancellationToken cancellationToken)
    {
        if (_rangeFormat != (checkpoint.Ranges != null))
            throw new InvalidDataException("Incompatible catalog checkpoint format.");

        checkpoint.Validate();
        var (previous, latestPath) = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        previous?.ValidateSuccessor(checkpoint);

        var state = EncodeState(checkpoint);
        var length = LengthOf(checkpoint, state.Length);
        var bytes = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            Encode(checkpoint, bytes.AsSpan(0, length), state);
            using (var handle = await FileEx.OpenCheckpointTempAsync(_tempPath, TimeProvider.System, cancellationToken).ConfigureAwait(false))
            {
                await RandomAccess.WriteAsync(handle, bytes.AsMemory(0, length), 0, cancellationToken).ConfigureAwait(false);
                RandomAccess.FlushToDisk(handle);
            }

            cancellationToken.ThrowIfCancellationRequested();

            // Keep the newest checkpoint intact while reusing its older sibling.
            var destination = string.Equals(latestPath, _firstPath, StringComparison.Ordinal) ? _secondPath : _firstPath;
            File.Delete(destination);
            _ = FileEx.PublishFile(_tempPath, destination, TimeProvider.System);
        }
        finally
        {
            ArrayPool<byte>.Shared.ReturnCleared(bytes);
            _ = FileEx.TryDeleteFile(_tempPath);
        }
    }

    private static async Task AdvanceAppliedAsync(IFollowerLog log, ulong position, CancellationToken cancellationToken)
    {
        var applied = await log.AdvanceAppliedAsync(position, cancellationToken).ConfigureAwait(false);
        if (!applied.Success)
            throw new InvalidDataException("Catalog log refused to advance past its committed checkpoint.");
    }

    private async Task<CatalogCheckpoint?> ReadFileAsync(string path, CancellationToken cancellationToken)
    {
        try
        {
            using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, FileOptions.SequentialScan);
            var length = RandomAccess.GetLength(handle);
            if (length is < HeaderSize + ChecksumSize or > MaximumLength)
                throw new InvalidDataException("Catalog checkpoint length is invalid.");

            var size = int.CreateChecked(length);
            var bytes = ArrayPool<byte>.Shared.Rent(size);
            try
            {
                var read = await HandleEx.ReadExactAsync(handle, bytes.AsMemory(0, size), 0, cancellationToken).ConfigureAwait(false);
                return read != null
                    ? DecodeCore(bytes.AsSpan(0, size), _rangeFormat)
                    : throw new InvalidDataException("Catalog checkpoint was truncated.");
            }
            finally
            {
                ArrayPool<byte>.Shared.ReturnCleared(bytes);
            }
        }
        catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
    }

    private static int LengthOf(CatalogCheckpoint checkpoint, int stateLength) =>
        HeaderSize + ((checkpoint.Slots?.Ranges.Length ?? 0) * RangeSize) + stateLength + ChecksumSize;

    private static byte[] EncodeState(CatalogCheckpoint checkpoint)
    {
        var learners = checkpoint.MetadataLearners.IsDefaultOrEmpty ? default : checkpoint.MetadataLearners;
        var state = checkpoint.Membership is { } membership
            ? JsonSerializer.SerializeToUtf8Bytes(
                new CatalogCheckpointPayload(
                    membership.Admissions,
                    checkpoint.Groups?.Placements ?? [],
                    checkpoint.Transfers,
                    checkpoint.MetadataVoting,
                    learners),
                CatalogCheckpointJsonContext.Default.Payload)
            : [];
        if (checkpoint.Ranges is { } ranges)
            return RangeCatalogCodec.Pack(ranges, state, MaximumStateBytes - HeaderSize - ChecksumSize);

        return state.Length <= MaximumStateBytes ? state : throw new InvalidDataException("Catalog state exceeds the checkpoint limit.");
    }

    private static void Encode(CatalogCheckpoint checkpoint, Span<byte> bytes, ReadOnlySpan<byte> state)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, Magic);
        BinaryPrimitives.WriteUInt16LittleEndian(bytes[4..], checkpoint.Ranges == null ? Version : RangeCatalogCodec.Version);
        _ = checkpoint.ClusterId.TryWriteBytes(bytes[6..], true, out _);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[22..], checkpoint.Revision);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[SlotRevisionOffset..], checkpoint.Ranges?.Revision ?? checkpoint.Slots?.Revision ?? 0);
        BinaryPrimitives.WriteInt32LittleEndian(bytes[RangeCountOffset..], checkpoint.Ranges?.Routes.Length ?? checkpoint.Slots?.Ranges.Length ?? 0);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[MembershipRevisionOffset..], checkpoint.Membership?.Revision ?? 0);

        var offset = HeaderSize;
        if (checkpoint.Slots is { } slots)
        {
            foreach (var range in slots.Ranges)
            {
                BinaryPrimitives.WriteInt32LittleEndian(bytes[offset..], range.Start);
                BinaryPrimitives.WriteInt32LittleEndian(bytes[(offset + 4)..], range.End);
                _ = range.GroupId.TryWriteBytes(bytes[(offset + 8)..], true, out _);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes[(offset + 24)..], range.Epoch);
                offset += RangeSize;
            }
        }

        state.CopyTo(bytes[offset..]);
        offset += state.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(bytes[offset..], Crc32C.Compute(bytes[..offset]));
    }

    private static CatalogSlotMap? ReadSlots(ReadOnlySpan<byte> bytes, ulong revision, int count)
    {
        if (count == 0)
            return revision == 0 ? null : throw new InvalidDataException("Catalog checkpoint is missing its serving map.");

        var ranges = ImmutableArray.CreateBuilder<CatalogSlotRange>(count);
        var offset = 0;
        for (var i = 0; i < count; i++)
        {
            ranges.Add(new CatalogSlotRange(
                BinaryPrimitives.ReadInt32LittleEndian(bytes[offset..]),
                BinaryPrimitives.ReadInt32LittleEndian(bytes[(offset + 4)..]),
                new Guid(bytes.Slice(offset + 8, 16), true),
                BinaryPrimitives.ReadUInt64LittleEndian(bytes[(offset + 24)..])));
            offset += RangeSize;
        }

        return new CatalogSlotMap(revision, ranges.MoveToImmutable());
    }

    private static (CatalogMembership? Membership, CatalogGroupDirectory? Groups, ImmutableArray<CatalogTransferClaim> Transfers, CatalogMetadataVoting? MetadataVoting, ImmutableArray<CatalogLearnerAssignment> Learners) ReadState(
        ReadOnlySpan<byte> bytes, Guid cluster, ulong membershipRevision, ulong revision, bool rangeFormat)
    {
        if (bytes.IsEmpty)
            return membershipRevision == 0 ? (null, null, [], null, []) : throw new InvalidDataException("Catalog checkpoint is missing its membership.");
        if (bytes.Length > MaximumStateBytes)
            throw new InvalidDataException("Catalog state exceeds the checkpoint limit.");

        try
        {
            var payload = JsonSerializer.Deserialize(bytes, CatalogCheckpointJsonContext.Default.Payload);
            if (payload is not { Groups.IsDefault: false })
                throw new InvalidDataException("Catalog checkpoint state is missing.");

            var membership = new CatalogMembership(cluster, membershipRevision, payload.Admissions, rangeFormat);
            var groups = payload.Groups.IsEmpty ? null : new CatalogGroupDirectory(payload.Groups, membership, revision);
            return (membership, groups, payload.Transfers.IsDefault ? [] : payload.Transfers, payload.MetadataVoting, payload.MetadataLearners.IsDefault ? [] : payload.MetadataLearners);
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("Catalog checkpoint state format is invalid.", exception);
        }
    }

    private static ulong ValidateReplayStart(CatalogCheckpoint? checkpoint, CatalogGenesisFile genesis, in FollowerLogStatus status, bool restored)
    {
        if (checkpoint != null)
            RangeGroupAdmission.RequireAgreement(genesis.Manifest, checkpoint);

        if (checkpoint != null && checkpoint.ClusterId != genesis.Manifest.ClusterId)
            throw new InvalidDataException("Catalog checkpoint belongs to a different genesis.");

        var position = checkpoint?.Revision ?? 0;
        return (restored || position >= status.LastAppliedIndex) && position <= status.CommitIndex
            ? position
            : throw new InvalidDataException("Catalog checkpoint does not match the durable log boundary.");
    }

    private async Task<(CatalogCheckpoint? Checkpoint, ulong Position)> ReadReplayStartAsync(
        IFollowerLog log, CatalogGenesisFile genesis, FollowerLogStatus status, bool recover, CancellationToken cancellationToken)
    {
        var checkpoint = await ReadAsync(cancellationToken).ConfigureAwait(false);
        var before = checkpoint?.Revision ?? 0;
        var checkSnapshot = before < status.LastAppliedIndex || (recover && before < status.CommitIndex);
        var snapshotIndex = checkSnapshot ? (await log.GetRetentionAsync(cancellationToken).ConfigureAwait(false)).SnapshotIndex : 0;
        if (snapshotIndex > status.CommitIndex)
            throw new InvalidDataException("The metadata snapshot is ahead of the committed Raft boundary.");

        var restored = snapshotIndex > before;
        if (restored)
            checkpoint = await ReadSnapshotAsync(genesis.Manifest, snapshotIndex, cancellationToken).ConfigureAwait(false);

        return (checkpoint, ValidateReplayStart(checkpoint, genesis, in status, restored));
    }

    private async Task<CatalogCheckpoint> ReadSnapshotAsync(GenesisManifest manifest, ulong index, CancellationToken token)
    {
        var durable = await _logSnapshots.ReadPublishedAsync(token).ConfigureAwait(false);
        if (durable is not { CatalogImage.IsEmpty: false } snapshot || snapshot.LastIncludedIndex != index)
            throw new InvalidDataException("The metadata snapshot does not match the retained log boundary.");

        var checkpoint = DecodeSnapshot(manifest, in snapshot, _rangeFormat);
        await WriteAsync(checkpoint, token).ConfigureAwait(false);
        return checkpoint;
    }

    private async Task<CatalogCheckpoint> PersistAppliedAsync(IFollowerLog log, CatalogCheckpoint checkpoint, ulong alreadyApplied, CancellationToken cancellationToken)
    {
        await WriteAsync(checkpoint, cancellationToken).ConfigureAwait(false);
        if (checkpoint.Revision > alreadyApplied)
            await AdvanceAppliedAsync(log, checkpoint.Revision, cancellationToken).ConfigureAwait(false);

        return checkpoint;
    }

    private async Task<(CatalogCheckpoint? Checkpoint, string? Path)> ReadLatestAsync(CancellationToken cancellationToken)
    {
        var first = await ReadFileAsync(_firstPath, cancellationToken).ConfigureAwait(false);
        var second = await ReadFileAsync(_secondPath, cancellationToken).ConfigureAwait(false);
        if (second == null)
            return (first, first != null ? _firstPath : null);
        if (first == null)
            return (second, _secondPath);

        if (first.Revision > second.Revision)
        {
            second.ValidateSuccessor(first);
            return (first, _firstPath);
        }

        first.ValidateSuccessor(second);
        return (second, _secondPath);
    }
}
