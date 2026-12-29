using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Replication;

/// <summary>Persists the dynamic catalog checkpoint in its own format.</summary>
/// <remarks>The caller holds the exclusive data-directory lock and serializes writes in catalog apply order.</remarks>
[Immutable]
internal sealed class CatalogCheckpointStore
{
    internal const string FirstName = "cluster-catalog-checkpoint.0";
    internal const string LearnerName = "cluster-catalog-learner-checkpoint";
    internal const string SecondName = "cluster-catalog-checkpoint.1";
    internal const string TempName = "cluster-catalog-checkpoint" + FileExtensions.Temp;
    private const int ChecksumSize = sizeof(uint);
    private const int HeaderSize = MembershipRevisionOffset + sizeof(ulong);
    private const uint Magic = 0x43435153U;
    private const int MaximumLength = HeaderSize + MaximumStateBytes + ChecksumSize;
    private const int MaximumStateBytes = 16 * 1024 * 1024;
    private const int MembershipRevisionOffset = RangeCountOffset + sizeof(int);
    private const int RangeCountOffset = RangeRevisionOffset + sizeof(ulong);

    private const int RangeRevisionOffset = sizeof(uint) + sizeof(ushort) + 16 + sizeof(ulong);
    private const ushort Version = 3;

    private readonly string _firstPath;
    private readonly GroupSnapshotStore _logSnapshots;
    private readonly string _secondPath;
    private readonly string _tempPath;

    internal CatalogCheckpointStore(string dataDirectory, string? checkpointName = null, bool rangeFormat = false)
    {
        RangeFormat = rangeFormat;
        var directory = FilePathValidator.ResolveValidatedDirectoryPath(dataDirectory);
        _firstPath = PathEx.Combine(directory, checkpointName == null ? FirstName : checkpointName + ".0");
        _secondPath = PathEx.Combine(directory, checkpointName == null ? SecondName : checkpointName + ".1");
        _tempPath = PathEx.Combine(directory, checkpointName == null ? TempName : checkpointName + FileExtensions.Temp);
        _logSnapshots = new GroupSnapshotStore(directory, CatalogLogCommand.GroupId);
    }

    internal bool RangeFormat { get; }

    internal static CatalogCheckpoint Decode(ReadOnlySpan<byte> bytes) => DecodeCore(bytes, false);

    internal static CatalogCheckpoint DecodeRange(ReadOnlySpan<byte> bytes) => DecodeCore(bytes, true);

    internal static bool HasManualCapacity(CatalogCheckpoint checkpoint)
    {
        // Reserve both the retained decision and the queued action, including escaped node identifiers.
        var metadata = checkpoint.Ranges!.Metadata;
        var reserve = (metadata.PendingEvaluation == null ? 0 : 8192) + (metadata.Placement.Pending?.Manual == null ? 0 : 4096);
        try
        {
            return CheckpointWriter.EncodeState(checkpoint).Length <= MaximumStateBytes - HeaderSize - ChecksumSize - reserve;
        }
        catch (InvalidDataException)
        {
            return false;
        }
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
        var state = CheckpointWriter.EncodeState(checkpoint);
        var bytes = GC.AllocateUninitializedArray<byte>(CheckpointWriter.LengthOf(state.Length));
        CheckpointWriter.Encode(checkpoint, bytes, state);
        return bytes;
    }

    internal static void ValidateDeferred(CatalogCheckpoint checkpoint)
    {
        // A state that cannot fit in a future snapshot must never become visible, even between checkpoints.
        checkpoint.Validate();
        _ = CheckpointWriter.EncodeState(checkpoint);
    }

    internal async Task<CatalogGroupProof?> ObserveReadyGroupAsync(Guid groupId, IFollowerLog dataLog, ulong electedTerm, CancellationToken cancellationToken)
    {
        var checkpoint = await ReadAsync(cancellationToken).ConfigureAwait(false);
        return checkpoint?.Groups?.FindPlan(groupId) is { } plan
            ? await CatalogGroupReadiness.ObserveAsync(plan, dataLog, electedTerm, cancellationToken).ConfigureAwait(false)
            : null;
    }

    internal async Task<CatalogCheckpoint?> ReadAsync(CancellationToken cancellationToken)
    {
        var (checkpoint, _) = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        return checkpoint;
    }

    internal Task<CatalogCheckpoint?> ReplayCommittedAsync(IFollowerLog log, CatalogGenesisFile genesis, CancellationToken cancellationToken) =>
        ReplayThroughAsync(log, genesis, ulong.MaxValue, cancellationToken);

    internal async Task<CatalogCheckpoint?> ReplayThroughAsync(IFollowerLog log, CatalogGenesisFile genesis, ulong through, CancellationToken cancellationToken)
    {
        if (!string.Equals(log.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            throw new InvalidDataException("Catalog recovery requires the reserved metadata group.");

        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        var recovering = through == ulong.MaxValue;
        var latest = await ReadReplayStartAsync(log, genesis, status, recovering, cancellationToken).ConfigureAwait(false);
        var checkpoint = latest.Checkpoint;
        var position = checkpoint?.Revision ?? 0;
        if (position > status.LastAppliedIndex)
            await AdvanceAppliedAsync(log, position, true, cancellationToken).ConfigureAwait(false);

        var target = Math.Min(through, status.CommitIndex);
        while (position < target)
        {
            var entries = await CatalogLogReplay.ReadReplayBatchAsync(log, position, status.LastAppliedIndex, cancellationToken).ConfigureAwait(false);

            for (var i = 0; i < entries.Count && position < target; i++)
            {
                var entry = entries[i];
                if (entry.LogIndex != position + 1)
                    throw new InvalidDataException("Catalog replay cannot cross a gap in the committed suffix.");

                checkpoint = CatalogLogApply.Apply(checkpoint, genesis, in entry, RangeFormat);
                position = entry.LogIndex;
            }

            if (checkpoint == null)
                continue;

            checkpoint = checkpoint with { Revision = position };
            latest = await PublishAsync(checkpoint, latest, cancellationToken).ConfigureAwait(false);
            if (position > status.LastAppliedIndex)
                await AdvanceAppliedAsync(log, position, recovering, cancellationToken).ConfigureAwait(false);
        }

        return checkpoint;
    }

    internal async Task WriteAsync(CatalogCheckpoint checkpoint, CancellationToken cancellationToken)
    {
        var latest = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        _ = await PublishAsync(checkpoint, latest, cancellationToken).ConfigureAwait(false);
    }

    private static async Task AdvanceAppliedAsync(IFollowerLog log, ulong position, bool recovering, CancellationToken cancellationToken)
    {
        // Live apply has just published this exact revision. Recovery also repairs the separate Raft marker.
        var accepted = !recovering && log is FollowerLog local
            ? await local.AcceptDurableProjectionAsync(position, cancellationToken).ConfigureAwait(false)
            : (await log.AdvanceAppliedAsync(position, cancellationToken).ConfigureAwait(false)).Success;
        if (!accepted)
            throw new InvalidDataException("Catalog log refused to advance past its committed checkpoint.");
    }

    private static CatalogCheckpoint DecodeCore(ReadOnlySpan<byte> bytes, bool rangeFormat)
    {
        if (bytes.Length is < HeaderSize + ChecksumSize or > MaximumLength)
            throw new InvalidDataException("Catalog checkpoint length is invalid.");

        if (BinaryPrimitives.ReadUInt32LittleEndian(bytes) != Magic || BinaryPrimitives.ReadUInt16LittleEndian(bytes[4..]) != (rangeFormat ? RangeCatalogCodec.Version : Version))
            throw new InvalidDataException("Catalog checkpoint format is invalid or unsupported.");

        var count = BinaryPrimitives.ReadInt32LittleEndian(bytes[RangeCountOffset..]);
        if (rangeFormat ? bytes.Length > MaximumStateBytes : count != 0)
            throw new InvalidDataException("Catalog checkpoint range count does not match the file length.");

        var checksum = BinaryPrimitives.ReadUInt32LittleEndian(bytes[^ChecksumSize..]);
        if (checksum != Crc32C.Compute(bytes[..^ChecksumSize]))
            throw new InvalidDataException("Catalog checkpoint checksum is invalid.");

        var cluster = new Guid(bytes.Slice(6, 16), true);
        var revision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[22..]);
        var rangeRevision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[RangeRevisionOffset..]);
        var membershipRevision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[MembershipRevisionOffset..]);
        if (!rangeFormat && rangeRevision != 0)
            throw new InvalidDataException("A metadata checkpoint cannot contain a routing revision.");

        var rangeBytes = 0;
        var ranges = rangeFormat ? RangeCatalogCodec.Read(bytes[HeaderSize..^ChecksumSize], count, rangeRevision, out rangeBytes) : null;
        var (membership, groups, voting, learners) = ReadState(bytes[(HeaderSize + rangeBytes)..^ChecksumSize], cluster, membershipRevision, revision, rangeFormat);

        var checkpoint = new CatalogCheckpoint(cluster, revision, membership)
        {
            Ranges = ranges,
            Groups = groups,
            MetadataVoting = voting,
            MetadataLearners = learners,
        };
        checkpoint.Validate();
        return checkpoint;
    }

    private static (CatalogMembership? Membership, CatalogGroupDirectory? Groups, CatalogMetadataVoting? MetadataVoting, ImmutableArray<CatalogLearnerAssignment> Learners)
        ReadState(ReadOnlySpan<byte> bytes, Guid cluster, ulong membershipRevision, ulong revision, bool rangeFormat)
    {
        if (bytes.IsEmpty)
            return membershipRevision == 0 ? (null, null, null, []) : throw new InvalidDataException("Catalog checkpoint is missing its membership.");
        if (bytes.Length > MaximumStateBytes)
            throw new InvalidDataException("Catalog state exceeds the checkpoint limit.");

        try
        {
            var payload = JsonSerializer.Deserialize(bytes, CatalogCheckpointJsonContext.Default.Payload);
            if (payload is not { Groups.IsDefault: false })
                throw new InvalidDataException("Catalog checkpoint state is missing.");

            var membership = new CatalogMembership(cluster, membershipRevision, payload.Admissions, rangeFormat, payload.Retirements);
            var groups = payload.Groups.IsEmpty ? null : new CatalogGroupDirectory(payload.Groups, membership, revision);
            return (membership, groups, payload.MetadataVoting, payload.MetadataLearners.IsDefault ? [] : payload.MetadataLearners);
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("Catalog checkpoint state format is invalid.", exception);
        }
    }

    private static void ValidateReplayStart(CatalogCheckpoint? checkpoint, CatalogGenesisFile genesis, in FollowerLogStatus status, bool restored)
    {
        if (checkpoint != null)
            RangeGroupAdmission.RequireAgreement(genesis.Manifest, checkpoint);

        if (checkpoint != null && checkpoint.ClusterId != genesis.Manifest.ClusterId)
            throw new InvalidDataException("Catalog checkpoint belongs to a different genesis.");

        var position = checkpoint?.Revision ?? 0;
        if ((!restored && position < status.LastAppliedIndex) || position > status.CommitIndex)
            throw new InvalidDataException("Catalog checkpoint does not match the durable log boundary.");
    }

    private async Task<(CatalogCheckpoint Checkpoint, string Path)> PublishAsync(
        CatalogCheckpoint checkpoint,
        (CatalogCheckpoint? Checkpoint, string? Path) latest,
        CancellationToken cancellationToken)
    {
        if (RangeFormat != (checkpoint.Ranges != null))
            throw new InvalidDataException("Incompatible catalog checkpoint format.");

        checkpoint.Validate();

        // Catalog application is serialized. The validated slot is reused only within the current replay.
        latest.Checkpoint?.ValidateSuccessor(checkpoint);

        var state = CheckpointWriter.EncodeState(checkpoint);
        var length = CheckpointWriter.LengthOf(state.Length);
        var bytes = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            CheckpointWriter.Encode(checkpoint, bytes.AsSpan(0, length), state);
            using (var handle = await FileEx.OpenCheckpointTempAsync(_tempPath, TimeProvider.System, cancellationToken).ConfigureAwait(false))
            {
                await RandomAccess.WriteAsync(handle, bytes.AsMemory(0, length), 0, cancellationToken).ConfigureAwait(false);
                RandomAccess.FlushToDisk(handle);
            }

            cancellationToken.ThrowIfCancellationRequested();

            // Keep the newest checkpoint intact while reusing its older sibling.
            var destination = string.Equals(latest.Path, _firstPath, StringComparison.Ordinal) ? _secondPath : _firstPath;
            File.Delete(destination);
            _ = FileEx.PublishFile(_tempPath, destination, TimeProvider.System);
            return (checkpoint, destination);
        }
        finally
        {
            ArrayPool<byte>.Shared.ReturnCleared(bytes);
            _ = FileEx.TryDeleteFile(_tempPath);
        }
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
                return read != null ? DecodeCore(bytes.AsSpan(0, size), RangeFormat) : throw new InvalidDataException("Catalog checkpoint was truncated.");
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

    private async Task<(CatalogCheckpoint? Checkpoint, string? Path)> ReadReplayStartAsync(
        IFollowerLog log,
        CatalogGenesisFile genesis,
        FollowerLogStatus status,
        bool recover,
        CancellationToken cancellationToken)
    {
        var latest = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        var before = latest.Checkpoint?.Revision ?? 0;
        var checkSnapshot = before < status.LastAppliedIndex || (recover && before < status.CommitIndex);
        var snapshotIndex = checkSnapshot ? (await log.GetRetentionAsync(cancellationToken).ConfigureAwait(false)).SnapshotIndex : 0;
        if (snapshotIndex > status.CommitIndex)
            throw new InvalidDataException("The metadata snapshot is ahead of the committed Raft boundary.");

        var restored = snapshotIndex > before;
        if (restored)
        {
            var checkpoint = await ReadSnapshotAsync(genesis.Manifest, snapshotIndex, cancellationToken).ConfigureAwait(false);
            latest = await PublishAsync(checkpoint, latest, cancellationToken).ConfigureAwait(false);
        }
        else if (latest.Checkpoint is { } basis && before < status.LastAppliedIndex && status.LastAppliedIndex <= status.CommitIndex)
        {
            RangeGroupAdmission.RequireAgreement(genesis.Manifest, basis);
            var rebuilt = await CatalogLogReplay.RestoreAppliedAsync(log, genesis, basis, status.LastAppliedIndex, cancellationToken).ConfigureAwait(false);
            latest = await PublishAsync(rebuilt, latest, cancellationToken).ConfigureAwait(false);
        }

        ValidateReplayStart(latest.Checkpoint, genesis, in status, restored);
        return latest;
    }

    private async Task<CatalogCheckpoint> ReadSnapshotAsync(GenesisManifest manifest, ulong index, CancellationToken token)
    {
        var durable = await _logSnapshots.ReadPublishedAsync(token).ConfigureAwait(false);
        return durable is { CatalogImage.IsEmpty: false } snapshot && snapshot.LastIncludedIndex == index
            ? DecodeSnapshot(manifest, in snapshot, RangeFormat)
            : throw new InvalidDataException("The metadata snapshot does not match the retained log boundary.");
    }

    private static class CheckpointWriter
    {
        internal static void Encode(CatalogCheckpoint checkpoint, Span<byte> bytes, ReadOnlySpan<byte> state)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(bytes, Magic);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes[4..], checkpoint.Ranges == null ? Version : RangeCatalogCodec.Version);
            _ = checkpoint.ClusterId.TryWriteBytes(bytes[6..], true, out _);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes[22..], checkpoint.Revision);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes[RangeRevisionOffset..], checkpoint.Ranges?.Revision ?? 0);
            BinaryPrimitives.WriteInt32LittleEndian(bytes[RangeCountOffset..], checkpoint.Ranges?.Routes.Length ?? 0);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes[MembershipRevisionOffset..], checkpoint.Membership?.Revision ?? 0);

            var offset = HeaderSize;
            state.CopyTo(bytes[offset..]);
            offset += state.Length;
            BinaryPrimitives.WriteUInt32LittleEndian(bytes[offset..], Crc32C.Compute(bytes[..offset]));
        }

        internal static byte[] EncodeState(CatalogCheckpoint checkpoint)
        {
            var learners = checkpoint.MetadataLearners.IsDefaultOrEmpty ? default : checkpoint.MetadataLearners;
            var retired = checkpoint.Membership?.Retirements ?? default;
            if (retired.IsDefaultOrEmpty)
                retired = default;
            var state = checkpoint.Membership is { } membership
                ? JsonSerializer.SerializeToUtf8Bytes(
                    new CatalogCheckpointPayload(
                        membership.Admissions,
                        checkpoint.Groups?.Placements ?? [],
                        checkpoint.MetadataVoting,
                        learners,
                        retired),
                    CatalogCheckpointJsonContext.Default.Payload)
                : [];
            return checkpoint.Ranges switch
            {
                { } ranges => RangeCatalogCodec.Pack(ranges, state, MaximumStateBytes - HeaderSize - ChecksumSize),
                null when state.Length <= MaximumStateBytes => state,
                null => throw new InvalidDataException("Catalog state exceeds the checkpoint limit."),
            };
        }

        internal static int LengthOf(int stateLength) => HeaderSize + stateLength + ChecksumSize;
    }
}
