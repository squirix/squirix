using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Replication;

/// <summary>Durable on-disk management of one replica group's installable snapshot.</summary>
/// <remarks>
/// Snapshots are immutable files selected by the two slots of the pointer file. Local compaction keeps
/// the preceding generation and its WAL. Installation mirrors the incoming snapshot at its new boundary.
/// </remarks>
[Immutable]
internal sealed class GroupSnapshotStore : IFollowerLogSnapshotStore
{
    internal const int DefaultMaxSnapshotBytes = 64 * 1024 * 1024;

    /// <summary>The encoded size of an outcome with an empty identity, fingerprint and result: the smallest a snapshot carries.</summary>
    internal const int MinOutcomeEncodedLength = GroupSnapshotCodec.MinOutcomeEncodedByteCount;

    /// <summary>The format version of the published snapshot image.</summary>
    internal const byte PublishedVersion = GroupSnapshotCodec.SnapshotVersion;

    private readonly GroupSnapshotCheckpointStore _checkpoints;

    private readonly string _groupId;
    private readonly string _legacyPath;
    private readonly int _maxSnapshotBytes;
    private readonly string _slot0Path;
    private readonly string _slot1Path;

    internal GroupSnapshotStore(string persistenceRoot, string groupId, int maxSnapshotBytes = DefaultMaxSnapshotBytes, IFollowerLogFaultHooks? faults = null, Guid? rangeCluster = null)
    {
        if (maxSnapshotBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxSnapshotBytes), "Maximum snapshot size must be positive.");

        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        _groupId = groupId;
        _slot0Path = GroupStoragePaths.GetSnapshotSlotPath(persistenceRoot, groupId, 0);
        _slot1Path = GroupStoragePaths.GetSnapshotSlotPath(persistenceRoot, groupId, 1);
        _legacyPath = GroupStoragePaths.GetLegacySnapshotPath(persistenceRoot, groupId);
        _maxSnapshotBytes = maxSnapshotBytes;
        _checkpoints = new GroupSnapshotCheckpointStore(GroupStoragePaths.GetGroupDirectory(persistenceRoot, groupId), groupId, maxSnapshotBytes, faults, rangeCluster);
    }

    /// <inheritdoc />
    bool IFollowerLogSnapshotStore.SnapshotExists => SnapshotExists;

    /// <inheritdoc />
    string IFollowerLogSnapshotStore.SnapshotPath => _checkpoints.PointerPath;

    /// <summary>Gets a value indicating whether a published snapshot currently exists.</summary>
    /// <remarks>True when the pointer file or an unsupported file from an earlier build exists.</remarks>
    internal bool SnapshotExists => File.Exists(_checkpoints.PointerPath) || HasOldFormat();

    /// <inheritdoc />
    bool IFollowerLogSnapshotStore.Fits(GroupSnapshot snapshot) => Fits(in snapshot);

    Task<GroupSnapshotCheckpointStore.PreparedSnapshot?> IFollowerLogSnapshotStore.PrepareAsync(GroupSnapshot snapshot, ulong previousIndex, CancellationToken cancellationToken)
    {
        if (HasOldFormat())
            throw new InvalidDataException("The previous replica snapshot format is unsupported; the files were left unchanged.");

        var stable = ValidateForPublish(in snapshot);
        return _checkpoints.PrepareAsync(stable, previousIndex, cancellationToken);
    }

    /// <inheritdoc />
    Task IFollowerLogSnapshotStore.PublishAsync(GroupSnapshot snapshot, CancellationToken cancellationToken) => PublishAsync(snapshot, cancellationToken);

    Task<GroupSnapshot?> IFollowerLogSnapshotStore.PublishVerifiedAsync(GroupSnapshot snapshot, CancellationToken cancellationToken, ulong? previousIndex) =>
        PublishCoreAsync(snapshot, true, cancellationToken, previousIndex);

    /// <inheritdoc />
    Task<GroupSnapshot?> IFollowerLogSnapshotStore.ReadPublishedAsync(CancellationToken cancellationToken) => ReadPublishedAsync(cancellationToken);

    bool IFollowerLogSnapshotStore.TryPublishPrepared(GroupSnapshotCheckpointStore.PreparedSnapshot prepared) => _checkpoints.TryPublishPrepared(prepared);

    /// <summary>Returns the canonical contents of a verified snapshot when all string fields are ASCII.</summary>
    /// <param name="snapshot">The snapshot with a privately owned outcomes array.</param>
    /// <returns>The canonical contents, or null when decoding the verified file is required.</returns>
    internal static GroupSnapshot? CanonicalizeVerifiedSnapshot(in GroupSnapshot snapshot)
    {
        if (!Ascii.IsValid(snapshot.GroupId) || snapshot.CommittedOutcomes is not GroupIdempotencyRecord[] records)
            return null;
        for (var i = 0; i < records.Length; i++)
        {
            var record = records[i];
            if (!Ascii.IsValid(record.OperationScope) || !Ascii.IsValid(record.OperationId))
                return null;

            records[i] = record with
            {
                CreatedUtc = GroupSnapshotEncoder.CanonicalUtc(record.CreatedUtc),
                ResolvedUtc = GroupSnapshotEncoder.CanonicalUtc(record.ResolvedUtc.GetValueOrDefault()),
            };
        }

        return snapshot with { CapturedUtc = GroupSnapshotEncoder.CanonicalUtc(snapshot.CapturedUtc) };
    }

    /// <summary>Computes the byte length of the published file image of a snapshot.</summary>
    /// <param name="snapshot">The snapshot whose committed outcomes are already materialized.</param>
    /// <param name="maxSnapshotBytes">The maximum accepted snapshot file size in bytes.</param>
    /// <returns>The header, payload, and checksum length in bytes.</returns>
    /// <exception cref="GroupSnapshotTooLargeException">Thrown when the file image exceeds <paramref name="maxSnapshotBytes" />.</exception>
    internal static int ComputePublishedLength(in GroupSnapshot snapshot, int maxSnapshotBytes)
    {
        var payloadLength = GroupSnapshotCodec.ComputeSnapshotEncodedLength(in snapshot);
        long fileLength = GroupSnapshotCodec.SnapshotHeaderByteCount;
        fileLength += payloadLength;
        fileLength += GroupSnapshotCodec.Crc32ByteCount;
        return fileLength > maxSnapshotBytes
            ? throw new GroupSnapshotTooLargeException($"Replica group snapshot exceeds the maximum configured size of {maxSnapshotBytes} bytes.")
            : int.CreateChecked(fileLength);
    }

    /// <summary>Encodes the published file image of a snapshot (header, payload, checksum) without touching the file system.</summary>
    /// <param name="destination">The destination of exactly <see cref="ComputePublishedLength" /> bytes.</param>
    /// <param name="snapshot">The snapshot whose committed outcomes are already materialized.</param>
    internal static void EncodePublished(Span<byte> destination, in GroupSnapshot snapshot)
    {
        const int headerLen = GroupSnapshotCodec.SnapshotHeaderByteCount;
        var payloadLength = destination.Length - headerLen - GroupSnapshotCodec.Crc32ByteCount;
        var version = GroupSnapshotCodec.VersionFor(in snapshot);
        GroupSnapshotEncoder.WriteSnapshotFileHeader(destination[..headerLen], payloadLength, version);
        GroupSnapshotEncoder.EncodeSnapshot(destination.Slice(headerLen, payloadLength), in snapshot, version);
        var crc = Crc32C.Compute(destination.Slice(headerLen, payloadLength));
        BinaryPrimitives.WriteUInt32LittleEndian(destination[(headerLen + payloadLength)..], crc);
    }

    /// <summary>Computes how many bytes a committed outcome of the given shape takes in a snapshot payload.</summary>
    /// <param name="scope">The operation scope.</param>
    /// <param name="operationId">The operation identifier.</param>
    /// <param name="fingerprintLength">The length of the operation fingerprint in bytes.</param>
    /// <param name="payloadLength">The length of the outcome payload in bytes.</param>
    /// <param name="routingKeyLength">The length of the associated routing key, zero when absent.</param>
    /// <returns>The encoded length of the outcome, the same on every node for the same record contents.</returns>
    /// <remarks>Unlike the encoder it does not refuse an identity too long to encode, so a caller that only accounts for the size never throws.</remarks>
    internal static long OutcomeEncodedLength(string scope, string operationId, int fingerprintLength, int payloadLength, int routingKeyLength = 0) => GroupSnapshotCodec.ComputeOutcomeEncodedLength(
        Encoding.UTF8.GetByteCount(scope),
        Encoding.UTF8.GetByteCount(operationId),
        fingerprintLength,
        payloadLength) + GroupSnapshotRoutingKeys.Charge(routingKeyLength);

    /// <summary>Decodes complete snapshot file bytes without touching the published file.</summary>
    /// <param name="fileBytes">The entire snapshot file bytes.</param>
    /// <param name="maxSnapshotBytes">The maximum accepted snapshot file size in bytes.</param>
    /// <param name="snapshot">The decoded snapshot when the file is valid.</param>
    /// <returns><see langword="true" /> when the file is structurally valid, sized, and CRC-valid.</returns>
    internal static bool TryDecodePublished(ReadOnlySpan<byte> fileBytes, int maxSnapshotBytes, out GroupSnapshot snapshot) =>
        GroupSnapshotCodec.TryValidateAndDecode(fileBytes, maxSnapshotBytes, out snapshot, out _, out _);

    /// <summary>Decodes complete snapshot file bytes without touching the published file, also reporting the format version found.</summary>
    /// <param name="fileBytes">The entire snapshot file bytes.</param>
    /// <param name="maxSnapshotBytes">The maximum accepted snapshot file size in bytes.</param>
    /// <param name="snapshot">The decoded snapshot when the file is valid.</param>
    /// <param name="observedVersion">The format version of a framed image with a valid payload checksum, or zero otherwise.</param>
    /// <param name="materialize">Whether to copy the topology fingerprint and committed outcomes.</param>
    /// <returns><see langword="true" /> when the file is structurally valid, sized, and CRC-valid.</returns>
    internal static bool TryDecodePublished(ReadOnlySpan<byte> fileBytes, int maxSnapshotBytes, out GroupSnapshot snapshot, out byte observedVersion, bool materialize = true) =>
        GroupSnapshotCodec.TryValidateAndDecode(fileBytes, maxSnapshotBytes, out snapshot, out observedVersion, out _, materialize);

    internal static bool TryDecodeRange(ReadOnlySpan<byte> bytes, int maximum, Guid cluster, out GroupSnapshot snapshot, out byte version) =>
        GroupSnapshotCodec.TryValidateAndDecode(bytes, maximum, out snapshot, out version, out _, true, cluster);

    /// <summary>Decodes a published image and reports the exact validation failure without changing storage.</summary>
    /// <param name="fileBytes">Complete published image.</param>
    /// <param name="maxSnapshotBytes">Largest accepted image length.</param>
    /// <param name="snapshot">The decoded snapshot on success.</param>
    /// <param name="observedVersion">The observed format version when the image framing and payload checksum are valid.</param>
    /// <param name="failure">The validation failure, or <see langword="null" /> on success.</param>
    /// <returns>Whether the image is valid.</returns>
    internal static bool TryDecodePublished(ReadOnlySpan<byte> fileBytes, int maxSnapshotBytes, out GroupSnapshot snapshot, out byte observedVersion, out string? failure) =>
        GroupSnapshotCodec.TryValidateAndDecode(fileBytes, maxSnapshotBytes, out snapshot, out observedVersion, out failure);

    /// <summary>Durably publishes a transferred snapshot in two independent generations.</summary>
    /// <param name="snapshot">The snapshot to persist.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the snapshot is durably published.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the snapshot committed outcomes are null.</exception>
    /// <exception cref="InvalidOperationException">Thrown when the snapshot violates its boundary invariants.</exception>
    /// <exception cref="GroupSnapshotTooLargeException">Thrown before anything is written when the snapshot exceeds the configured maximum size.</exception>
    /// <exception cref="InvalidDataException">Thrown when the existing slots are refused, so the unreadable snapshot is not overwritten.</exception>
    /// <remarks>Cancellation cannot interrupt the mirror once the first generation pointer has been flushed.</remarks>
    internal async Task PublishAsync(GroupSnapshot snapshot, CancellationToken cancellationToken) =>
        _ = await PublishCoreAsync(snapshot, false, cancellationToken).ConfigureAwait(false);

    /// <summary>Reads and validates the published snapshot, if any.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The validated snapshot, or <see langword="null" /> when no snapshot is published.</returns>
    /// <exception cref="InvalidDataException">Thrown when the published snapshot fails structural or CRC validation, or was written by an earlier build.</exception>
    /// <remarks>The owning log serializes reads with publication and generation cleanup.</remarks>
    internal Task<GroupSnapshot?> ReadPublishedAsync(CancellationToken cancellationToken)
    {
        return HasOldFormat()
            ? Task.FromException<GroupSnapshot?>(new InvalidDataException("The previous replica snapshot format is unsupported; the files were left unchanged."))
            : _checkpoints.ReadAsync(cancellationToken);
    }

    /// <summary>Materializes the committed outcomes into a private copy validated against the snapshot boundary.</summary>
    /// <param name="snapshot">The snapshot whose committed outcomes are materialized.</param>
    /// <returns>The validated per-record copy safe to encode twice.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the snapshot committed outcomes are null.</exception>
    /// <exception cref="InvalidOperationException">Thrown when an outcome is unresolved, resolved after capture, or its log index exceeds the boundary.</exception>
    private static GroupIdempotencyRecord[] MaterializeValidatedOutcomes(in GroupSnapshot snapshot)
    {
        const string message = "Snapshot committed outcomes must not be null.";
        var outcomes = snapshot.CommittedOutcomes ?? ThrowHelper.Throw<IReadOnlyList<GroupIdempotencyRecord>>(new ArgumentNullException(nameof(snapshot), message));

        var records = new GroupIdempotencyRecord[outcomes.Count];
        for (var i = 0; i < records.Length; i++)
        {
            var record = outcomes[i];
            if (record.ResolvedUtc == null)
                throw new InvalidOperationException($"Replica group snapshot outcome at log index {record.LogIndex} is unresolved.");

            if (record.LogIndex > snapshot.LastIncludedIndex)
                throw new InvalidOperationException($"Replica group snapshot outcome log index {record.LogIndex} exceeds the last included index {snapshot.LastIncludedIndex}.");

            if (record.ResolvedUtc > snapshot.CapturedUtc)
                throw new InvalidOperationException("Replica group snapshot carries an outcome resolved after its capture time.");

            records[i] = record;
        }

        return records;
    }

    private bool Fits(in GroupSnapshot snapshot)
    {
        long fileLength = GroupSnapshotCodec.SnapshotHeaderByteCount;
        fileLength += GroupSnapshotCodec.ComputeSnapshotEncodedLength(in snapshot);
        fileLength += GroupSnapshotCodec.Crc32ByteCount;
        return fileLength <= _maxSnapshotBytes;
    }

    private bool HasOldFormat() => File.Exists(_slot0Path) || File.Exists(_slot1Path) || File.Exists(_legacyPath);

    private async Task<GroupSnapshot?> PublishCoreAsync(GroupSnapshot snapshot, bool verify, CancellationToken cancellationToken, ulong? previousIndex = null)
    {
        if (HasOldFormat())
            throw new InvalidDataException("The previous replica snapshot format is unsupported; the files were left unchanged.");

        var stableSnapshot = ValidateForPublish(in snapshot);
        _ = ComputePublishedLength(in stableSnapshot, _maxSnapshotBytes);
        stableSnapshot = await _checkpoints.PublishAsync(stableSnapshot, !verify, previousIndex, cancellationToken).ConfigureAwait(false);
        return verify ? CanonicalizeVerifiedSnapshot(in stableSnapshot) : null;
    }

    /// <summary>Validates the snapshot boundary invariants and materializes a stable outcome list for encoding.</summary>
    /// <param name="snapshot">The snapshot to validate.</param>
    /// <returns>A snapshot whose committed outcomes are a private copy safe to encode twice.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the snapshot committed outcomes are null.</exception>
    /// <exception cref="InvalidOperationException">Thrown when the snapshot violates its boundary invariants.</exception>
    private GroupSnapshot ValidateForPublish(in GroupSnapshot snapshot)
    {
        ValidatePublishBoundaryInvariants(in snapshot);

        // CommittedOutcomes is an IReadOnlyList a caller may keep mutating. Materialize it once so the sizing
        // pass and the encoding pass observe identical elements; otherwise a list that changes between the two
        // passes either writes past the sized span or publishes a payload length larger than the encoded bytes.
        return snapshot with
        {
            CommittedOutcomes = MaterializeValidatedOutcomes(in snapshot),
            RangeImage = snapshot.RangeImage.IsEmpty ? default : snapshot.RangeImage.ToArray(),
        };
    }

    /// <summary>Rejects at write time every invariant the on-disk decoder and recovery refuse downstream.</summary>
    /// <param name="snapshot">The snapshot about to be published.</param>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the commit index is below the included index, the included term is zero for a non-empty snapshot,
    /// or the snapshot belongs to another group.
    /// </exception>
    private void ValidatePublishBoundaryInvariants(in GroupSnapshot snapshot)
    {
        // The on-disk decoder rejects a payload whose commit index falls below its included index or whose
        // outcome log index exceeds the boundary. Reject the same invariants here, at write time, so a file that
        // this store will later classify as corrupt is never published in the first place.
        if (snapshot.CommitIndex < snapshot.LastIncludedIndex)
            throw new InvalidOperationException($"Replica group snapshot commit index {snapshot.CommitIndex} is below the last included index {snapshot.LastIncludedIndex}.");

        // Recovery refuses a non-empty snapshot whose included term is zero: term zero cannot be distinguished
        // from an unset sentinel and would render the group unrecoverable. Mirror that refusal at write time.
        if (snapshot.LastIncludedIndex != 0 && snapshot.LastIncludedTerm == 0)
            throw new InvalidOperationException($"Replica group snapshot at included index {snapshot.LastIncludedIndex} has a zero included term.");

        // ReadPublishedAsync refuses a snapshot whose group id differs from this store's group. Reject the
        // mismatch before a publish overwrites the previously published, readable snapshot.
        if (!string.Equals(snapshot.GroupId, _groupId, StringComparison.Ordinal))
            throw new InvalidOperationException($"Replica group snapshot belongs to group '{snapshot.GroupId}' but this store owns group '{_groupId}'.");
    }

    /// <summary>Wire-value mapping for <see cref="GroupRecordKind" /> in snapshot payloads; the single source of truth for both directions.</summary>
    private static class GroupRecordKindCodec
    {
        /// <summary>Encodes a record kind into its wire value, throwing on unsupported kinds.</summary>
        /// <param name="kind">The record kind to encode.</param>
        /// <returns>The stable wire value of the kind.</returns>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="kind" /> is not a named record kind.</exception>
        internal static int ToWire(GroupRecordKind kind) => kind switch
        {
            GroupRecordKind.UserMutation => 1,
            GroupRecordKind.Expiration => 2,
            GroupRecordKind.Metadata => 3,
            GroupRecordKind.LeaderTerm => 4,
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unsupported record kind."),
        };

        /// <summary>Decodes a wire value into a record kind.</summary>
        /// <param name="value">The wire value read from a snapshot payload.</param>
        /// <param name="kind">The decoded record kind when the value is known.</param>
        /// <returns><see langword="true" /> when the wire value is known; otherwise <see langword="false" />.</returns>
        internal static bool TryFromWire(int value, out GroupRecordKind kind)
        {
            switch (value)
            {
                case 1:
                    kind = GroupRecordKind.UserMutation;
                    return true;
                case 2:
                    kind = GroupRecordKind.Expiration;
                    return true;
                case 3:
                    kind = GroupRecordKind.Metadata;
                    return true;
                case 4:
                    kind = GroupRecordKind.LeaderTerm;
                    return true;
                default:
                    kind = default;
                    return false;
            }
        }
    }

    /// <summary>Binary framing constants and length/validation orchestration for replica-group snapshot files.</summary>
    private static class GroupSnapshotCodec
    {
        /// <summary>CRC32C checksum byte count appended after the snapshot payload.</summary>
        internal const int Crc32ByteCount = 4;

        /// <summary>Length-prefix byte count for the topology-fingerprint byte field.</summary>
        internal const int FingerprintLengthPrefixByteCount = 4;

        /// <summary>Length-prefix byte count for the group-id string field.</summary>
        internal const int GroupIdLengthPrefixByteCount = 4;

        /// <summary>
        /// Minimum encoded byte count of a single committed idempotency outcome:
        /// scope length(2) + operation-id length(2) + fingerprint length(4) + outcome-payload length(4)
        /// + kind(4) + created-utc(8) + resolved-present(1) + resolved-utc(8) + log-index(8) + term(8).
        /// </summary>
        internal const int MinOutcomeEncodedByteCount = OutcomeScopeLengthPrefixByteCount + OutcomeOperationIdLengthPrefixByteCount + OutcomeFingerprintLengthPrefixByteCount +
                                                        OutcomePayloadLengthPrefixByteCount + OutcomeKindByteCount + OutcomeCreatedUtcByteCount + OutcomeResolvedPresentByteCount +
                                                        OutcomeResolvedUtcByteCount + OutcomeLogIndexByteCount + OutcomeTermByteCount;

        /// <summary>Length-prefix byte count for the committed-outcome count field.</summary>
        internal const int OutcomeCountLengthPrefixByteCount = 4;

        /// <summary>Byte count of the outcome created-UTC field.</summary>
        internal const int OutcomeCreatedUtcByteCount = 8;

        /// <summary>Length-prefix byte count for the outcome fingerprint byte field.</summary>
        internal const int OutcomeFingerprintLengthPrefixByteCount = 4;

        /// <summary>Byte count of the outcome record kind field.</summary>
        internal const int OutcomeKindByteCount = 4;

        /// <summary>Byte count of the outcome log-index field.</summary>
        internal const int OutcomeLogIndexByteCount = 8;

        /// <summary>Length-prefix byte count for the outcome payload byte field.</summary>
        internal const int OutcomePayloadLengthPrefixByteCount = 4;

        /// <summary>Byte count of the outcome resolved-present flag.</summary>
        internal const int OutcomeResolvedPresentByteCount = 1;

        /// <summary>Byte count of the outcome resolved-UTC field.</summary>
        internal const int OutcomeResolvedUtcByteCount = 8;

        /// <summary>Byte count of the outcome term field.</summary>
        internal const int OutcomeTermByteCount = 8;

        /// <summary>Fixed payload fields: generation(8) + lastIncludedTerm(8) + lastIncludedIndex(8) + commitIndex(8) + capturedUtc(8).</summary>
        internal const int SnapshotFixedByteCount = SnapshotFixedFieldByteCount * 5;

        /// <summary>Byte count of a fixed 64-bit snapshot payload field.</summary>
        internal const int SnapshotFixedFieldByteCount = 8;

        /// <summary>Fixed snapshot header byte count: magic(4) + version(1) + payloadLength(4).</summary>
        internal const int SnapshotHeaderByteCount = SnapshotMagicByteCount + SnapshotVersionByteCount + SnapshotPayloadLengthByteCount;

        /// <summary>Snapshot file magic bytes, <c language="csharp">"SQRS"</c>.</summary>
        internal const uint SnapshotMagic = 0x53525153u;

        /// <summary>Byte count of the snapshot file magic.</summary>
        internal const int SnapshotMagicByteCount = 4;

        /// <summary>Byte offset of the payload-length field within the snapshot header (after magic and version).</summary>
        internal const int SnapshotPayloadLengthOffset = SnapshotMagicByteCount + SnapshotVersionByteCount;

        /// <summary>Total length-prefix bytes that precede the first committed outcome in the snapshot payload.</summary>
        internal const int SnapshotPayloadPrefixByteCount = GroupIdLengthPrefixByteCount + FingerprintLengthPrefixByteCount + OutcomeCountLengthPrefixByteCount;

        /// <summary>Snapshot format version.</summary>
        internal const byte SnapshotVersion = 6;

        /// <summary>Snapshot version with a durable voting configuration following committed outcomes.</summary>
        internal const byte VotingVersion = 7;

        /// <summary>Format including the source's interval and old epoch fences.</summary>
        internal const byte SourceFenceVersion = 8;

        /// <summary>Format including retired staging attempts on the target.</summary>
        internal const byte TargetStageVersion = 9;

        /// <summary>Format binding retained outcomes to their routing keys.</summary>
        internal const byte RoutingKeyVersion = 10;

        /// <summary>Format containing the durable metadata catalog at its Raft boundary.</summary>
        internal const byte CatalogVersion = 11;

        internal const byte FloorVersion = 12;

        internal const byte RangeVersion = 13;

        /// <summary>Length-prefix byte count for a 16-bit-prefixed UTF-8 string field.</summary>
        internal const int String16LengthPrefixByteCount = 2;

        /// <summary>Length-prefix byte count for the outcome operation-id string field.</summary>
        private const int OutcomeOperationIdLengthPrefixByteCount = 2;

        /// <summary>Length-prefix byte count for the outcome scope string field.</summary>
        private const int OutcomeScopeLengthPrefixByteCount = 2;

        /// <summary>Byte count of the payload-length field in the snapshot header.</summary>
        private const int SnapshotPayloadLengthByteCount = 4;

        /// <summary>Byte count of the snapshot format version field.</summary>
        private const int SnapshotVersionByteCount = 1;

        internal static byte VersionFor(in GroupSnapshot snapshot) => snapshot switch
        {
            { RangeImage.IsEmpty: false } => RangeVersion,
            { CatalogImage.IsEmpty: false } => CatalogVersion,
            { OperationFloorImage.IsEmpty: false } => FloorVersion,
            _ when GroupSnapshotRoutingKeys.Measure(snapshot.CommittedOutcomes) != 0 => RoutingKeyVersion,
            { TargetStageImage.IsEmpty: false } => TargetStageVersion,
            { SourceFenceImage.IsEmpty: false } => SourceFenceVersion,
            { VotingConfiguration: not null } => VotingVersion,
            _ => SnapshotVersion,
        };

        /// <summary>Computes the encoded length of one committed outcome from the lengths of its variable fields.</summary>
        /// <param name="scopeBytes">The UTF-8 length of the operation scope.</param>
        /// <param name="operationIdBytes">The UTF-8 length of the operation identifier.</param>
        /// <param name="fingerprintLength">The length of the operation fingerprint.</param>
        /// <param name="payloadLength">The length of the outcome payload.</param>
        /// <returns>The outcome payload length in bytes.</returns>
        internal static long ComputeOutcomeEncodedLength(int scopeBytes, int operationIdBytes, int fingerprintLength, int payloadLength)
        {
            long encodedLength = MinOutcomeEncodedByteCount;
            encodedLength += scopeBytes;
            encodedLength += operationIdBytes;
            encodedLength += fingerprintLength;
            encodedLength += payloadLength;
            return encodedLength;
        }

        /// <summary>Computes the exact encoded payload length of a snapshot.</summary>
        /// <param name="snapshot">The snapshot to encode.</param>
        /// <returns>The snapshot payload length in bytes.</returns>
        /// <exception cref="ArgumentNullException">Thrown when the snapshot group identifier or committed outcomes are null.</exception>
        /// <exception cref="InvalidDataException">Thrown when a field exceeds its maximum encoded length.</exception>
        /// <exception cref="InvalidOperationException">Thrown when the total encoded length exceeds <c language="csharp">int.MaxValue</c>.</exception>
        internal static int ComputeSnapshotEncodedLength(in GroupSnapshot snapshot)
        {
            ArgumentNullException.ThrowIfNull(snapshot.GroupId);
            ArgumentNullException.ThrowIfNull(snapshot.CommittedOutcomes);

            long length = SnapshotFixedByteCount;
            length += GroupIdLengthPrefixByteCount + Encoding.UTF8.GetByteCount(snapshot.GroupId);
            length += FingerprintLengthPrefixByteCount + snapshot.TopologyFingerprint.Length;
            length += OutcomeCountLengthPrefixByteCount;

            if (snapshot.VotingConfiguration is { } voting)
            {
                if (!voting.IsAtOrBefore(snapshot.LastIncludedIndex, snapshot.LastIncludedTerm))
                    throw new InvalidDataException("Voting configuration is beyond or conflicts with the snapshot boundary.");
                length += ReplicaVotingRecordCodec.Measure(voting);
            }

            var outcomes = snapshot.CommittedOutcomes;
            for (var i = 0; i < outcomes.Count; i++)
            {
                var outcome = outcomes[i];
                length += ComputeOutcomeEncodedLength(in outcome);
            }

            var routingLength = GroupSnapshotRoutingKeys.Measure(outcomes);
            length += routingLength;
            length += MeasureFloors(in snapshot, routingLength);
            if (!snapshot.RangeImage.IsEmpty)
            {
                if (outcomes.Count != 0 || !snapshot.CatalogImage.IsEmpty || !snapshot.OperationFloorImage.IsEmpty ||
                    !snapshot.SourceFenceImage.IsEmpty || !snapshot.TargetStageImage.IsEmpty ||
                    snapshot.VotingConfiguration is not { } rangeVoting ||
                    !RangeGroupImage.Matches(snapshot.RangeImage.Span, snapshot.GroupId, rangeVoting.Index,
                        snapshot.LastIncludedIndex, snapshot.LastIncludedTerm))
                    throw new InvalidDataException("A range snapshot must cover its exact applied prefix without preview sections.");

                length += sizeof(int) + snapshot.RangeImage.Length;
            }
            else if (!snapshot.CatalogImage.IsEmpty)
            {
                if (routingLength != 0 || !snapshot.SourceFenceImage.IsEmpty || !snapshot.TargetStageImage.IsEmpty)
                    throw new InvalidDataException("A metadata snapshot cannot carry slot routing keys or handoff data.");

                length += sizeof(int) + snapshot.CatalogImage.Length;
            }
            else if (routingLength != 0 || !snapshot.TargetStageImage.IsEmpty || !snapshot.OperationFloorImage.IsEmpty)
            {
                length += (2 * sizeof(int)) + snapshot.SourceFenceImage.Length + snapshot.TargetStageImage.Length;
            }
            else if (!snapshot.SourceFenceImage.IsEmpty)
            {
                length += sizeof(int) + snapshot.SourceFenceImage.Length;
            }

            return length > int.MaxValue
                ? throw new InvalidOperationException($"Replica group snapshot encoded length {length} exceeds the maximum.")
                : int.CreateTruncating(length);
        }

        /// <summary>Validates a complete snapshot file: header, declared length, checksum, and bounded size.</summary>
        /// <param name="fileBytes">The entire snapshot file bytes.</param>
        /// <param name="maxSnapshotBytes">The maximum accepted snapshot file size in bytes.</param>
        /// <param name="snapshot">The decoded snapshot when the file is valid.</param>
        /// <param name="observedVersion">The format version of a framed image with a valid payload checksum, or zero otherwise.</param>
        /// <param name="failure">The validation failure, or <see langword="null" /> on success.</param>
        /// <param name="materialize">Whether to copy the topology fingerprint and committed outcomes.</param>
        /// <returns><see langword="true" /> when the file is structurally valid, sized, and CRC-valid.</returns>
        /// <param name="rangeCluster">Required range cluster identity, or null for the existing snapshot family.</param>
        internal static bool TryValidateAndDecode(
            ReadOnlySpan<byte> fileBytes,
            int maxSnapshotBytes,
            out GroupSnapshot snapshot,
            out byte observedVersion,
            out string? failure,
            bool materialize = true,
            Guid? rangeCluster = null)
        {
            snapshot = default;
            observedVersion = 0;
            failure = "snapshot-image-too-short";
            if (fileBytes.Length < SnapshotHeaderByteCount + Crc32ByteCount)
                return false;

            failure = "snapshot-length-exceeds-limit";
            if (fileBytes.Length > maxSnapshotBytes)
                return false;

            failure = "snapshot-magic-mismatch";
            if (BinaryPrimitives.ReadUInt32LittleEndian(fileBytes[..SnapshotMagicByteCount]) != SnapshotMagic)
                return false;

            var declaredLength = BinaryPrimitives.ReadInt32LittleEndian(fileBytes.Slice(SnapshotPayloadLengthOffset, SnapshotPayloadLengthByteCount));
            failure = "snapshot-payload-length-negative";
            if (declaredLength < 0)
                return false;

            // header(9) + payload + crc(4)
            failure = "snapshot-payload-length-mismatch";
            if (declaredLength != fileBytes.Length - SnapshotHeaderByteCount - Crc32ByteCount)
                return false;

            var storedCrc = BinaryPrimitives.ReadUInt32LittleEndian(fileBytes[^Crc32ByteCount..]);
            var payload = fileBytes.Slice(SnapshotHeaderByteCount, declaredLength);
            failure = "snapshot-payload-crc-mismatch";
            if (Crc32C.Compute(payload) != storedCrc)
                return false;

            observedVersion = fileBytes[SnapshotMagicByteCount];
            failure = "snapshot-version-unsupported";
            if ((observedVersion == RangeVersion) != rangeCluster.HasValue)
                return false;
            if (observedVersion is not (SnapshotVersion or VotingVersion or SourceFenceVersion or TargetStageVersion or RoutingKeyVersion or CatalogVersion or FloorVersion or RangeVersion))
                return false;

            failure = "snapshot-payload-undecodable";
            if (!GroupSnapshotDecoder.TryDecodeSnapshot(payload, materialize, observedVersion, out snapshot))
                return false;
            if (rangeCluster.HasValue && RangeGroupImage.Unpack(snapshot.RangeImage.Span).Cluster != rangeCluster.Value)
            {
                snapshot = default;
                return false;
            }

            failure = null;
            return true;
        }

        private static long MeasureFloors(in GroupSnapshot snapshot, long routingLength)
        {
            if (snapshot.OperationFloorImage.IsEmpty)
                return 0;

            var prefix = routingLength == 0 ? sizeof(int) : 0;
            return !snapshot.CatalogImage.IsEmpty || !OperationFloors.IsValid(snapshot.OperationFloorImage.Span)
                ? throw new InvalidDataException("Invalid operation floors in data snapshot.")
                : sizeof(int) + snapshot.OperationFloorImage.Length + prefix;
        }

        /// <summary>Computes the exact encoded length of one committed idempotency outcome.</summary>
        /// <param name="record">The outcome to encode.</param>
        /// <returns>The outcome payload length in bytes.</returns>
        /// <exception cref="InvalidDataException">Thrown when a field exceeds its maximum encoded length.</exception>
        private static long ComputeOutcomeEncodedLength(in GroupIdempotencyRecord record)
        {
            if (record.ResolvedUtc == null)
                throw new InvalidDataException("Snapshot outcome must be resolved.");
            var scopeBytes = Encoding.UTF8.GetByteCount(record.OperationScope);
            var operationIdBytes = Encoding.UTF8.GetByteCount(record.OperationId);
            return scopeBytes > ushort.MaxValue || operationIdBytes > ushort.MaxValue
                ? throw new InvalidDataException("Replica snapshot operation identity exceeds maximum encoded length.")
                : ComputeOutcomeEncodedLength(scopeBytes, operationIdBytes, record.OperationFingerprint.Length, record.OutcomePayload.Length);
        }
    }

    /// <summary>Higher-level snapshot payload decoding orchestration.</summary>
    private static class GroupSnapshotDecoder
    {
        /// <summary>Decodes the payload fields and committed idempotency outcomes.</summary>
        /// <param name="buffer">The snapshot payload bytes without the trailing checksum.</param>
        /// <param name="materialize">Whether to copy the topology fingerprint and committed outcomes.</param>
        /// <param name="version">The format specifying the fields retained after the outcomes.</param>
        /// <param name="snapshot">The decoded snapshot when the payload is valid.</param>
        /// <returns><see langword="true" /> when the payload is structurally valid; otherwise <see langword="false" />.</returns>
        internal static bool TryDecodeSnapshot(ReadOnlySpan<byte> buffer, bool materialize, byte version, out GroupSnapshot snapshot)
        {
            snapshot = default;
            if (!GroupSnapshotPrimitiveReader.TryReadSnapshotHeader(buffer, out var header))
                return false;

            // A snapshot covers up to LastIncludedIndex, which is committed state, so its carried CommitIndex must be at
            // least LastIncludedIndex. A snapshot whose CommitIndex falls below LastIncludedIndex would let installation
            // persist an applied watermark (LastAppliedIndex) beyond the commit watermark, suppressing entries as applied.
            if (header.CommitIndex < header.LastIncludedIndex)
                return false;

            var offset = header.Offset;
            if (!GroupSnapshotPrimitiveReader.TryReadString(buffer, ref offset, out var groupId) || !GroupSnapshotPrimitiveReader.TryReadBytes(
                    buffer,
                    GroupSnapshotCodec.FingerprintLengthPrefixByteCount,
                    ref offset,
                    out var fingerprint))
                return false;
            if (buffer.Length - offset < GroupSnapshotCodec.OutcomeCountLengthPrefixByteCount)
                return false;

            var outcomeCount = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
            if (version == GroupSnapshotCodec.RangeVersion && outcomeCount != 0)
                return false;
            offset += GroupSnapshotCodec.OutcomeCountLengthPrefixByteCount;
            if (!TryReadOutcomes(buffer, ref offset, outcomeCount, in header, materialize, out var outcomes))
                return false;

            if (!TryReadRouting(buffer, ref offset, outcomeCount, outcomes, version))
                return false;

            ReadOnlySpan<byte> floors = default;
            if (version == GroupSnapshotCodec.FloorVersion && !TryReadFloors(buffer, ref offset, out floors))
                return false;

            if (!TryDecodeTail(buffer[offset..], version, in header, groupId, out var tail))
                return false;

            var ownedFingerprint = materialize ? BufferEx.CopyToOwned(fingerprint) : null;
            snapshot = new GroupSnapshot(
                groupId,
                ownedFingerprint,
                header.Generation,
                header.LastIncludedTerm,
                header.LastIncludedIndex,
                header.CommitIndex,
                outcomes ?? [],
                header.CapturedUtc)
            {
                OperationFloorImage = materialize ? BufferEx.CopyToOwned(floors) : default,
                VotingConfiguration = tail.Voting,
                SourceFenceImage = materialize ? BufferEx.CopyToOwned(tail.SourceFences) : default,
                TargetStageImage = materialize ? BufferEx.CopyToOwned(tail.TargetStages) : default,
                CatalogImage = materialize && version == GroupSnapshotCodec.CatalogVersion ? BufferEx.CopyToOwned(tail.Catalog) : default,
                RangeImage = materialize && version == GroupSnapshotCodec.RangeVersion ? BufferEx.CopyToOwned(tail.Catalog) : default,
            };
            return true;
        }

        private static bool TryReadRouting(ReadOnlySpan<byte> buffer, scoped ref int offset, int count, List<GroupIdempotencyRecord>? outcomes, byte version)
        {
            var hasFloors = version == GroupSnapshotCodec.FloorVersion;
            return (!hasFloors && version != GroupSnapshotCodec.RoutingKeyVersion) ||
                GroupSnapshotRoutingKeys.TryRead(buffer, ref offset, count, outcomes, hasFloors);
        }

        private static bool TryReadFloors(ReadOnlySpan<byte> buffer, scoped ref int offset, out ReadOnlySpan<byte> floors)
        {
            floors = default;
            if (buffer.Length - offset < sizeof(int))
                return false;

            var length = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
            offset += sizeof(int);
            if (length <= 0 || length > buffer.Length - offset)
                return false;

            floors = buffer.Slice(offset, length);
            offset += length;
            return OperationFloors.IsValid(floors);
        }

        private static bool TryDecodeTail(ReadOnlySpan<byte> tail, byte version, in SnapshotHeader header, string group, out SnapshotTail decoded)
        {
            decoded = default;
            ReadOnlySpan<byte> fences = default;
            ReadOnlySpan<byte> stages = default;
            ReadOnlySpan<byte> catalog = default;
            if (version is GroupSnapshotCodec.CatalogVersion or GroupSnapshotCodec.RangeVersion)
            {
                if (!TryReadCatalog(tail, out catalog))
                    return false;
                if (version == GroupSnapshotCodec.CatalogVersion && catalog.StartsWith("SQR3"u8))
                    return false;

                tail = tail[..^(catalog.Length + sizeof(int))];
            }
            else if (version is GroupSnapshotCodec.TargetStageVersion or GroupSnapshotCodec.RoutingKeyVersion or GroupSnapshotCodec.FloorVersion)
            {
                if (!TryReadStageImages(tail, in header, group, version, out fences, out stages))
                    return false;

                tail = tail[..^(fences.Length + stages.Length + (2 * sizeof(int)))];
            }
            else if (version == GroupSnapshotCodec.SourceFenceVersion)
            {
                if (!TryReadSourceFences(tail, in header, group, out fences))
                    return false;

                tail = tail[..^(fences.Length + sizeof(int))];
            }

            if (!TryReadVoting(tail, version, in header, out var voting))
                return false;

            if (version == GroupSnapshotCodec.RangeVersion && (voting == null ||
                !RangeGroupImage.Matches(catalog, group, voting.Index, header.LastIncludedIndex, header.LastIncludedTerm)))
                return false;

            decoded = new SnapshotTail(voting, fences, stages, catalog);
            return true;
        }

        private static bool TryReadCatalog(ReadOnlySpan<byte> tail, out ReadOnlySpan<byte> catalog)
        {
            catalog = default;
            var end = tail.Length - sizeof(int);
            if (end <= 0)
                return false;

            var length = BinaryPrimitives.ReadInt32LittleEndian(tail[end..]);
            if (length <= 0 || length > end)
                return false;

            catalog = tail.Slice(end - length, length);
            return true;
        }

        private static bool TryReadVoting(ReadOnlySpan<byte> bytes, byte version, in SnapshotHeader header, out ReplicaVotingRecord? voting)
        {
            voting = null;
            return version switch
            {
                GroupSnapshotCodec.SnapshotVersion => bytes.IsEmpty,
                GroupSnapshotCodec.VotingVersion => HasCurrentVoting(bytes, in header, out voting),
                _ => bytes.IsEmpty || HasCurrentVoting(bytes, in header, out voting),
            };
        }

        private static bool HasCurrentVoting(ReadOnlySpan<byte> bytes, in SnapshotHeader header, out ReplicaVotingRecord? voting) =>
            ReplicaVotingRecordCodec.TryDecode(bytes, out voting) && voting.IsAtOrBefore(header.LastIncludedIndex, header.LastIncludedTerm);

        private static bool TryReadStageImages(
            ReadOnlySpan<byte> tail, scoped in SnapshotHeader header, string group, byte version, out ReadOnlySpan<byte> source, out ReadOnlySpan<byte> target)
        {
            source = default;
            target = default;
            var end = tail.Length - (2 * sizeof(int));
            if (end < 0)
                return false;

            var sourceLength = BinaryPrimitives.ReadInt32LittleEndian(tail[end..]);
            var targetLength = BinaryPrimitives.ReadInt32LittleEndian(tail[^sizeof(int)..]);
            if (sourceLength < 0 || targetLength < 0 || targetLength > end || sourceLength > end - targetLength ||
                (targetLength == 0 && version == GroupSnapshotCodec.TargetStageVersion))
                return false;

            target = tail.Slice(end - targetLength, targetLength);
            if (!target.IsEmpty &&
                (!ReplicaTargetStageCheckpoint.TryUnpack(target, group, header.LastIncludedIndex, header.LastIncludedTerm, out var stages) || stages.IsEmpty))
                return false;

            source = tail.Slice(end - targetLength - sourceLength, sourceLength);
            return source.IsEmpty ||
                   (ReplicaSourceHandoffCodec.TryUnpack(source, group, header.LastIncludedIndex, header.LastIncludedTerm, out var fences) && !fences.IsEmpty);
        }

        private static bool TryReadSourceFences(ReadOnlySpan<byte> tail, scoped in SnapshotHeader header, string group, out ReadOnlySpan<byte> fences)
        {
            fences = default;
            if (tail.Length < sizeof(int))
                return false;

            var count = BinaryPrimitives.ReadInt32LittleEndian(tail[^sizeof(int)..]);
            var end = tail.Length - sizeof(int);
            if (count <= 0 || count > end)
                return false;

            fences = tail.Slice(end - count, count);
            return ReplicaSourceHandoffCodec.TryUnpack(fences, group, header.LastIncludedIndex, header.LastIncludedTerm, out var slots) && !slots.IsEmpty;
        }

        /// <summary>Reads and validates one committed idempotency outcome from a snapshot payload.</summary>
        /// <param name="buffer">The snapshot payload bytes.</param>
        /// <param name="offset">The current read offset, advanced past the outcome.</param>
        /// <param name="header">The snapshot boundary and capture time.</param>
        /// <param name="materialize">Whether to copy the outcome fields.</param>
        /// <param name="record">The decoded idempotency record.</param>
        /// <returns><see langword="true" /> when the outcome is valid; otherwise <see langword="false" />.</returns>
        private static bool TryReadOutcome(ReadOnlySpan<byte> buffer, ref int offset, in SnapshotHeader header, bool materialize, out GroupIdempotencyRecord record)
        {
            record = default;
            if (!GroupSnapshotPrimitiveReader.TryReadString16(buffer, ref offset, out var scope) ||
                !GroupSnapshotPrimitiveReader.TryReadString16(buffer, ref offset, out var operationId) ||
                !GroupSnapshotPrimitiveReader.TryReadBytes(buffer, GroupSnapshotCodec.OutcomeFingerprintLengthPrefixByteCount, ref offset, out var fingerprint) ||
                !GroupSnapshotPrimitiveReader.TryReadBytes(buffer, GroupSnapshotCodec.OutcomePayloadLengthPrefixByteCount, ref offset, out var outcome) ||
                buffer.Length - offset < GroupSnapshotCodec.OutcomeKindByteCount)
                return false;

            var kindValue = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.OutcomeKindByteCount;
            if (!GroupRecordKindCodec.TryFromWire(kindValue, out var kind) || !TryReadOutcomeTimes(buffer, ref offset, out var times) || times.Resolved is not { } resolved ||
                resolved > header.CapturedUtc || times.LogIndex > header.LastIncludedIndex)
                return false;

            if (materialize)
            {
                record = new GroupIdempotencyRecord(
                    Encoding.UTF8.GetString(scope),
                    Encoding.UTF8.GetString(operationId),
                    BufferEx.CopyToOwned(fingerprint),
                    BufferEx.CopyToOwned(outcome),
                    kind,
                    times.Created,
                    resolved,
                    times.LogIndex,
                    times.Term);
            }

            return true;
        }

        private static bool TryReadOutcomeTimes(ReadOnlySpan<byte> buffer, ref int offset, out OutcomeTimes times)
        {
            times = default;
            if (buffer.Length - offset < GroupSnapshotCodec.OutcomeCreatedUtcByteCount + GroupSnapshotCodec.OutcomeResolvedPresentByteCount +
                GroupSnapshotCodec.OutcomeResolvedUtcByteCount + GroupSnapshotCodec.OutcomeLogIndexByteCount + GroupSnapshotCodec.OutcomeTermByteCount)
                return false;

            var createdMs = BinaryPrimitives.ReadInt64LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.OutcomeCreatedUtcByteCount;
            var resolvedPresent = buffer[offset];
            offset += GroupSnapshotCodec.OutcomeResolvedPresentByteCount;
            if (resolvedPresent is not 0 and not 1)
                return false;
            var resolvedMs = BinaryPrimitives.ReadInt64LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.OutcomeResolvedUtcByteCount;
            var logIndex = BinaryPrimitives.ReadUInt64LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.OutcomeLogIndexByteCount;
            var term = BinaryPrimitives.ReadUInt64LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.OutcomeTermByteCount;
            if (!WireBounds.TryUtcFromUnixMilliseconds(createdMs, out var created))
                return false;

            DateTime? resolved = null;
            if (resolvedPresent == 1)
            {
                if (!WireBounds.TryUtcFromUnixMilliseconds(resolvedMs, out var resolvedValue))
                    return false;
                resolved = resolvedValue;
            }

            times = new OutcomeTimes(created, resolved, logIndex, term);
            return true;
        }

        private static bool TryReadOutcomes(
            ReadOnlySpan<byte> buffer,
            ref int offset,
            int outcomeCount,
            in SnapshotHeader header,
            bool materialize,
            out List<GroupIdempotencyRecord>? outcomes)
        {
            outcomes = null;
            if (outcomeCount < 0)
                return false;

            if (outcomeCount > (buffer.Length - offset) / GroupSnapshotCodec.MinOutcomeEncodedByteCount)
                return false;

            List<GroupIdempotencyRecord>? records = materialize ? [with(outcomeCount)] : null;
            for (var i = 0; i < outcomeCount; i++)
            {
                if (!TryReadOutcome(buffer, ref offset, in header, materialize, out var record))
                    return false;
                records?.Add(record);
            }

            outcomes = records;
            return true;
        }

        [Immutable]
        private readonly record struct OutcomeTimes(DateTime Created, DateTime? Resolved, ulong LogIndex, ulong Term);

        private readonly ref struct SnapshotTail
        {
            internal SnapshotTail(ReplicaVotingRecord? voting, ReadOnlySpan<byte> sourceFences, ReadOnlySpan<byte> targetStages, ReadOnlySpan<byte> catalog)
            {
                Voting = voting;
                SourceFences = sourceFences;
                TargetStages = targetStages;
                Catalog = catalog;
            }

            internal ReplicaVotingRecord? Voting { get; }

            internal ReadOnlySpan<byte> SourceFences { get; }

            internal ReadOnlySpan<byte> TargetStages { get; }
            internal ReadOnlySpan<byte> Catalog { get; }
        }
    }

    /// <summary>Snapshot payload encoding primitives for replica-group snapshot files.</summary>
    private static class GroupSnapshotEncoder
    {
        internal static DateTime CanonicalUtc(DateTime utc) => DateTimeOffset.FromUnixTimeMilliseconds(UnixMs(utc)).UtcDateTime;

        /// <summary>Encodes a snapshot into a caller-provided buffer of at least the computed payload length.</summary>
        /// <param name="buffer">The destination payload buffer.</param>
        /// <param name="snapshot">The snapshot to encode.</param>
        /// <param name="version">The selected binary layout.</param>
        /// <exception cref="ArgumentNullException">Thrown when the snapshot group identifier or committed outcomes are null.</exception>
        internal static void EncodeSnapshot(Span<byte> buffer, in GroupSnapshot snapshot, byte version)
        {
            ArgumentNullException.ThrowIfNull(snapshot.GroupId);
            ArgumentNullException.ThrowIfNull(snapshot.CommittedOutcomes);

            var offset = 0;
            BinaryPrimitives.WriteUInt64LittleEndian(buffer[offset..], snapshot.ConfigurationGeneration);
            offset += GroupSnapshotCodec.SnapshotFixedFieldByteCount;
            BinaryPrimitives.WriteUInt64LittleEndian(buffer[offset..], snapshot.LastIncludedTerm);
            offset += GroupSnapshotCodec.SnapshotFixedFieldByteCount;
            BinaryPrimitives.WriteUInt64LittleEndian(buffer[offset..], snapshot.LastIncludedIndex);
            offset += GroupSnapshotCodec.SnapshotFixedFieldByteCount;
            BinaryPrimitives.WriteUInt64LittleEndian(buffer[offset..], snapshot.CommitIndex);
            offset += GroupSnapshotCodec.SnapshotFixedFieldByteCount;
            BinaryPrimitives.WriteInt64LittleEndian(buffer[offset..], UnixMs(snapshot.CapturedUtc));
            offset += GroupSnapshotCodec.SnapshotFixedFieldByteCount;

            WriteString(buffer, snapshot.GroupId, ref offset);
            WriteBytes(buffer, snapshot.TopologyFingerprint.Span, GroupSnapshotCodec.FingerprintLengthPrefixByteCount, ref offset);
            BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], snapshot.CommittedOutcomes.Count);
            offset += GroupSnapshotCodec.OutcomeCountLengthPrefixByteCount;

            var outcomes = snapshot.CommittedOutcomes;
            for (var i = 0; i < outcomes.Count; i++)
            {
                var outcome = outcomes[i];
                WriteOutcome(buffer, in outcome, ref offset);
            }

            if (version is GroupSnapshotCodec.RoutingKeyVersion or GroupSnapshotCodec.FloorVersion)
                GroupSnapshotRoutingKeys.Write(buffer, ref offset, outcomes);

            if (version == GroupSnapshotCodec.FloorVersion)
            {
                BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], snapshot.OperationFloorImage.Length);
                offset += sizeof(int);
                snapshot.OperationFloorImage.Span.CopyTo(buffer[offset..]);
                offset += snapshot.OperationFloorImage.Length;
            }

            if (snapshot.VotingConfiguration is { } voting)
            {
                var length = ReplicaVotingRecordCodec.Measure(voting);
                ReplicaVotingRecordCodec.Write(voting, buffer.Slice(offset, length));
                offset += length;
            }

            if (version is GroupSnapshotCodec.CatalogVersion or GroupSnapshotCodec.RangeVersion)
            {
                var image = version == GroupSnapshotCodec.RangeVersion ? snapshot.RangeImage : snapshot.CatalogImage;
                image.Span.CopyTo(buffer[offset..]);
                BinaryPrimitives.WriteInt32LittleEndian(buffer[^sizeof(int)..], image.Length);
            }
            else
            {
                WriteHandoffImages(buffer[offset..], snapshot.SourceFenceImage.Span, snapshot.TargetStageImage.Span, version);
            }
        }

        /// <summary>Writes the snapshot file header: magic, version, and payload length.</summary>
        /// <param name="destination">The destination buffer.</param>
        /// <param name="payloadLength">The payload length in bytes.</param>
        /// <param name="version">The image format version.</param>
        /// <exception cref="ArgumentException">Thrown when the destination is too small.</exception>
        internal static void WriteSnapshotFileHeader(Span<byte> destination, int payloadLength, byte version)
        {
            if (destination.Length < GroupSnapshotCodec.SnapshotHeaderByteCount)
                throw new ArgumentException("Destination span is too small for the snapshot header.", nameof(destination));

            BinaryPrimitives.WriteUInt32LittleEndian(destination, GroupSnapshotCodec.SnapshotMagic);
            destination[GroupSnapshotCodec.SnapshotMagicByteCount] = version;
            BinaryPrimitives.WriteUInt32LittleEndian(destination[GroupSnapshotCodec.SnapshotPayloadLengthOffset..], uint.CreateTruncating(payloadLength));
        }

        private static void WriteHandoffImages(Span<byte> buffer, ReadOnlySpan<byte> source, ReadOnlySpan<byte> target, byte version)
        {
            source.CopyTo(buffer);
            if (version is GroupSnapshotCodec.TargetStageVersion or GroupSnapshotCodec.RoutingKeyVersion or GroupSnapshotCodec.FloorVersion)
            {
                target.CopyTo(buffer[source.Length..]);
                BinaryPrimitives.WriteInt32LittleEndian(buffer[^(2 * sizeof(int))..], source.Length);
                BinaryPrimitives.WriteInt32LittleEndian(buffer[^sizeof(int)..], target.Length);
            }
            else if (!source.IsEmpty)
            {
                BinaryPrimitives.WriteInt32LittleEndian(buffer[^sizeof(int)..], source.Length);
            }
        }

        private static long UnixMs(DateTime utc)
        {
            var normalized = utc.Kind switch
            {
                DateTimeKind.Utc => utc,
                DateTimeKind.Local => utc.ToUniversalTime(),

                // Unspecified has no zone to convert; the established contract treats it as already-UTC
                // (relabel), matching prior behavior, so only Local wall-clock time is converted.
                DateTimeKind.Unspecified => DateTime.SpecifyKind(utc, DateTimeKind.Utc),
                _ => DateTime.SpecifyKind(utc, DateTimeKind.Utc),
            };
            return new DateTimeOffset(normalized).ToUnixTimeMilliseconds();
        }

        private static void WriteBytes(Span<byte> buffer, ReadOnlySpan<byte> value, int lengthPrefixByteCount, ref int offset)
        {
            if (lengthPrefixByteCount != sizeof(int))
                throw new ArgumentOutOfRangeException(nameof(lengthPrefixByteCount), lengthPrefixByteCount, "Snapshot byte fields use a 4-byte length prefix.");

            BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], value.Length);
            offset += lengthPrefixByteCount;
            value.CopyTo(buffer[offset..]);
            offset += value.Length;
        }

        private static void WriteOutcome(Span<byte> buffer, in GroupIdempotencyRecord record, ref int offset)
        {
            if (record.ResolvedUtc == null)
                throw new InvalidDataException("Snapshot outcome must be resolved.");
            WriteString16(buffer, record.OperationScope, ref offset);
            WriteString16(buffer, record.OperationId, ref offset);
            WriteBytes(buffer, record.OperationFingerprint.Span, GroupSnapshotCodec.OutcomeFingerprintLengthPrefixByteCount, ref offset);
            WriteBytes(buffer, record.OutcomePayload.Span, GroupSnapshotCodec.OutcomePayloadLengthPrefixByteCount, ref offset);
            var kindValue = GroupRecordKindCodec.ToWire(record.Kind);
            BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], kindValue);
            offset += GroupSnapshotCodec.OutcomeKindByteCount;
            BinaryPrimitives.WriteInt64LittleEndian(buffer[offset..], UnixMs(record.CreatedUtc));
            offset += GroupSnapshotCodec.OutcomeCreatedUtcByteCount;
            buffer[offset] = 1;
            offset += GroupSnapshotCodec.OutcomeResolvedPresentByteCount;
            BinaryPrimitives.WriteInt64LittleEndian(buffer[offset..], UnixMs(record.ResolvedUtc.Value));
            offset += GroupSnapshotCodec.OutcomeResolvedUtcByteCount;
            BinaryPrimitives.WriteUInt64LittleEndian(buffer[offset..], record.LogIndex);
            offset += GroupSnapshotCodec.OutcomeLogIndexByteCount;
            BinaryPrimitives.WriteUInt64LittleEndian(buffer[offset..], record.Term);
            offset += GroupSnapshotCodec.OutcomeTermByteCount;
        }

        private static void WriteString(Span<byte> buffer, string value, ref int offset)
        {
            var byteCount = Encoding.UTF8.GetByteCount(value);
            BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], byteCount);
            offset += GroupSnapshotCodec.GroupIdLengthPrefixByteCount;
            _ = Encoding.UTF8.GetBytes(value, buffer[offset..]);
            offset += byteCount;
        }

        private static void WriteString16(Span<byte> buffer, string value, ref int offset)
        {
            var byteCount = Encoding.UTF8.GetByteCount(value);
            if (byteCount > ushort.MaxValue)
                throw new ArgumentException($"String exceeds the maximum length of {ushort.MaxValue} UTF-8 bytes.", nameof(value));

            BinaryPrimitives.WriteUInt16LittleEndian(buffer[offset..], ushort.CreateChecked(byteCount));
            offset += GroupSnapshotCodec.String16LengthPrefixByteCount;
            _ = Encoding.UTF8.GetBytes(value, buffer[offset..]);
            offset += byteCount;
        }
    }

    /// <summary>Low-level snapshot payload decoding primitives.</summary>
    private static class GroupSnapshotPrimitiveReader
    {
        internal static bool TryReadBytes(ReadOnlySpan<byte> buffer, int lengthPrefix, ref int offset, out ReadOnlySpan<byte> value)
        {
            value = default;
            if (lengthPrefix != sizeof(int))
                return false;
            if (buffer.Length - offset < lengthPrefix)
                return false;

            var length = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
            offset += lengthPrefix;
            if (!WireBounds.Fits(length, offset, buffer.Length))
                return false;

            value = buffer.Slice(offset, length);
            offset += length;
            return true;
        }

        internal static bool TryReadSnapshotHeader(ReadOnlySpan<byte> buffer, out SnapshotHeader header)
        {
            header = default;
            if (buffer.Length < GroupSnapshotCodec.SnapshotFixedByteCount + GroupSnapshotCodec.SnapshotPayloadPrefixByteCount)
                return false;

            var generation = BinaryPrimitives.ReadUInt64LittleEndian(buffer);
            const int fixedField = GroupSnapshotCodec.SnapshotFixedFieldByteCount;
            var lastIncludedTerm = BinaryPrimitives.ReadUInt64LittleEndian(buffer[fixedField..]);
            var lastIncludedIndex = BinaryPrimitives.ReadUInt64LittleEndian(buffer[(fixedField * 2)..]);
            var commitIndex = BinaryPrimitives.ReadUInt64LittleEndian(buffer[(fixedField * 3)..]);
            if (!WireBounds.TryUtcFromUnixMilliseconds(BinaryPrimitives.ReadInt64LittleEndian(buffer[(fixedField * 4)..]), out var capturedUtc))
                return false;

            header = new SnapshotHeader(generation, lastIncludedTerm, lastIncludedIndex, commitIndex, capturedUtc, GroupSnapshotCodec.SnapshotFixedByteCount);
            return true;
        }

        internal static bool TryReadString(ReadOnlySpan<byte> buffer, ref int offset, out string value)
        {
            value = string.Empty;
            if (buffer.Length - offset < GroupSnapshotCodec.GroupIdLengthPrefixByteCount)
                return false;

            var length = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.GroupIdLengthPrefixByteCount;
            if (!WireBounds.Fits(length, offset, buffer.Length))
                return false;

            value = Encoding.UTF8.GetString(buffer.Slice(offset, length));
            offset += length;
            return true;
        }

        internal static bool TryReadString16(ReadOnlySpan<byte> buffer, ref int offset, out ReadOnlySpan<byte> value)
        {
            value = default;
            if (buffer.Length - offset < GroupSnapshotCodec.String16LengthPrefixByteCount)
                return false;

            var length = BinaryPrimitives.ReadUInt16LittleEndian(buffer[offset..]);
            offset += GroupSnapshotCodec.String16LengthPrefixByteCount;
            if (!WireBounds.Fits(length, offset, buffer.Length))
                return false;

            value = buffer.Slice(offset, length);
            offset += length;
            return true;
        }
    }
}
