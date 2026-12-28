using System;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

/// <summary>Process-local replay. A reader holds only its cursor and never participates in publication.</summary>
internal sealed class ClusterEventLog
{
    internal const int Capacity = 256;
    private const int PayloadSize = 57;
    private const int TokenSize = PayloadSize + HMACSHA256.HashSizeInBytes;
    private readonly TimeProvider _clock;
    private readonly Entry?[] _entries = new Entry[Capacity];
    private readonly Guid _generation = Guid.NewGuid();
    private readonly byte[] _key = RandomNumberGenerator.GetBytes(32);
    private readonly Lock _sync = new();
    private TaskCompletionSource? _changed;
    private ulong _sequence;

    internal ClusterEventLog(Guid clusterId, Guid incarnation, TimeProvider clock)
    {
        ClusterId = clusterId;
        Incarnation = incarnation;
        _clock = clock;
    }

    internal enum ReadStatus
    {
        /// <summary>No later observation is available.</summary>
        CaughtUp = 0,

        /// <summary>The next retained observation is available.</summary>
        Available = 1,

        /// <summary>The token is malformed, modified or ahead of this source.</summary>
        InvalidCursor = 2,

        /// <summary>A new snapshot is required after a source change or retention gap.</summary>
        ResyncRequired = 3,
    }

    internal Guid ClusterId { get; }

    internal Guid Incarnation { get; }

    internal string Capture()
    {
        lock (_sync)
            return Encode(_sequence);
    }

    internal void Publish(ClusterObservation observation)
    {
        lock (_sync)
        {
            var next = checked(_sequence + 1);
            _entries[_sequence % Capacity] = new Entry(Encode(next), _clock.GetUtcNow(), observation);
            _sequence = next;
            _ = _changed?.TrySetResult();
            _changed = null;
        }
    }

    internal ReadStatus ReadNext(string cursor, out Entry? entry) => ReadNext(cursor, out entry, out _);

    internal ReadStatus ReadNext(string cursor, out Entry? entry, out bool sourceChanged)
    {
        sourceChanged = false;
        entry = null;
        Span<byte> bytes = stackalloc byte[TokenSize];
        if (cursor.Length != Base64Url.GetEncodedLength(TokenSize) || !Base64Url.TryDecodeFromChars(cursor, bytes, out var length) || length != TokenSize || bytes[0] != 1)
            return ReadStatus.InvalidCursor;
        if (new Guid(bytes.Slice(1, 16)) != ClusterId || new Guid(bytes.Slice(17, 16)) != Incarnation || new Guid(bytes.Slice(33, 16)) != _generation)
        {
            sourceChanged = true;
            return ReadStatus.ResyncRequired;
        }

        Span<byte> tag = stackalloc byte[HMACSHA256.HashSizeInBytes];
        _ = HMACSHA256.HashData(_key, bytes[..PayloadSize], tag);
        if (!CryptographicOperations.FixedTimeEquals(tag, bytes[PayloadSize..]))
            return ReadStatus.InvalidCursor;

        var sequence = BinaryPrimitives.ReadUInt64LittleEndian(bytes[49..]);
        lock (_sync)
        {
            if (sequence > _sequence)
                return ReadStatus.InvalidCursor;
            if (_sequence - sequence > Capacity)
                return ReadStatus.ResyncRequired;
            if (sequence == _sequence)
                return ReadStatus.CaughtUp;

            var next = _entries[sequence % Capacity]!;
            if (next.Observation.Kind == EventKind.ResyncRequired)
                return ReadStatus.ResyncRequired;

            entry = next;
            return ReadStatus.Available;
        }
    }

    internal Task WaitForChangeAsync(string cursor, CancellationToken token)
    {
        Task signal;
        lock (_sync)
        {
            // Check the position under the same lock as registration so a publication cannot fall between them.
            if (ReadNext(cursor, out _) != ReadStatus.CaughtUp)
                return Task.CompletedTask;

            _changed ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            signal = _changed.Task;
        }

        return signal.WaitAsync(token);
    }

    private string Encode(ulong sequence)
    {
        Span<byte> bytes = stackalloc byte[TokenSize];
        bytes[0] = 1;
        _ = ClusterId.TryWriteBytes(bytes[1..]);
        _ = Incarnation.TryWriteBytes(bytes[17..]);
        _ = _generation.TryWriteBytes(bytes[33..]);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[49..], sequence);
        _ = HMACSHA256.HashData(_key, bytes[..PayloadSize], bytes[PayloadSize..]);
        return Base64Url.EncodeToString(bytes);
    }

    internal sealed record Entry(string Cursor, DateTimeOffset ObservedAtUtc, ClusterObservation Observation);
}
