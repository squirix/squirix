using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Index;

/// <summary>Acorin's key records carry the payload and the address of the current metadata slot.</summary>
/// <typeparam name="T">The cache slot type. The hosted Acorin store uses <see cref="SlotValue"/>.</typeparam>
internal sealed class KeyedSlotIndex<T> : IDisposable
{
    private const int HeaderSize = sizeof(int) + (3 * sizeof(long));
    private const int StackKeySize = 256;
    private const int RetryBatch = 16;
    private readonly PayloadStore _payloads;
    private readonly SlotDirectory<T> _slots;
    private readonly Lock _writeLock;
    private readonly TimeProvider _timeProvider;
    private ConcurrentDictionary<(string CacheName, string Key), CacheSlot<T>>? _resident;
    private Queue<Retirement>? _retirements;
    private long _nextRevision;
    private long _placementVersion;
    private ITimer? _retryTimer;

    internal KeyedSlotIndex(PayloadStore payloads, SlotDirectory<T> slots, Lock writeLock, TimeProvider timeProvider, bool attachIndex = true)
    {
        _payloads = payloads;
        _slots = slots;
        _writeLock = writeLock;
        _timeProvider = timeProvider;
        if (attachIndex)
            payloads.AttachKeyedIndex(this);
    }

    internal bool MeasureBacking { get; init; }

    public void Dispose()
    {
        lock (_writeLock)
        {
            _retryTimer?.Dispose();
            _retryTimer = null;
            _retirements = null;
        }
    }

    internal CacheReadOutcome Read(in CacheLookupKey key, out CacheEntryRead<T> read, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        read = default;
        var placement = Volatile.Read(ref _placementVersion);
        if (TryFindResident(in key, out node))
        {
            var outcome = node.Read(out read);
            return outcome switch
            {
                CacheReadOutcome.Present when SlotPayload<T>.AsStored(read.Value).IsReference => CacheReadOutcome.Unsure,
                CacheReadOutcome.Absent => CheckMiss(placement),
                _ => outcome,
            };
        }

        using var encoded = new EncodedKey(in key, prepared.Bytes.IsEmpty ? stackalloc byte[StackKeySize] : [], prepared.Bytes);
        var record = _payloads.ReadKeyed(encoded.Bytes, prepared.Hash, prepared.Destination);
        if (record.Array == null)
            return CheckMiss(placement);

        var header = record.AsSpan();
        node = Resolve(header);
        if (!node.Exists || node.Read(out read) != CacheReadOutcome.Present)
            return CacheReadOutcome.Unsure;
        var marker = SlotPayload<T>.AsStored(read.Value);
        if (!marker.IsReference || marker.ReferenceValue != Revision(header))
            return CacheReadOutcome.Unsure;

        read = read with { Value = SlotPayload<T>.AsGeneric(Decode(record, marker.ReferenceKind)) };
        return CacheReadOutcome.Present;
    }

    internal bool TryFind(in CacheLookupKey key, out CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        if (TryFindResident(in key, out node))
            return true;
        using var encoded = new EncodedKey(in key, prepared.Bytes.IsEmpty ? stackalloc byte[StackKeySize] : [], prepared.Bytes);
        Span<byte> header = stackalloc byte[HeaderSize];
        if (_payloads.TryReadKeyedHeader(encoded.Bytes, header, prepared.Hash))
            node = Resolve(header);
        return node.Exists;
    }

    internal T? PrepareValue(in CacheSlot<T> node, SlotKey key, T? value, bool recovering, out long retiredRevision, scoped in PreparedAcorinKey prepared)
    {
        retiredRevision = 0;
        var stored = SlotPayload<T>.AsStored(value);
        var revision = Interlocked.Increment(ref _nextRevision);
        if (revision <= 0)
            throw new OverflowException("Acorin record revisions are exhausted.");
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new EncodedKey(in lookup, prepared.Bytes.IsEmpty ? stackalloc byte[StackKeySize] : [], prepared.Bytes);

        // Reserve the optional measurement column before publishing anything in the backing index.
        var sizes = MeasureBacking ? _slots.PageFor(node.Slot).PrepareBackingSizes() : null;
        if (WriteRecord(encoded.Bytes, in node, in stored, revision, recovering, prepared.Hash))
        {
            if (sizes != null)
                sizes[SlotPageBase.OffsetOf(node.Slot)] = HeaderSize + encoded.Bytes.Length + stored.Memory.Length;

            return SlotPayload<T>.AsGeneric(SlotValue.FromReference(revision, stored.Kind));
        }

        var previous = SlotPayload<T>.AsStored(node.Value);
        if (previous.IsReference)
            retiredRevision = previous.ReferenceValue;
        return value;
    }

    internal void CompleteWrite(in CacheSlot<T> node, SlotKey key, T? value, long retiredRevision)
    {
        var backed = SlotPayload<T>.AsStored(value).IsReference;
        if (backed && _resident == null)
            return;

        // The resident map and the backing index can disagree until the completed slot is published.
        var publication = Interlocked.Increment(ref _placementVersion);
        try
        {
            if (backed)
                RemoveResident(key);
            else
                PublishResident(in node, key, retiredRevision);
        }
        finally
        {
            Volatile.Write(ref _placementVersion, publication + 1);
        }
    }

    internal T? ReadValue(in CacheSlot<T> node, scoped in PreparedAcorinKey prepared = default)
    {
        var marker = SlotPayload<T>.AsStored(node.Value);
        if (!marker.IsReference)
            return node.Value;
        var key = node.Key;
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new EncodedKey(in lookup, prepared.Bytes.IsEmpty ? stackalloc byte[StackKeySize] : [], prepared.Bytes);
        var record = _payloads.ReadKeyed(encoded.Bytes, prepared.Hash, prepared.Destination);
        return record.Array == null || Revision(record.AsSpan()) != marker.ReferenceValue
            ? Guard.Throw<T?>(new InvalidDataException("Acorin record does not match its metadata."))
            : SlotPayload<T>.AsGeneric(Decode(record, marker.ReferenceKind));
    }

    internal void Retire(in CacheSlot<T> node, scoped in PreparedAcorinKey prepared)
    {
        var key = node.Key;
        RemoveResident(key);
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var marker = SlotPayload<T>.AsStored(node.Value);
        if (!marker.IsReference)
            return;
        using var encoded = new EncodedKey(in lookup, prepared.Bytes.IsEmpty ? stackalloc byte[StackKeySize] : [], prepared.Bytes);
        RetireRecord(in node, encoded.Bytes, marker.ReferenceValue, prepared.Hash);
    }

    private static long Revision(ReadOnlySpan<byte> record) => BinaryPrimitives.ReadInt64LittleEndian(record[(sizeof(int) + sizeof(long))..]);

    private static SlotValue Decode(ArraySegment<byte> record, SlotValueKind kind)
    {
        if (kind > SlotValueKind.Double)
        {
            return record.Array is { } bytes
                ? SlotValue.FromPayloadSuffix(kind, bytes, record.Offset + HeaderSize)
                : throw new InvalidOperationException("Acorin record has no backing array.");
        }

        var bits = BinaryPrimitives.ReadInt64LittleEndian(record.AsSpan(sizeof(int) + (2 * sizeof(long))));
        return kind switch
        {
            SlotValueKind.Null => default,
            SlotValueKind.Boolean => SlotValue.FromBoolean(bits == 2),
            SlotValueKind.Integer => SlotValue.FromInteger(bits),
            _ => SlotValue.FromDouble(BitConverter.Int64BitsToDouble(bits)),
        };
    }

    private void PublishResident(in CacheSlot<T> node, SlotKey key, long retiredRevision)
    {
        var resident = _resident;
        if (resident == null)
        {
            resident = new ConcurrentDictionary<(string CacheName, string Key), CacheSlot<T>>();
            Volatile.Write(ref _resident, resident);
        }

        resident[(key.Namespace, key.Key)] = node;
        if (retiredRevision == 0)
            return;

        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new EncodedKey(in lookup, stackalloc byte[StackKeySize]);
        RetireRecord(in node, encoded.Bytes, retiredRevision);
    }

    private CacheReadOutcome CheckMiss(long placement) =>
        (placement & 1) != 0 || placement != Volatile.Read(ref _placementVersion) ? CacheReadOutcome.Unsure : CacheReadOutcome.Absent;

    private CacheSlot<T> Resolve(ReadOnlySpan<byte> record)
    {
        var slot = BinaryPrimitives.ReadInt32LittleEndian(record);
        var identity = BinaryPrimitives.ReadInt64LittleEndian(record[sizeof(int)..]);
        if (slot <= 0 || _slots.ReadPage(slot) is not { } page || page.ReadIdentity(SlotPageBase.OffsetOf(slot)) != identity)
            return default;
        return new CacheSlot<T>(page, slot, identity);
    }

    private bool TryFindResident(in CacheLookupKey key, out CacheSlot<T> node)
    {
        node = default;
        var resident = Volatile.Read(ref _resident);
        return resident != null && resident.TryGetValue((key.CacheName, key.Utf8.IsEmpty ? new string(key.Chars) : Encoding.UTF8.GetString(key.Utf8)), out node);
    }

    private void RemoveResident(SlotKey key)
    {
        var resident = _resident;
        if (resident?.TryRemove((key.Namespace, key.Key), out _) == true && resident.IsEmpty)
            Volatile.Write(ref _resident, null);
    }

    private bool WriteRecord(ReadOnlySpan<byte> key, in CacheSlot<T> node, in SlotValue value, long revision, bool recovering, ulong? hash)
    {
        Span<byte> record = stackalloc byte[HeaderSize];
        BinaryPrimitives.WriteInt32LittleEndian(record, node.Slot);
        BinaryPrimitives.WriteInt64LittleEndian(record[sizeof(int)..], node.Identity);
        BinaryPrimitives.WriteInt64LittleEndian(record[(sizeof(int) + sizeof(long))..], revision);
        BinaryPrimitives.WriteInt64LittleEndian(record[(sizeof(int) + (2 * sizeof(long)))..], value.Integer);
        return _payloads.TryWriteKeyed(key, record, value.Memory.Span, recovering, hash);
    }

    private void RetireRecord(in CacheSlot<T> node, ReadOnlySpan<byte> key, long revision, ulong? hash = null)
    {
        if (_payloads.TryRetireKeyed(key, hash: hash))
            return;
        var pending = _retirements ??= new Queue<Retirement>();
        pending.Enqueue(new Retirement(node.Key, node.Identity, node.Slot, revision));
        if (pending.Count == 1)
            ScheduleRetirements();
    }

    private void ScheduleRetirements()
    {
        var delay = TimeSpan.FromSeconds(1);
        if (_retryTimer == null)
            _retryTimer = _timeProvider.CreateTimer(static state => Unsafe.As<KeyedSlotIndex<T>>(state)!.RetryRetirements(), this, delay, Timeout.InfiniteTimeSpan);
        else
            _ = _retryTimer.Change(delay, Timeout.InfiniteTimeSpan);
    }

    private void RetryRetirements()
    {
        lock (_writeLock)
        {
            if (_retirements is not { Count: > 0 } pending)
                return;

            var attempts = Math.Min(pending.Count, RetryBatch);
            for (var attempt = 0; attempt < attempts; attempt++)
            {
                var record = pending.Peek();
                var retired = TryRetire(in record);
                _ = pending.Dequeue();
                if (!retired)
                    pending.Enqueue(record);
            }

            if (pending.Count != 0)
                ScheduleRetirements();
        }
    }

    private bool TryRetire(in Retirement record)
    {
        var key = new CacheLookupKey(record.Key.Namespace, record.Key.Key);
        using var encoded = new EncodedKey(in key, stackalloc byte[StackKeySize]);
        const int identitySize = HeaderSize - sizeof(long);
        Span<byte> expected = stackalloc byte[identitySize];
        BinaryPrimitives.WriteInt32LittleEndian(expected, record.Slot);
        BinaryPrimitives.WriteInt64LittleEndian(expected[sizeof(int)..], record.Identity);
        BinaryPrimitives.WriteInt64LittleEndian(expected[(sizeof(int) + sizeof(long))..], record.ExpectedRevision);
        return _payloads.TryRetireKeyed(encoded.Bytes, expected);
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Retirement(SlotKey Key, long Identity, int Slot, long ExpectedRevision);

    internal readonly ref struct EncodedKey
    {
        private readonly byte[]? _rental;

        internal EncodedKey(scoped in CacheLookupKey key, Span<byte> scratch, ReadOnlySpan<byte> prepared = default)
        {
            if (!prepared.IsEmpty)
            {
                _rental = null;
                Bytes = prepared;
                return;
            }

            var count = key.Utf8.IsEmpty ? key.Chars.Length : Encoding.UTF8.GetCharCount(key.Utf8);
            var size = checked(sizeof(int) + (2 * (key.CacheName.Length + count)));
            _rental = size > scratch.Length ? ArrayPool<byte>.Shared.Rent(size) : null;
            var destination = _rental == null ? scratch[..size] : _rental.AsSpan(0, size);
            BinaryPrimitives.WriteInt32LittleEndian(destination, key.CacheName.Length);
            var characters = MemoryMarshal.Cast<byte, char>(destination[sizeof(int)..]);
            key.CacheName.AsSpan().CopyTo(characters);
            if (key.Utf8.IsEmpty)
                key.Chars.CopyTo(characters[key.CacheName.Length..]);
            else
                _ = Encoding.UTF8.GetChars(key.Utf8, characters[key.CacheName.Length..]);
            Bytes = destination;
        }

        internal ReadOnlySpan<byte> Bytes { get; }

        internal void Dispose()
        {
            if (_rental != null)
                ArrayPool<byte>.Shared.Return(_rental);
        }
    }
}
