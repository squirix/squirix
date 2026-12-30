using System;
using System.Collections.Concurrent;
using Squirix.Server.Core;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Logical journal operation decoded from an on-disk frame (backend-neutral).</summary>
internal sealed class JournalRecord
{
    private static readonly ConcurrentBag<JournalRecord> AppendPool = [];

    /// <summary>Gets or sets the key displaced by a put, within the put's namespace.</summary>
    internal string? EvictedKey { get; set; }

    /// <summary>Gets or sets the cache key for the operation.</summary>
    internal CacheKey Key { get; set; } = CacheKey.Default(string.Empty);

    /// <summary>Gets or sets the journal operation kind.</summary>
    internal JournalOperationKind Operation { get; set; }

    /// <summary>Gets or initializes put entry bytes; only set for <see cref="JournalOperationKind.Put" />.</summary>
    internal ReadOnlyMemory<byte> PutEntryBytes
    {
        get => PutPayload.Encoded;
        init => PutPayload = value;
    }

    internal JournalPutPayload PutPayload { get; set; }

    /// <summary>Gets or sets the monotonic journal sequence number.</summary>
    internal ulong Sequence { get; set; }

    /// <summary>Gets or sets the operation timestamp in Unix milliseconds.</summary>
    internal long UnixMs { get; set; }

    internal static JournalRecord RentForAppend() => AppendPool.TryTake(out var record) ? record : new JournalRecord();

    internal void ReturnToAppendPool()
    {
        PutPayload = default;
        Key = default;
        EvictedKey = null;
        AppendPool.Add(this);
    }
}
