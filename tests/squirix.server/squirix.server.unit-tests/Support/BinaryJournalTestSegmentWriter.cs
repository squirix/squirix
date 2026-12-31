using System;
using System.IO;
using Squirix.Server.Core;
using Squirix.Server.Storage.Codecs;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Testing;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Writes binary journal segments for persistence unit tests.</summary>
internal static class BinaryJournalTestSegmentWriter
{
    internal static JournalRecord BuildInvalidPut(bool relative)
    {
        var entry = new NodeCacheEntry<string>("value", expiration: relative ? TimeSpan.FromSeconds(1) : null);
        var size = CacheEntryCodec.ComputeEncodedLength(entry);
        var bytes = new byte[relative ? size : size + 1];
        CacheEntryCodec.Write(entry, bytes.AsSpan(0, size));
        var put = BuildPutRecord(1UL, "invalid", "value");
        put.PutPayload = bytes;
        return put;
    }

    internal static JournalRecord BuildPutRecord(ulong seq, string key, string value)
    {
        var body = JournalEntryPayloadKit.EncodePut(value);
        return new JournalRecord
        {
            Sequence = seq,
            UnixMs = 1,
            Operation = JournalOperationKind.Put,
            Key = CacheKey.Default(key),
            PutEntryBytes = body,
        };
    }

    internal static JournalRecord BuildPutRecord(ulong seq, string key, NodeCacheEntry<object?> entry)
    {
        var body = JournalEntryPayloadKit.Encode(entry);
        return new JournalRecord
        {
            Sequence = seq,
            UnixMs = 1,
            Operation = JournalOperationKind.Put,
            Key = CacheKey.Default(key),
            PutEntryBytes = body,
        };
    }

    internal static JournalRecord BuildRemoveRecord(ulong seq, string key)
    {
        return new JournalRecord
        {
            Sequence = seq,
            UnixMs = 1,
            Operation = JournalOperationKind.Remove,
            Key = CacheKey.Default(key),
        };
    }

    /// <summary>Builds the path of a journal segment file.</summary>
    /// <param name="dir">The data directory.</param>
    /// <param name="index">The segment index.</param>
    /// <returns>The segment path.</returns>
    internal static string SegmentPath(string dir, int index) => PathKit.Combine(dir, $"{FilePrefixes.Journal}{NodeInvariantIndexStrings.FormatD6(index)}{FileExtensions.Journal}");

    /// <summary>Overwrites the file format version byte of a segment header.</summary>
    /// <param name="path">The segment path.</param>
    /// <param name="version">The version byte to write.</param>
    internal static void SetHeaderVersion(string path, byte version)
    {
        using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Write);
        RandomAccess.Write(handle, [version], 4);
    }

    internal static void WriteJournalSegment(string dir, int index, JournalRecord record) => WalTestJournal.WriteSegment(SegmentPath(dir, index), record);
}
