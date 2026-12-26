using System;
using System.IO;

namespace Squirix.Networking.Scurry;

/// <summary>Binds a routing hint to a non-reusable range identity and the selected published batch.</summary>
/// <param name="Cluster">Cluster identity.</param>
/// <param name="RangeId">Published range identity.</param>
/// <param name="Configuration">Group configuration revision.</param>
/// <param name="Attempt">Transfer attempt, or zero for the owner.</param>
/// <param name="Hash">Partition hash of the key.</param>
internal sealed record NativeRangeStamp(Guid Cluster, Guid RangeId, ulong Configuration, Guid Attempt, ulong Hash)
{
    internal ulong ClearRevision { get; init; }

    internal static NativeRangeStamp Read(ref WireReader reader, bool asking)
    {
        var ids = reader.ReadBytes(48, out _).Span;
        var cluster = new Guid(ids[..16], true);
        var range = new Guid(ids[16..32], true);
        var attempt = new Guid(ids[32..], true);
        var configuration = reader.Unsigned();
        return cluster == Guid.Empty || range == Guid.Empty || configuration == 0 || asking != (attempt != Guid.Empty)
            ? throw new InvalidDataException("Invalid range routing coordinates.")
            : new NativeRangeStamp(cluster, range, configuration, attempt, reader.Unsigned()) { ClearRevision = reader.Unsigned() };
    }

    internal void Encode(ref WireWriter writer)
    {
        Span<byte> ids = stackalloc byte[48];
        _ = Cluster.TryWriteBytes(ids, true, out _);
        _ = RangeId.TryWriteBytes(ids[16..], true, out _);
        _ = Attempt.TryWriteBytes(ids[32..], true, out _);
        writer.Raw(ids);
        writer.Unsigned(Configuration);
        writer.Unsigned(Hash);
        writer.Unsigned(ClearRevision);
    }
}
