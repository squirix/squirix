using System;
using System.Security.Cryptography;

namespace Squirix.Server.Storage.Replication;

/// <summary>Identifies an ordered interval image independently from the transport that supplied its chunks.</summary>
internal static class ReplicaTargetStageDigest
{
    internal static readonly string Empty = Hash([]);

    internal static string Hash(ReadOnlySpan<byte> bytes)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        _ = SHA256.HashData(bytes, hash);
        return Convert.ToHexStringLower(hash);
    }

    internal static string Extend(string previousDigest, string chunkDigest)
    {
        const int capacity = SHA256.HashSizeInBytes;
        Span<byte> pair = stackalloc byte[capacity * 2];
        _ = Convert.FromHexString(previousDigest, pair[..capacity], out _, out _);
        _ = Convert.FromHexString(chunkDigest, pair[capacity..], out _, out _);
        return Hash(pair);
    }
}
