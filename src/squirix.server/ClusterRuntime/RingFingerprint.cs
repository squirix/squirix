using System;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime;

/// <summary>Peer identity for the slot layout or the canonical catalog manifest.</summary>
[Immutable]
internal sealed class RingFingerprint
{
    internal const int DigestBytes = 32;
    private const int FormatVersion = 3;

    private RingFingerprint(byte[] digest)
    {
        Digest = digest;
        Value = Convert.ToHexString(digest);
    }

    /// <summary>Gets the digest bytes used in native peer frames.</summary>
    internal ReadOnlyMemory<byte> Digest { get; }

    /// <summary>Gets the digest as 64 uppercase hex characters.</summary>
    internal string Value { get; }

    /// <summary>Computes the fingerprint of a fixed slot partition.</summary>
    /// <param name="clusterId">Cluster identifier.</param>
    /// <param name="nodeIds">Configured peer node identifiers; order and duplicates are ignored.</param>
    /// <param name="valueLimitBytes">The maximum serialized value admitted by this node.</param>
    /// <returns>The peer fingerprint.</returns>
    internal static RingFingerprint Create(string clusterId, ReadOnlySpan<string> nodeIds, int valueLimitBytes = 0)
    {
        ArgumentNullException.ThrowIfNull(clusterId);

        var distinct = DistinctNodeIds.InInsertionOrder(nodeIds);
        Array.Sort(distinct, StringComparer.Ordinal);

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendInt32(hasher, FormatVersion);
        AppendString(hasher, clusterId);
        AppendInt32(hasher, RedisHashSlot.Count);
        AppendInt32(hasher, valueLimitBytes);
        AppendInt32(hasher, distinct.Length);
        for (var i = 0; i < distinct.Length; i++)
            AppendString(hasher, distinct[i]);

        return new RingFingerprint(hasher.GetHashAndReset());
    }

    internal static RingFingerprint FromCatalogDigest(string canonicalDigest) => new(Convert.FromHexString(canonicalDigest));

    private static void AppendInt32(IncrementalHash hasher, int value)
    {
        Span<byte> buffer = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(buffer, value);
        hasher.AppendData(buffer);
    }

    private static void AppendString(IncrementalHash hasher, string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        AppendInt32(hasher, bytes.Length);
        hasher.AppendData(bytes);
    }
}
