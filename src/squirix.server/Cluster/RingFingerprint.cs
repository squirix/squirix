using System;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster;

/// <summary>Digest of the inputs that decide key ownership on the RF=1 consistent-hash ring.</summary>
/// <remarks>
/// Covers the ring inputs (virtual node count, distinct node id set) plus the cluster id, so equal fingerprints imply equal ownership.
/// Peer order, duplicate ids, URIs, configuration generation, and replica count do not affect it.
/// </remarks>
[Immutable]
internal sealed class RingFingerprint
{
    internal const int DigestBytes = 32;
    private const int FormatVersion = 2;

    private RingFingerprint(byte[] digest)
    {
        Digest = digest;
        Value = Convert.ToHexString(digest);
    }

    /// <summary>Gets the digest as 64 uppercase hex characters.</summary>
    internal string Value { get; }

    /// <summary>Gets the digest bytes used in native peer frames.</summary>
    internal ReadOnlyMemory<byte> Digest { get; }

    /// <summary>Computes the fingerprint of a ring configuration.</summary>
    /// <param name="clusterId">Cluster identifier.</param>
    /// <param name="nodeIds">Configured peer node identifiers; order and duplicates are ignored.</param>
    /// <param name="virtualNodes">Virtual nodes per physical node.</param>
    /// <param name="valueLimitBytes">The maximum serialized value admitted by this node.</param>
    /// <returns>The ring fingerprint.</returns>
    internal static RingFingerprint Create(string clusterId, ReadOnlySpan<string> nodeIds, int virtualNodes, int valueLimitBytes = 0)
    {
        ArgumentNullException.ThrowIfNull(clusterId);

        var distinct = DistinctNodeIds.InInsertionOrder(nodeIds);
        Array.Sort(distinct, StringComparer.Ordinal);

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendInt32(hasher, FormatVersion);
        AppendString(hasher, clusterId);
        AppendInt32(hasher, virtualNodes);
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
