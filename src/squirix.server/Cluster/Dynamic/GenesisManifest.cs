using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Canonical immutable cluster identity shared by the initial metadata voters.</summary>
/// <param name="Version">The genesis record version.</param>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Voters">The initial metadata voters.</param>
[Immutable]
internal sealed record GenesisManifest(int Version, Guid ClusterId, ImmutableArray<GenesisVoter> Voters)
{
    internal const int CurrentVersion = 1;
    private const int MetadataVoters = 3;
    private const int MaximumIdLength = 128;
    private const int MaximumAddressLength = 2048;

    internal GenesisManifest Canonicalize()
    {
        if (Version != CurrentVersion || ClusterId == Guid.Empty)
            throw new InvalidDataException("Cluster genesis version or identity is invalid.");
        if (Voters.IsDefault || Voters.Length != MetadataVoters)
            throw new InvalidDataException("Cluster genesis requires three metadata voters.");

        var ids = new HashSet<string>(StringComparer.Ordinal);
        var incarnations = new HashSet<Guid>();
        var addresses = new HashSet<(string Host, int Port)>();
        foreach (var voter in Voters)
        {
            if (voter == null || !IsValidNodeId(voter.NodeId) || voter.Incarnation == Guid.Empty)
                throw new InvalidDataException("A genesis voter must identify its node and disk incarnation.");
            if (!ids.Add(voter.NodeId) || !incarnations.Add(voter.Incarnation))
                throw new InvalidDataException("Cluster genesis repeats a voter identity or disk incarnation.");

            CheckAddress(voter.PeerAddress, Uri.UriSchemeHttps, null, addresses);
            CheckAddress(voter.NativeAddress, "tcp", Uri.UriSchemeHttps, addresses);
            CheckAddress(voter.RespAddress, "redis", "rediss", addresses);
        }

        return this with { Voters = Voters.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId)) };
    }

    internal GenesisVoter RequireVoter(string nodeId)
    {
        foreach (var voter in Voters)
        {
            if (string.Equals(voter.NodeId, nodeId, StringComparison.Ordinal))
                return voter;
        }

        throw new InvalidDataException("The local node is absent from the genesis manifest.");
    }

    private static void CheckAddress(Uri? address, string scheme, string? alternate, HashSet<(string Host, int Port)> addresses)
    {
        if (address is not { IsAbsoluteUri: true, Port: > 0 } ||
            address.AbsoluteUri.Length > MaximumAddressLength ||
            string.IsNullOrWhiteSpace(address.Host) ||
            !string.Equals(address.AbsolutePath, "/", StringComparison.Ordinal) ||
            !string.IsNullOrEmpty(address.UserInfo) ||
            !string.IsNullOrEmpty(address.Query) ||
            !string.IsNullOrEmpty(address.Fragment) ||
            (!string.Equals(address.Scheme, scheme, StringComparison.Ordinal) &&
             !string.Equals(address.Scheme, alternate, StringComparison.Ordinal)))
            throw new InvalidDataException("A genesis voter address must be a supported origin URI.");

        if (!addresses.Add((address.IdnHost.ToUpperInvariant(), address.Port)))
            throw new InvalidDataException("Genesis addresses must identify distinct listeners.");
    }

    private static bool IsValidNodeId(string? id)
    {
        if (string.IsNullOrWhiteSpace(id) || id.Length > MaximumIdLength || !RedisHashSlot.IsWellFormedUtf16(id))
            return false;

        foreach (var character in id)
        {
            if (char.IsControl(character))
                return false;
        }

        return true;
    }
}
