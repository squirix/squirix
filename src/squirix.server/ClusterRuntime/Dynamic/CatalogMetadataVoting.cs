using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Published peer identities from an applied metadata voting record.</summary>
/// <param name="Index">The committed Raft position of the configuration.</param>
/// <param name="Term">The term at the committed position.</param>
/// <param name="Voters">The union of active voter identities, in Raft slot order.</param>
/// <param name="Digest">The digest of the complete configuration record, including its voter masks.</param>
[Immutable]
internal sealed record CatalogMetadataVoting(ulong Index, ulong Term, ImmutableArray<string> Voters, string Digest)
{
    internal bool IsJoint => Voters.Length is 4 or 6;

    internal int StableCount => IsJoint ? Voters.Length - 1 : Voters.Length;

    internal static void ValidateSuccessor(CatalogMetadataVoting? current, CatalogMetadataVoting? next, ulong revision)
    {
        if (current == null)
        {
            if (next?.Index <= revision)
                throw new InvalidDataException("Catalog checkpoint introduced earlier metadata voters.");

            return;
        }

        if (next == null || next.StableCount != current.StableCount || next.Term < current.Term || (next.Index <= revision && !current.SameConfiguration(next)))
            throw new InvalidDataException("Catalog checkpoint changed or lost confirmed metadata voters.");
    }

    internal bool CanVote(string nodeId) => Voters.AsSpan().Contains(nodeId);

    internal bool SameConfiguration(CatalogMetadataVoting other) => other.Index == Index && other.Term == Term && string.Equals(other.Digest, Digest, StringComparison.Ordinal) &&
                                                                    other.Voters.AsSpan().SequenceEqual(Voters.AsSpan());

    internal void Validate(CatalogMembership? membership, ulong revision)
    {
        if (membership == null || Index <= 1 || Index > revision || Term == 0 || !IsDigest(Digest) || Voters.IsDefault ||
            StableCount is not (3 or 5))
            throw new InvalidDataException("Catalog checkpoint metadata quorum disagrees with its committed revision.");

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var voter in Voters)
        {
            if (string.IsNullOrEmpty(voter) || !membership.Contains(voter) || !seen.Add(voter))
                throw new InvalidDataException("Catalog checkpoint metadata voting contains an invalid identity.");
        }
    }

    private static bool IsDigest(string? digest)
    {
        if (digest is not { Length: 64 })
            return false;

        foreach (var character in digest)
        {
            if (!char.IsAsciiHexDigitUpper(character))
                return false;
        }

        return true;
    }
}
