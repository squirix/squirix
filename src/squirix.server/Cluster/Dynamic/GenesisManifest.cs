using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Canonical immutable cluster identity shared by the initial metadata voters.</summary>
/// <param name="Version">The genesis record version.</param>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Voters">The initial metadata voters.</param>
[Immutable]
internal sealed record GenesisManifest(int Version, Guid ClusterId, ImmutableArray<CatalogNodeIdentity> Voters)
{
    internal const int CurrentVersion = 1;
    private const int MetadataVoters = 3;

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
            if (voter == null)
                throw new InvalidDataException("Cluster genesis contains a missing voter.");

            voter.ValidateAddresses(addresses);
            if (!ids.Add(voter.NodeId) || !incarnations.Add(voter.Incarnation))
                throw new InvalidDataException("Cluster genesis repeats a voter identity or disk incarnation.");
        }

        return this with { Voters = Voters.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId)) };
    }

    internal CatalogNodeIdentity RequireVoter(string nodeId)
    {
        foreach (var voter in Voters)
        {
            if (string.Equals(voter.NodeId, nodeId, StringComparison.Ordinal))
                return voter;
        }

        throw new InvalidDataException("The local node is absent from the genesis manifest.");
    }
}
