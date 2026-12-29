using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Terminal record retaining the original request and its ordered replacement proofs.</summary>
/// <param name="Removal">Committed evacuation plan.</param>
/// <param name="Revision">Catalog position permanently excluding the volume.</param>
internal sealed record CatalogRetirement(CatalogRemoval Removal, ulong Revision)
{
    internal static ImmutableHashSet<string> Index(CatalogMembership membership, bool rangeFormat)
    {
        var nodes = ImmutableHashSet.CreateBuilder<string>(StringComparer.Ordinal);
        var operations = new HashSet<Guid>();
        var previous = 0UL;
        foreach (var item in membership.Retirements)
        {
            if (!rangeFormat || item?.Removal?.Request is not { } request || request.ClusterId != membership.ClusterId ||
                request.OperationId == Guid.Empty || !operations.Add(request.OperationId) || !CatalogNodeIdentity.IsValidNodeId(request.NodeId) ||
                !nodes.Add(request.NodeId) || membership.HistoricalAdmission(request.NodeId) is not { } admission || admission.Node.Incarnation != request.Incarnation ||
                item.Removal.Revision <= Math.Max(previous, admission.Revision) || item.Revision <= item.Removal.Revision || item.Revision > membership.Revision)
                throw new InvalidDataException("Invalid terminal node removal history.");

            previous = item.Revision;
        }

        return nodes.ToImmutable();
    }

    internal static void ValidateSuccessor(ImmutableArray<CatalogRetirement> prior, ImmutableArray<CatalogRetirement> next, ulong previous)
    {
        if (next.Length < prior.Length || (next.Length > prior.Length && next[prior.Length].Revision <= previous))
            throw new InvalidDataException("Catalog lost or backdated a node retirement.");

        for (var i = 0; i < prior.Length; i++)
        {
            if (prior[i].Revision != next[i].Revision || !prior[i].Removal.SameAs(next[i].Removal))
                throw new InvalidDataException("Catalog changed a terminal node removal.");
        }
    }

    internal void Validate(CatalogCheckpoint state)
    {
        if (state.Ranges == null || state.Groups == null || !Removal.CompletedBefore(state, Revision))
            throw new InvalidDataException("A retired node lacks committed replacements or still participates in the cluster.");
    }
}
