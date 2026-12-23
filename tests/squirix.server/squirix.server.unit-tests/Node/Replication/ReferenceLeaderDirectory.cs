using System;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Independent reference model of ephemeral routing hints. A hit grants no read, write or voting authority.</summary>
internal sealed class ReferenceLeaderDirectory
{
    private readonly CatalogCheckpoint _catalog;
    private readonly ImmutableDictionary<Guid, Observation> _observations;

    private ReferenceLeaderDirectory(CatalogCheckpoint catalog, ImmutableDictionary<Guid, Observation> observations)
    {
        _catalog = catalog;
        _observations = observations;
    }

    internal static ReferenceLeaderDirectory Create(CatalogCheckpoint checkpoint)
    {
        checkpoint.Validate();
        return checkpoint.Membership == null
            ? throw new InvalidDataException("A range leader directory requires catalog membership.")
            : new ReferenceLeaderDirectory(checkpoint, []);
    }

    internal ReferenceLeaderDirectory Refresh(CatalogCheckpoint checkpoint)
    {
        checkpoint.Validate();
        _catalog.ValidateSuccessor(checkpoint);
        var next = _observations.ToBuilder();
        foreach (var pair in _observations)
        {
            if (RangeGroupLifecycle.IsRetired(checkpoint, pair.Key) || checkpoint.Groups?.FindPlacement(pair.Key) is not { Proof: not null } placement)
                _ = next.Remove(pair.Key);
            else if (pair.Value.Hint is { } hint && !Matches(checkpoint, placement, in hint))
                next[pair.Key] = new Observation(pair.Value.Term, null, false);
        }

        return new ReferenceLeaderDirectory(checkpoint, next.ToImmutable());
    }

    internal ReferenceLeaderDirectory Observe(ReferenceLeaderHint hint)
    {
        if (hint.Cluster != _catalog.ClusterId || _catalog.Groups?.FindPlacement(hint.Group) is not { Proof: not null } placement ||
            !Matches(_catalog, placement, in hint))
            return this;

        // Always resolve addresses from admitted membership, never from a caller-owned hint.
        hint = hint with { Node = _catalog.Membership!.FindNode(hint.Node.NodeId)! };
        if (_observations.TryGetValue(hint.Group, out var previous))
        {
            if (hint.Term < previous.Term || previous.Hint == hint)
                return this;

            if (hint.Term == previous.Term && (previous.Hint != null || previous.Conflicting))
                return Record(hint.Group, new Observation(hint.Term, null, true));
        }

        return Record(hint.Group, new Observation(hint.Term, hint, false));
    }

    /// <summary>Only the authenticated Raft observer supplies a term without a known leader.</summary>
    /// <param name="group">The replica group.</param>
    /// <param name="term">The Raft term observed for the group.</param>
    /// <returns>The directory reflecting the observed term.</returns>
    internal ReferenceLeaderDirectory ObserveTerm(Guid group, ulong term)
    {
        var ignore = term == 0 || RangeGroupLifecycle.IsRetired(_catalog, group) || _catalog.Groups?.HasProof(group) != true ||
            (_observations.TryGetValue(group, out var previous) && previous.Term >= term);
        return ignore ? this : Record(group, new Observation(term, null, false));
    }

    internal bool TryGet(Guid group, out ReferenceLeaderHint hint)
    {
        if (_observations.TryGetValue(group, out var observation) && observation.Hint is { } found)
        {
            hint = found;
            return true;
        }

        hint = default;
        return false;
    }

    private static bool Matches(CatalogCheckpoint catalog, CatalogGroupPlacement placement, in ReferenceLeaderHint hint)
    {
        var promotion = placement.EffectivePromotion;
        var proof = placement.Proof!;
        return !RangeGroupLifecycle.IsRetired(catalog, hint.Group) && hint.Term >= (promotion?.ConfigurationTerm ?? proof.Term) &&
               hint.Configuration == (promotion?.ConfigurationIndex ?? proof.ConfigurationIndex) &&
               hint.Node is { NodeId.Length: > 0 } &&
               placement.EffectiveVoters.AsSpan().Contains(hint.Node.NodeId) &&
               catalog.Membership?.FindNode(hint.Node.NodeId) == hint.Node;
    }

    private ReferenceLeaderDirectory Record(Guid group, in Observation observation) =>
        new(_catalog, _observations.SetItem(group, observation));

    private readonly record struct Observation(ulong Term, ReferenceLeaderHint? Hint, bool Conflicting);
}
