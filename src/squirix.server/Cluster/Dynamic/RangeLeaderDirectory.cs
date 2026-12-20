using System;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.Cluster.Dynamic;

internal readonly record struct RangeLeaderHint(Guid Cluster, Guid Group, ulong Configuration, ulong Term, CatalogNodeIdentity Node);

/// <summary>Ephemeral next-hop hints. A hit grants no read, write or voting authority.</summary>
internal sealed class RangeLeaderDirectory
{
    private readonly CatalogCheckpoint _catalog;
    private readonly ImmutableDictionary<Guid, Observation> _observations;

    private RangeLeaderDirectory(CatalogCheckpoint catalog, ImmutableDictionary<Guid, Observation> observations)
    {
        _catalog = catalog;
        _observations = observations;
    }

    internal static RangeLeaderDirectory Create(CatalogCheckpoint checkpoint)
    {
        checkpoint.Validate();
        if (checkpoint.Slots != null || checkpoint.Membership == null)
            throw new InvalidDataException("A range leader directory requires catalog membership.");

        return new RangeLeaderDirectory(checkpoint, ImmutableDictionary<Guid, Observation>.Empty);
    }

    internal RangeLeaderDirectory Refresh(CatalogCheckpoint checkpoint)
    {
        checkpoint.Validate();
        _catalog.ValidateSuccessor(checkpoint);
        var next = _observations.ToBuilder();
        foreach (var pair in _observations)
        {
            if (RangeGroupLifecycle.IsRetired(checkpoint, pair.Key) || checkpoint.Groups?.FindPlacement(pair.Key) is not { Proof: not null } placement)
                _ = next.Remove(pair.Key);
            else if (pair.Value.Hint is { } hint && !Matches(checkpoint, placement, hint))
                next[pair.Key] = new Observation(pair.Value.Term, null, false);
        }

        return new RangeLeaderDirectory(checkpoint, next.ToImmutable());
    }

    internal RangeLeaderDirectory Observe(RangeLeaderHint hint)
    {
        if (hint.Cluster != _catalog.ClusterId || _catalog.Groups?.FindPlacement(hint.Group) is not { Proof: not null } placement ||
            !Matches(_catalog, placement, hint))
            return this;

        // Always resolve addresses from admitted membership, never from a caller-owned hint.
        hint = hint with { Node = _catalog.Membership!.FindNode(hint.Node.NodeId)! };
        if (_observations.TryGetValue(hint.Group, out var previous))
        {
            if (hint.Term < previous.Term || previous.Hint == hint)
                return this;

            if (hint.Term == previous.Term && (previous.Hint.HasValue || previous.Conflicting))
                return Record(hint.Group, new Observation(hint.Term, null, true));
        }

        return Record(hint.Group, new Observation(hint.Term, hint, false));
    }

    // Only the authenticated Raft observer supplies a term without a known leader.
    internal RangeLeaderDirectory ObserveTerm(Guid group, ulong term)
    {
        if (term == 0 || RangeGroupLifecycle.IsRetired(_catalog, group) || _catalog.Groups?.HasProof(group) != true ||
            (_observations.TryGetValue(group, out var previous) && previous.Term >= term))
            return this;

        return Record(group, new Observation(term, null, false));
    }

    internal bool TryGet(Guid group, out RangeLeaderHint hint)
    {
        if (_observations.TryGetValue(group, out var observation) && observation.Hint is { } found)
        {
            hint = found;
            return true;
        }

        hint = default;
        return false;
    }

    private static bool Matches(CatalogCheckpoint catalog, CatalogGroupPlacement placement, RangeLeaderHint hint)
    {
        var promotion = placement.EffectivePromotion;
        var proof = placement.Proof!;
        return !RangeGroupLifecycle.IsRetired(catalog, hint.Group) && hint.Term >= (promotion?.ConfigurationTerm ?? proof.Term) &&
               hint.Configuration == (promotion?.ConfigurationIndex ?? proof.ConfigurationIndex) &&
               hint.Node is { NodeId.Length: > 0 } &&
               placement.EffectiveVoters.AsSpan().Contains(hint.Node.NodeId) &&
               catalog.Membership?.FindNode(hint.Node.NodeId) == hint.Node;
    }

    private RangeLeaderDirectory Record(Guid group, Observation observation) =>
        new(_catalog, _observations.SetItem(group, observation));

    private readonly record struct Observation(ulong Term, RangeLeaderHint? Hint, bool Conflicting);
}
