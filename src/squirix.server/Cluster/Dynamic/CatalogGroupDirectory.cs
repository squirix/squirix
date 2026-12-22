using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Immutable catalog placement state before and after data-group readiness.</summary>
[Immutable]
internal sealed class CatalogGroupDirectory
{
    private readonly ImmutableDictionary<Guid, CatalogGroupPlacement> _groups;
    private readonly ImmutableHashSet<Guid> _operations;

    internal CatalogGroupDirectory(ImmutableArray<CatalogGroupPlacement> placements, CatalogMembership membership, ulong revision)
    {
        if (placements.IsDefault)
            throw new InvalidDataException("Catalog group placements are missing.");

        var groups = ImmutableDictionary.CreateBuilder<Guid, CatalogGroupPlacement>();
        var operations = ImmutableHashSet.CreateBuilder<Guid>();
        foreach (var placement in placements)
        {
            if (!IsValid(placement, membership, revision) || !groups.TryAdd(placement.Plan.GroupId, placement) || !operations.Add(placement.Plan.OperationId))
                throw new InvalidDataException("Catalog contains invalid or conflicting group placement.");

            foreach (var prior in placement.PriorLearners)
            {
                if (!operations.Add(prior.Plan.OperationId))
                    throw new InvalidDataException("Catalog repeats a completed learner assignment.");
            }

            if (placement.Learner is { } learner && !operations.Add(learner.Plan.OperationId))
                throw new InvalidDataException("Catalog repeats a learner assignment operation.");
        }

        Placements = placements;
        _groups = groups.ToImmutable();
        _operations = operations.ToImmutable();
    }

    internal ImmutableArray<CatalogGroupPlacement> Placements { get; }

    internal string StorageIdFor(Guid groupId) => _groups[groupId].StorageId;

    internal CatalogGroupPlan? FindPlan(Guid groupId) => FindPlacement(groupId)?.Plan;

    internal CatalogGroupPlacement? FindPlacement(Guid groupId) =>
        _groups.TryGetValue(groupId, out var placement) ? placement : null;

    internal bool HasProof(Guid groupId) =>
        _groups.TryGetValue(groupId, out var placement) && placement.Proof != null;

    internal CatalogGroupDirectory Declare(CatalogGroupPlan plan, CatalogMembership membership, ulong revision) =>
        !_groups.ContainsKey(plan.GroupId) && !_operations.Contains(plan.OperationId) && plan.IsValid(membership)
            ? new CatalogGroupDirectory(Placements.Add(new CatalogGroupPlacement(plan, revision, null, 0)), membership, revision)
            : this;

    internal CatalogGroupDirectory MarkReady(CatalogGroupProof proof, CatalogMembership membership, ulong revision)
    {
        if (!_groups.TryGetValue(proof.GroupId, out var placement) || placement.Proof != null || !proof.Matches(placement.Plan))
            return this;

        var ready = placement with { Proof = proof, ReadyRevision = revision };
        return new CatalogGroupDirectory(Placements.Replace(placement, ready), membership, revision);
    }

    internal CatalogGroupDirectory AssignLearner(CatalogLearnerPlan plan, CatalogMembership membership, ulong revision)
    {
        if (!_groups.TryGetValue(plan.GroupId, out var placement) || !placement.CanAssign(plan, membership) ||
            revision <= (placement.Learner?.PromotionRevision ?? placement.ReadyRevision) ||
            _operations.Contains(plan.OperationId))
            return this;

        var assigned = placement with
        {
            PriorLearners = placement.Learner == null ? placement.PriorLearners : placement.PriorLearners.Add(placement.Learner),
            Learner = new CatalogLearnerAssignment(plan, revision),
        };
        return new CatalogGroupDirectory(Placements.Replace(placement, assigned), membership, revision);
    }

    internal CatalogGroupDirectory RecordLearnerProof(CatalogLearnerProof proof, CatalogMembership membership, ulong revision)
    {
        if (!_groups.TryGetValue(proof.GroupId, out var placement) || placement.Learner is not { Proof: null } learner ||
            revision <= learner.Revision || !proof.Matches(learner.Plan) || !placement.AcceptsProof(proof))
            return this;

        var verified = placement with { Learner = learner with { Proof = proof, ProofRevision = revision } };
        return new CatalogGroupDirectory(Placements.Replace(placement, verified), membership, revision);
    }

    internal CatalogGroupDirectory RecordLearnerPromotion(CatalogLearnerPromotion promotion, CatalogMembership membership, ulong revision)
    {
        if (!_groups.TryGetValue(promotion.GroupId, out var placement) || placement.Learner is not { Promotion: null } learner ||
            revision <= learner.ProofRevision || !promotion.Matches(learner))
            return this;

        var finalized = placement with { Learner = learner with { Promotion = promotion, PromotionRevision = revision } };
        return new CatalogGroupDirectory(Placements.Replace(placement, finalized), membership, revision);
    }

    internal CatalogSlotMap? CreateInitialMap(ImmutableArray<Guid> owners, ulong revision)
    {
        if (owners.IsDefaultOrEmpty || owners.Length > RedisHashSlot.Count)
            return null;

        var sorted = owners.Sort();
        var (width, remainder) = Math.DivRem(RedisHashSlot.Count, sorted.Length);
        var ranges = ImmutableArray.CreateBuilder<CatalogSlotRange>(sorted.Length);
        var start = 0;
        for (var i = 0; i < sorted.Length; i++)
        {
            var owner = sorted[i];
            if (!IsReady(owner, revision) || (i > 0 && owner == sorted[i - 1]))
                return null;

            var size = width + (i < remainder ? 1 : 0);
            ranges.Add(new CatalogSlotRange(start, start + size, owner, 1));
            start += size;
        }

        return new CatalogSlotMap(revision, ranges.MoveToImmutable());
    }

    internal void Validate(CatalogMembership membership, ulong revision)
    {
        foreach (var placement in Placements)
        {
            if (!IsValid(placement, membership, revision))
                throw new InvalidDataException("Catalog contains a group placement outside the checkpoint's committed state.");
        }
    }

    internal void ValidateSlots(CatalogSlotMap slots)
    {
        foreach (var range in slots.Ranges)
        {
            if (!IsReady(range.GroupId, slots.Revision))
                throw new InvalidDataException("A serving slot owner was not admitted as a ready data group.");
        }
    }

    internal void ValidateFirstAfter(ulong previousRevision)
    {
        foreach (var placement in Placements)
        {
            if (placement.DeclaringRevision <= previousRevision)
                throw new InvalidDataException("Catalog checkpoint introduced a group at an earlier catalog revision.");
        }
    }

    internal void ValidateSuccessor(CatalogGroupDirectory next, ulong previousRevision)
    {
        foreach (var placement in Placements)
        {
            if (!next._groups.TryGetValue(placement.Plan.GroupId, out var recovered) || !IsSuccessor(placement, recovered, previousRevision))
                throw new InvalidDataException("Catalog checkpoint changed or discarded a previous group authorization.");
        }

        foreach (var placement in next.Placements)
        {
            if (placement.DeclaringRevision <= previousRevision && !_groups.ContainsKey(placement.Plan.GroupId))
                throw new InvalidDataException("Catalog checkpoint introduced a group at an earlier catalog revision.");
        }
    }

    private static bool IsValid(CatalogGroupPlacement placement, CatalogMembership membership, ulong revision) =>
        placement?.Plan is { } plan && plan.IsValid(membership) &&
        placement.DeclaringRevision > 0 && placement.DeclaringRevision <= revision &&
        (placement.Proof == null
            ? placement.ReadyRevision == 0
            : placement.ReadyRevision > placement.DeclaringRevision && placement.ReadyRevision <= revision && placement.Proof.Matches(plan)) &&
        placement.ValidHistory(membership, revision);

    private static bool IsSuccessor(CatalogGroupPlacement current, CatalogGroupPlacement next, ulong previousRevision) =>
        current.DeclaringRevision == next.DeclaringRevision && current.Plan.Matches(next.Plan) &&
        current.RetainsHistory(next, previousRevision) &&
        (current.Proof == null
            ? next.Proof == null || next.ReadyRevision > previousRevision
            : current.Proof == next.Proof && current.ReadyRevision == next.ReadyRevision);

    private bool IsReady(Guid id, ulong revision) =>
        _groups.TryGetValue(id, out var placement) && placement.Proof != null && placement.ReadyRevision < revision;
}
