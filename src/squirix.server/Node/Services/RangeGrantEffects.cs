using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>A debit is irreversible. Only a committed refusal authorizes a catalog abort.</summary>
internal static class RangeGrantEffects
{
    internal static bool MatchesCatalog(RangeGroupImage image, CatalogCheckpoint? state)
    {
        var local = new Dictionary<Guid, (string Cache, RangeGrantOperation Move)>();
        foreach (var grant in image.Grants)
        {
            foreach (var move in grant.History)
            {
                if (image.Quota != null && move.Key != null)
                    return false;
                if (move.Key == null && !local.TryAdd(move.Attempt, (grant.Cache, move)))
                    return false;
            }
        }

        if (state?.Ranges == null)
            return local.Count == 0;
        foreach (var proof in state.Ranges.Metadata.GrantDecisions)
        {
            var intent = proof.Intent;
            bool donor = image.Group == intent.Donor;
            if (!donor && image.Group != intent.Recipient)
                continue;

            var required = donor ? proof.DonorResult : proof.Credit;
            if (!local.Remove(intent.Attempt, out var saved))
            {
                if (required is { } position && image.Applied.Index >= position.Index)
                    return false;
                continue;
            }

            var move = saved.Move;
            if (state.ClusterId != image.Cluster || saved.Cache != intent.Cache || !Bound(move, proof) ||
                image.Configuration < (donor ? intent.DonorConfiguration : intent.RecipientConfiguration))
                return false;

            if (donor)
            {
                if ((move.Debit ?? move.Refusal) is not { } result ||
                    (proof.DonorResult != null && (result != proof.DonorResult || proof.Aborted != (move.Refusal != null))))
                    return false;

                if (move.Settled)
                {
                    if (move.Decision == null || move.Decision != proof.Decision || move.Aborted != proof.Aborted ||
                        move.Settlement != proof.Credit || (proof.Released != null && proof.Released != move.Applied))
                        return false;
                }
                else if (move.Applied != result || move.Decision != null ||
                    (proof.Released is { } released && image.Applied.Index >= released.Index))
                    return false;
            }
            else if (proof.Aborted || proof.Decision == null || proof.Decision != move.Decision ||
                move.Aborted || move.Refusal != null || move.Debit != proof.DonorResult ||
                move.Settlement != move.Applied || (proof.Credit != null && proof.Credit != move.Applied))
                return false;
        }

        return local.Count == 0;
    }

    internal static RangeGrantResult? Result(RangeGroupImage image, RangeGrantDecision proof)
    {
        foreach (var grant in image.Grants)
        {
            foreach (var move in grant.History)
            {
                if (move.Attempt != proof.Intent.Attempt)
                    continue;
                if (grant.Cache != proof.Intent.Cache || !Bound(move, proof) || proof.NextGroup != image.Group)
                    throw Invalid();

                if (proof.Decision == null)
                    return new(move.Attempt, image.Group, move.Debit ?? move.Refusal ?? throw Invalid(), move.Refusal != null);

                if (proof.DonorResult != (move.Debit ?? move.Refusal) || proof.Aborted != (move.Refusal != null))
                    throw Invalid();
                if (image.Group == proof.Intent.Donor && !move.Settled)
                    return null;
                if (move.Decision != proof.Decision || move.Aborted != proof.Aborted ||
                    move.Settlement != (image.Group == proof.Intent.Donor ? proof.Credit : move.Applied))
                    throw Invalid();
                return new(move.Attempt, image.Group, move.Applied, move.Refusal != null);
            }
        }

        return null;
    }

    internal static RangeGrantRecord Prepare(RangeGroupImage image, RangeGrantDecision proof, HandoffLogPosition position)
    {
        var intent = proof.Intent;
        var grant = Materialize(image, intent.Cache, out _, out _);
        bool refused = proof.Decision == null ? intent.Units > grant.Effective - grant.Charged : proof.Aborted;
        return new RangeGrantRecord(image.Cluster, proof, refused, position);
    }

    internal static RangeServingPrefix Apply(RangeServingPrefix prefix, RangeGrantRecord item)
    {
        item.Validate();
        var image = prefix.Image;
        var proof = item.Proof;
        var intent = proof.Intent;
        var replay = prefix.ForkReplay();
        if (!replay.Matches(image) || replay.Pins(image.Applied.Index) || image.Cluster != item.Cluster ||
            image.Configuration != item.Configuration || image.Group != item.Group ||
            item.Position.Index != image.Applied.Index + 1 || !item.Position.Follows(image.Applied) || Result(image, proof) != null)
            throw Invalid();

        var grant = Materialize(image, intent.Cache, out var grants, out int index);
        if (intent.Units > grant.Capacity)
            throw Invalid();
        var history = grant.History;
        var effective = grant.Effective;
        var donor = image.Group == intent.Donor;
        if (donor && proof.Decision != null)
        {
            if ((ulong)history.Length != intent.DonorRevision + 1 || !Bound(history[^1], proof) ||
                history[^1].Settled || (history[^1].Debit ?? history[^1].Refusal) != proof.DonorResult ||
                (history[^1].Refusal != null) != proof.Aborted)
                throw Invalid();

            history = (RangeGrantOperation[])history.Clone();
            history[^1] = history[^1] with
            {
                Applied = item.Position, Decision = proof.Decision, Aborted = proof.Aborted, Settlement = proof.Credit,
            };
        }
        else
        {
            if ((ulong)history.Length != (donor ? intent.DonorRevision : intent.RecipientRevision) ||
                (history.Length != 0 && (!history[^1].Settled || !proof.Reservation.Follows(history[^1].Decision!.Value))))
                throw Invalid();

            if (donor)
            {
                if (item.Refused != (grant.Effective - grant.Charged < intent.Units))
                    throw Invalid();
                if (!item.Refused)
                    effective -= intent.Units;
            }
            else
            {
                if (intent.Units > grant.Capacity - effective)
                    throw Invalid();
                effective += intent.Units;
            }

            var operation = new RangeGrantOperation(intent.Attempt, intent.Donor, intent.DonorRevision,
                intent.Recipient, intent.RecipientRevision, intent.Units, null, proof.Reservation, null,
                donor ? item.Refused ? null : item.Position : proof.DonorResult, null, proof.Decision, false,
                donor ? null : item.Position, item.Position)
            {
                Refusal = item.Refused ? item.Position : null,
            };
            history = [.. history, operation];
        }

        grants[index] = grant with { History = history, Effective = effective };
        replay.CompletePrefix(item.Position);
        return new RangeServingPrefix(image with { Applied = item.Position, Grants = grants }, replay);
    }

    private static RangeGrantState Materialize(RangeGroupImage image, string cache, out RangeGrantState[] grants, out int index)
    {
        if (image.Quota is not { Limit: > 0 } quota)
            throw Invalid();

        grants = (RangeGrantState[])quota.Materialize(image, cache).Grants.Clone();
        for (index = 0; index < grants.Length; index++)
            if (grants[index].Cache == cache)
                return grants[index];
        throw Invalid();
    }

    private static bool Bound(RangeGrantOperation move, RangeGrantDecision proof) =>
        move.Attempt == proof.Intent.Attempt && move.Key == null && move.Reservation == proof.Reservation &&
        move.Donor == proof.Intent.Donor && move.Recipient == proof.Intent.Recipient && move.Units == proof.Intent.Units &&
        move.DonorRevision == proof.Intent.DonorRevision && move.RecipientRevision == proof.Intent.RecipientRevision;

    private static InvalidDataException Invalid() => new("Grant result contradicts the applied capacity and reservation.");
}
