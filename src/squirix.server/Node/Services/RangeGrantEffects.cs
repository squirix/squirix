using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>A debit is irreversible. Only a committed refusal authorizes a catalog abort.</summary>
internal static class RangeGrantEffects
{
    internal static RangeServingPrefix Apply(RangeServingPrefix prefix, RangeGrantRecord item)
    {
        item.Validate();
        var image = prefix.Image;
        var proof = item.Proof;
        var intent = proof.Intent;
        var replay = prefix.ForkReplay();
        if (!replay.Matches(image) || replay.Pins(image.Applied.Index) || image.Cluster != item.Cluster || image.Configuration != item.Configuration || image.Group != item.Group ||
            item.Position.Index != image.Applied.Index + 1 || !item.Position.Follows(image.Applied) || Result(image, proof) != null)
            throw Invalid();

        var grant = Materialize(image, intent.Cache, out var grants, out var index);
        if (intent.Units > grant.Capacity)
            throw Invalid();
        var history = grant.History;
        var effective = grant.Effective;
        var donor = image.Group == intent.Donor;
        if (donor && proof.Decision != null)
        {
            history = Settle(history, item);
        }
        else
        {
            ValidateRevision(history, proof, donor);
            effective = ApplyCapacity(grant, item, donor);
            var operation = CreateOperation(item, donor);
            history = [.. history, operation];
        }

        grants[index] = grant with { History = history, Effective = effective };
        replay.CompletePrefix(item.Position);
        return new RangeServingPrefix(image with { Applied = item.Position, Grants = grants }, replay);
    }

    internal static bool MatchesCatalog(RangeGroupImage image, CatalogCheckpoint? state)
    {
        var local = new Dictionary<Guid, (string Cache, RangeGrantOperation Move)>();
        foreach (var grant in image.Grants)
            foreach (var move in grant.History)
            {
                if (image.Quota != null && move.Key != null)
                    return false;
                if (move.Key == null && !local.TryAdd(move.Attempt, (grant.Cache, move)))
                    return false;
            }

        if (state?.Ranges == null)
            return local.Count == 0;
        foreach (var proof in state.Ranges.Metadata.GrantDecisions)
        {
            if (!MatchesProof(image, state, proof, local))
                return false;
        }

        return local.Count == 0;
    }

    internal static RangeGrantRecord Prepare(RangeGroupImage image, RangeGrantDecision proof, HandoffLogPosition position)
    {
        var intent = proof.Intent;
        var grant = Materialize(image, intent.Cache, out _, out _);
        var refused = proof.Decision == null ? intent.Units > grant.Effective - grant.Charged : proof.Aborted;
        return new RangeGrantRecord(image.Cluster, proof, refused, position);
    }

    internal static RangeGrantResult? Result(RangeGroupImage image, RangeGrantDecision proof)
    {
        foreach (var grant in image.Grants)
            foreach (var move in grant.History)
            {
                if (move.Attempt != proof.Intent.Attempt)
                    continue;
                return ReadResult(image, proof, grant.Cache, move);
            }

        return null;
    }

    private static int ApplyCapacity(RangeGrantState grant, RangeGrantRecord item, bool donor)
    {
        var intent = item.Proof.Intent;
        var effective = grant.Effective;
        if (donor)
        {
            if (item.Refused != grant.Effective - grant.Charged < intent.Units)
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

        return effective;
    }

    private static bool Bound(RangeGrantOperation move, RangeGrantDecision proof) => move.Attempt == proof.Intent.Attempt && move.Key == null &&
                                                                                     move.Reservation == proof.Reservation && move.Donor == proof.Intent.Donor &&
                                                                                     move.Recipient == proof.Intent.Recipient && move.Units == proof.Intent.Units &&
                                                                                     move.DonorRevision == proof.Intent.DonorRevision &&
                                                                                     move.RecipientRevision == proof.Intent.RecipientRevision;

    private static RangeGrantOperation CreateOperation(RangeGrantRecord item, bool donor)
    {
        var proof = item.Proof;
        var intent = proof.Intent;
        return new RangeGrantOperation(
            intent.Attempt,
            intent.Donor,
            intent.DonorRevision,
            intent.Recipient,
            intent.RecipientRevision,
            intent.Units,
            null,
            proof.Reservation,
            null,
            donor ? DonorDebit(item) : proof.DonorResult,
            null,
            proof.Decision,
            false,
            donor ? null : item.Position,
            item.Position)
        {
            Refusal = item.Refused ? item.Position : null,
        };
    }

    private static HandoffLogPosition? DonorDebit(RangeGrantRecord item) => item.Refused ? null : item.Position;

    private static InvalidDataException Invalid() => new("Grant result contradicts the applied capacity and reservation.");

    private static bool MatchesDonor(RangeGroupImage image, RangeGrantOperation move, RangeGrantDecision proof)
    {
        return (move.Debit ?? move.Refusal) is { } result && (proof.DonorResult == null || (result == proof.DonorResult && proof.Aborted == (move.Refusal != null))) &&
               MatchesSettlement(image, move, proof, result);
    }

    private static bool MatchesProof(RangeGroupImage image, CatalogCheckpoint state, RangeGrantDecision proof, Dictionary<Guid, (string Cache, RangeGrantOperation Move)> local)
    {
        var intent = proof.Intent;
        var donor = image.Group == intent.Donor;
        if (!donor && image.Group != intent.Recipient)
            return true;

        var required = donor ? proof.DonorResult : proof.Credit;
        if (!local.Remove(intent.Attempt, out var saved))
            return required is not { } position || image.Applied.Index < position.Index;

        var move = saved.Move;
        var matches = state.ClusterId == image.Cluster && string.Equals(saved.Cache, intent.Cache, StringComparison.Ordinal) && Bound(move, proof) &&
                      image.Configuration >= (donor ? intent.DonorConfiguration : intent.RecipientConfiguration);
        return matches && (donor ? MatchesDonor(image, move, proof) : MatchesRecipient(move, proof));
    }

    private static bool MatchesRecipient(RangeGrantOperation move, RangeGrantDecision proof) => proof is { Aborted: false, Decision: not null } &&
                                                                                                proof.Decision == move.Decision && move is { Aborted: false, Refusal: null } &&
                                                                                                move.Debit == proof.DonorResult && move.Settlement == move.Applied &&
                                                                                                (proof.Credit == null || proof.Credit == move.Applied);

    private static bool MatchesSettlement(RangeGroupImage image, RangeGrantOperation move, RangeGrantDecision proof, HandoffLogPosition result)
    {
        return move.Settled
            ? move.Decision != null && move.Decision == proof.Decision && move.Aborted == proof.Aborted && move.Settlement == proof.Credit &&
              (proof.Released == null || proof.Released == move.Applied)
            : move.Applied == result && move.Decision == null && (proof.Released is not { } released || image.Applied.Index < released.Index);
    }

    private static RangeGrantState Materialize(RangeGroupImage image, string cache, out RangeGrantState[] grants, out int index)
    {
        if (image.Quota is not { Limit: > 0 } quota)
            throw Invalid();

        grants = quota.Materialize(image, cache).Grants[..];
        for (index = 0; index < grants.Length; index++)
        {
            if (string.Equals(grants[index].Cache, cache, StringComparison.Ordinal))
                return grants[index];
        }

        throw Invalid();
    }

    private static RangeGrantResult? ReadResult(RangeGroupImage image, RangeGrantDecision proof, string cache, RangeGrantOperation move)
    {
        if (!string.Equals(cache, proof.Intent.Cache, StringComparison.Ordinal) || !Bound(move, proof) || proof.NextGroup != image.Group)
            throw Invalid();

        if (proof.Decision == null)
            return new RangeGrantResult(move.Attempt, image.Group, move.Debit ?? move.Refusal ?? ThrowHelper.Throw<HandoffLogPosition>(Invalid()), move.Refusal != null);

        if (proof.DonorResult != (move.Debit ?? move.Refusal) || proof.Aborted != (move.Refusal != null))
            throw Invalid();
        if (image.Group == proof.Intent.Donor && !move.Settled)
            return null;
        var inconsistent = move.Decision != proof.Decision || move.Aborted != proof.Aborted || move.Settlement != (image.Group == proof.Intent.Donor ? proof.Credit : move.Applied);
        return inconsistent ? throw Invalid() : new RangeGrantResult(move.Attempt, image.Group, move.Applied, move.Refusal != null);
    }

    private static RangeGrantOperation[] Settle(RangeGrantOperation[] history, RangeGrantRecord item)
    {
        var proof = item.Proof;
        var intent = proof.Intent;
        if (ulong.CreateChecked(history.Length) != intent.DonorRevision + 1 || !Bound(history[^1], proof) || history[^1].Settled ||
            (history[^1].Debit ?? history[^1].Refusal) != proof.DonorResult || history[^1].Refusal != null != proof.Aborted)
            throw Invalid();

        history = history[..];
        history[^1] = history[^1] with
        {
            Applied = item.Position,
            Decision = proof.Decision,
            Aborted = proof.Aborted,
            Settlement = proof.Credit,
        };
        return history;
    }

    private static void ValidateRevision(RangeGrantOperation[] history, RangeGrantDecision proof, bool donor)
    {
        var intent = proof.Intent;
        if (ulong.CreateChecked(history.Length) != (donor ? intent.DonorRevision : intent.RecipientRevision) ||
            (history.Length != 0 && (!history[^1].Settled || !proof.Reservation.Follows(history[^1].Decision!.Value))))
            throw Invalid();
    }
}
