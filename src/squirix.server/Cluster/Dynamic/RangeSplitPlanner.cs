using System;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Proposes geometry from one bounded window. Placement feasibility and the committed reservation remain separate gates.</summary>
internal static class RangeSplitPlanner
{
    private const int MinimumRequests = 100;
    private const int MaximumAgeMilliseconds = 20_000;
    private const int MaximumBins = 256;
    private const int MinimumHashes = 2;

    internal readonly record struct Sample(ulong Hash, long Weight);

    internal readonly record struct Request(
        Guid Cluster, ulong Revision, RangeRoute Parent, ulong Configuration,
        Guid Plan, Guid Attempt, Guid Left, Guid Right, long AgeMilliseconds, long CompletedRequests);

    internal enum Result
    {
        Unavailable,
        Planned,
        Stale,
        InvalidIdentity,
        InvalidSample,
        InsufficientSamples,
        Overflow,
        Indivisible,
        InsufficientHashes,
    }

    internal static Result Plan(CatalogCheckpoint state, Request request, ReadOnlySpan<Sample> samples, out RangeChange? change)
    {
        change = null;
        var parent = request.Parent;
        if (state.ClusterId != request.Cluster || state.Revision != request.Revision ||
            state.Ranges is not { Revision: > 0 } ranges || !ranges.Routes.AsSpan().Contains(parent) ||
            request.AgeMilliseconds is < 0 or > MaximumAgeMilliseconds)
            return Result.Stale;

        if (state.Revision == ulong.MaxValue || parent.Epoch == ulong.MaxValue)
            return Result.Overflow;

        if (request.Plan == Guid.Empty || request.Attempt == Guid.Empty || request.Configuration == 0 ||
            request.Left == Guid.Empty || request.Right == Guid.Empty || request.Left == request.Right ||
            request.Left == parent.Id || request.Right == parent.Id)
            return Result.InvalidIdentity;

        if (request.CompletedRequests < MinimumRequests || samples.IsEmpty)
            return Result.InsufficientSamples;
        if (samples.Length > MaximumBins)
            return Result.InvalidSample;
        foreach (var sample in samples)
        {
            if (sample.Weight <= 0 || sample.Hash < parent.Start || sample.Hash >= parent.End)
                return Result.InvalidSample;
        }

        Span<Sample> bins = stackalloc Sample[samples.Length];
        samples.CopyTo(bins);
        bins.Sort(static (a, b) => a.Hash.CompareTo(b.Hash));
        long total = 0;
        int count = 0;
        for (int i = 0; i < bins.Length; i++)
        {
            var sample = bins[i];
            if (sample.Weight > long.MaxValue - total)
                return Result.Overflow;
            total += sample.Weight;

            // Equal unsigned hashes cannot be separated, even when they represent different keys.
            if (count > 0 && bins[count - 1].Hash == sample.Hash)
                bins[count - 1] = sample with { Weight = bins[count - 1].Weight + sample.Weight };
            else
                bins[count++] = sample;
        }

        long prefix = 0;
        long best = long.MaxValue;
        ulong boundary = 0;
        for (int i = 0; i < count; i++)
        {
            if (bins[i].Weight > total / 2)
                return Result.Indivisible;

            // Minimize the heavier side of the weighted median. Ascending order breaks ties by unsigned boundary.
            if (i >= MinimumHashes && count - i >= MinimumHashes && Math.Max(prefix, total - prefix) < best)
            {
                best = Math.Max(prefix, total - prefix);
                boundary = bins[i].Hash;
            }

            prefix += bins[i].Weight;
        }

        if (best == long.MaxValue)
            return Result.InsufficientHashes;

        var left = parent with { Id = request.Left, End = boundary, Epoch = parent.Epoch + 1 };
        var right = parent with { Id = request.Right, Start = boundary, Epoch = parent.Epoch + 1 };
        var proposed = new RangeChange(request.Plan, request.Attempt, request.Configuration, request.Configuration, [parent], [left, right]);
        // Preview the pure reducer to reject conflicts, retired IDs, overlays and membership changes using the exact reservation rules.
        var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, request.Revision, proposed);
        if (RangeDecisionLedger.Apply(state, reserve, request.Revision + 1, 1).Revision == request.Revision)
            return Result.Unavailable;

        change = proposed;
        return Result.Planned;
    }
}
