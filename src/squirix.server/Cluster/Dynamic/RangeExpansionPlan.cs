using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Proposes an equal-share expansion of an initial range map by one empty group.</summary>
internal static class RangeExpansionPlan
{
    // Split each parent at Cut, then transfer only the right child. The caller must
    // validate readiness and reserve each transition against the live catalog.
    internal readonly record struct Move(RangeRoute Parent, ulong Cut, Guid Target);

    internal static bool TryCreate(ReadOnlySpan<RangeRoute> sources, Guid target, out ImmutableArray<Move> moves)
    {
        moves = [];
        if (target == Guid.Empty || sources.Length is < 1 or > 256)
            return false;

        var ids = new HashSet<Guid>();
        var owners = new Guid[sources.Length + 1];
        owners[^1] = target;
        var space = RangeBoundaryCodec.EndOfSpace;
        var minimum = space / (uint)sources.Length;
        var maximum = minimum + (space % (uint)sources.Length == 0 ? 0U : 1U);
        UInt128 cursor = 0;
        for (int i = 0; i < sources.Length; i++)
        {
            var parent = sources[i];
            if (parent.Id == Guid.Empty || !ids.Add(parent.Id) || parent.Owner == Guid.Empty ||
                parent.Epoch == 0 || parent.Epoch > ulong.MaxValue - 2 || parent.Start != cursor ||
                parent.End <= cursor || parent.End > space || parent.End - cursor < minimum || parent.End - cursor > maximum)
                return false;

            owners[i] = parent.Owner;
            cursor = parent.End;
        }

        if (cursor != space)
            return false;

        // Guid.CompareTo compares the unsigned fields in the same order as ordinal N format.
        Array.Sort(owners);
        for (int i = 1; i < owners.Length; i++)
        {
            if (owners[i - 1] == owners[i])
                return false;
        }

        var share = space / (uint)owners.Length;
        var remainder = (int)(space % (uint)owners.Length);
        var plan = ImmutableArray.CreateBuilder<Move>(sources.Length);
        foreach (var parent in sources)
        {
            int rank = Array.BinarySearch(owners, parent.Owner);
            var cut = parent.Start + share + (rank < remainder ? 1U : 0U);
            if (cut <= parent.Start || cut >= parent.End)
                return false;

            plan.Add(new Move(parent, checked((ulong)cut), target));
        }

        moves = plan.MoveToImmutable();
        return true;
    }
}
