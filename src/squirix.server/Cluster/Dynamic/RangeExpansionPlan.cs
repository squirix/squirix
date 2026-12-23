using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Proposes an equal-share expansion of an initial range map by one empty group.</summary>
internal static class RangeExpansionPlan
{
    internal static bool TryCreate(ReadOnlySpan<RangeRoute> sources, Guid target, out ImmutableArray<Move> moves)
    {
        moves = [];
        if (target == Guid.Empty || sources.Length is < 1 or > 256)
            return false;

        var space = RangeBoundaryCodec.EndOfSpace;
        var owners = new Guid[sources.Length + 1];
        owners[^1] = target;
        if (!CollectOwners(sources, owners))
            return false;

        // Guid.CompareTo compares the unsigned fields in the same order as ordinal N format.
        Array.Sort(owners);
        for (var i = 1; i < owners.Length; i++)
        {
            if (owners[i - 1] == owners[i])
                return false;
        }

        var share = space / uint.CreateChecked(owners.Length);
        var remainder = int.CreateChecked(space % uint.CreateChecked(owners.Length));
        var plan = ImmutableArray.CreateBuilder<Move>(sources.Length);
        foreach (var parent in sources)
        {
            var rank = Array.BinarySearch(owners, parent.Owner);
            var cut = parent.Start + share + (rank < remainder ? 1U : 0U);
            if (cut <= parent.Start || cut >= parent.End)
                return false;

            plan.Add(new Move(parent, checked((ulong)cut), target));
        }

        moves = plan.MoveToImmutable();
        return true;
    }

    private static bool CollectOwners(ReadOnlySpan<RangeRoute> sources, Guid[] owners)
    {
        var ids = new HashSet<Guid>();
        var space = RangeBoundaryCodec.EndOfSpace;
        var minimum = space / uint.CreateChecked(sources.Length);
        var maximum = minimum + (space % uint.CreateChecked(sources.Length) == 0 ? 0U : 1U);
        UInt128 cursor = 0;
        for (var i = 0; i < sources.Length; i++)
        {
            var parent = sources[i];
            if (parent.Id == Guid.Empty || !ids.Add(parent.Id) || parent.Owner == Guid.Empty ||
                parent.Epoch == 0 || parent.Epoch > ulong.MaxValue - 2 || parent.Start != cursor ||
                parent.End <= cursor || parent.End > space || parent.End - cursor < minimum || parent.End - cursor > maximum)
                return false;

            owners[i] = parent.Owner;
            cursor = parent.End;
        }

        return cursor == space;
    }

    /// <summary>
    /// Split each parent at Cut, then transfer only the right child. The caller must
    /// validate readiness and reserve each transition against the live catalog.
    /// </summary>
    /// <param name="Parent">The original range descriptor.</param>
    /// <param name="Cut">The boundary between the child ranges.</param>
    /// <param name="Target">The destination of the operation.</param>
    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct Move(RangeRoute Parent, ulong Cut, Guid Target);
}
