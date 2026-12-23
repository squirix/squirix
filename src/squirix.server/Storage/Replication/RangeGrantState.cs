using System.Collections.Immutable;

namespace Squirix.Server.Storage.Replication;

/// <summary>One configured namespace. Effective includes live charges and excludes debited units in transit.</summary>
/// <param name="Cache">The namespace name.</param>
/// <param name="Configuration">The committed configuration revision.</param>
/// <param name="Capacity">The namespace capacity.</param>
/// <param name="Initial">The initial allocation for this group.</param>
/// <param name="Effective">The current allocation.</param>
/// <param name="Charged">The number of charged keys.</param>
/// <param name="History">The ordered participant history.</param>
internal sealed record RangeGrantState(
    string Cache,
    ulong Configuration,
    int Capacity,
    int Initial,
    int Effective,
    int Charged,
    RangeGrantOperation[] History)
{
    internal RangeOccupiedMove[] Occupied { get; init; } = [];

    internal ImmutableSortedSet<string> Keys { get; init; } = ImmutableSortedSet.Create(RangeChargedKeys.Order);
}
