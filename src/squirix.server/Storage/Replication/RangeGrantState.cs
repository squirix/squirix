using System.Collections.Immutable;

namespace Squirix.Server.Storage.Replication;

/// <summary>One configured namespace. Effective includes live charges and excludes debited units in transit.</summary>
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
