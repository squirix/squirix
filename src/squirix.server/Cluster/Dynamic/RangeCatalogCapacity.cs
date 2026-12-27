using System.Collections.Immutable;

namespace Squirix.Server.Cluster.Dynamic;

internal readonly record struct RangeCatalogCapacity(
    string Namespace,
    long Limit,
    ImmutableArray<RangeCatalogGrant> Grants,
    ImmutableArray<RangeCatalogReservation> Reservations,
    ImmutableArray<RangeCatalogTerminal> Terminals);
