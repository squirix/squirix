namespace Squirix.Server.Cluster.Dynamic;

internal readonly record struct RangeCatalogTerminal(RangeCatalogReservation Reservation, bool Refunded, ulong AppliedIndex, ulong Revision);
