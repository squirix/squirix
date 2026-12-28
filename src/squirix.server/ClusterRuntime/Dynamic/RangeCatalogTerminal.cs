namespace Squirix.Server.ClusterRuntime.Dynamic;

internal readonly record struct RangeCatalogTerminal(RangeCatalogReservation Reservation, bool Refunded, ulong AppliedIndex, ulong Revision);
