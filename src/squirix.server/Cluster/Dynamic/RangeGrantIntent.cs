using System;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A catalog reservation for unused capacity, scoped to stable data configurations.</summary>
internal sealed record RangeGrantIntent(
    Guid Attempt, string Cache, Guid Donor, Guid Recipient, int Units,
    ulong DonorConfiguration, ulong RecipientConfiguration, ulong DonorRevision, ulong RecipientRevision);

/// <summary>Proof positions belong to their own logs. The catalog cannot mint credit by timing out.</summary>
internal sealed record RangeGrantDecision(
    RangeGrantIntent Intent, HandoffLogPosition Reservation,
    HandoffLogPosition? DonorResult = null, HandoffLogPosition? Decision = null, bool Aborted = false,
    HandoffLogPosition? Credit = null, HandoffLogPosition? Released = null)
{
    public ulong CreditedAt { get; init; }

    public ulong ClosedAt { get; init; }

    internal Guid NextGroup => Decision == null || Aborted || Credit != null ? Intent.Donor : Intent.Recipient;
}
