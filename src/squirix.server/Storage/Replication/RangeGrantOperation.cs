using System;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>Last durable facts of an attempt, including retained terminal identities for duplicate suppression.</summary>
/// <param name="Attempt">The unique transfer attempt.</param>
/// <param name="Donor">The group supplying capacity.</param>
/// <param name="DonorRevision">The expected donor revision.</param>
/// <param name="Recipient">The group receiving capacity.</param>
/// <param name="RecipientRevision">The expected recipient revision.</param>
/// <param name="Units">The number of capacity units.</param>
/// <param name="Key">The occupied key, or null for unused capacity.</param>
/// <param name="Reservation">The catalog reservation.</param>
/// <param name="Freeze">The source freeze position.</param>
/// <param name="Debit">The debit position.</param>
/// <param name="Seal">The target seal position.</param>
/// <param name="Decision">The catalog decision position.</param>
/// <param name="Aborted">Whether the attempt was aborted.</param>
/// <param name="Settlement">The settlement position.</param>
/// <param name="Applied">The applied log boundary.</param>
internal sealed record RangeGrantOperation(
    Guid Attempt,
    Guid Donor,
    ulong DonorRevision,
    Guid Recipient,
    ulong RecipientRevision,
    int Units,
    string? Key,
    HandoffLogPosition Reservation,
    HandoffLogPosition? Freeze,
    HandoffLogPosition? Debit,
    HandoffLogPosition? Seal,
    HandoffLogPosition? Decision,
    bool Aborted,
    HandoffLogPosition? Settlement,
    HandoffLogPosition Applied)
{
    internal HandoffLogPosition? Refusal { get; init; }

    internal bool Settled => Settlement != null || (Aborted && Debit == null);
}
