using System;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>Last durable facts of an attempt, including retained terminal identities for duplicate suppression.</summary>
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
