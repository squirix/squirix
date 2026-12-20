using System;

namespace Squirix.ProtocolModel;

/// <summary>One catalog intent. The empty group denotes the unassigned pool. An occupied transfer binds one key to the handoff attempt.</summary>
internal sealed record RangeGrantMove(
    string Cache,
    Guid Attempt,
    ulong Configuration,
    Guid Donor,
    ulong DonorRevision,
    Guid Recipient,
    ulong RecipientRevision,
    int Units,
    string? Key = null);
