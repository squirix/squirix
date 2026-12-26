using System;

namespace Squirix.ProtocolModel;

/// <summary>One catalog intent. The empty group denotes the unassigned pool. An occupied transfer binds one key to the handoff attempt.</summary>
/// <param name="Cache">Cache name.</param>
/// <param name="Attempt">Transfer identity.</param>
/// <param name="Configuration">Grant configuration revision.</param>
/// <param name="Donor">Source group.</param>
/// <param name="DonorRevision">Expected donor revision.</param>
/// <param name="Recipient">Destination group.</param>
/// <param name="RecipientRevision">Expected recipient revision.</param>
/// <param name="Units">Number of units transferred.</param>
/// <param name="Key">Occupied key, if present.</param>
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
