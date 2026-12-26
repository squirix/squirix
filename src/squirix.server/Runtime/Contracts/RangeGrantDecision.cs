using System;
using System.Text.Json.Serialization;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Proof positions belong to their own logs. The catalog cannot mint credit by timing out.</summary>
/// <param name="Intent">Reserved grant movement.</param>
/// <param name="Reservation">Catalog reservation position.</param>
/// <param name="DonorResult">Position of the donor response.</param>
/// <param name="Decision">Catalog decision position.</param>
/// <param name="Aborted">Whether the movement was cancelled.</param>
/// <param name="Credit">Position of the recipient credit.</param>
/// <param name="Released">Position of the final release.</param>
internal sealed record RangeGrantDecision(
    RangeGrantIntent Intent,
    HandoffLogPosition Reservation,
    HandoffLogPosition? DonorResult = null,
    HandoffLogPosition? Decision = null,
    bool Aborted = false,
    HandoffLogPosition? Credit = null,
    HandoffLogPosition? Released = null)
{
    [JsonInclude]
    internal ulong ClosedAt { get; init; }

    [JsonInclude]
    internal ulong CreditedAt { get; init; }

    internal Guid NextGroup => Decision == null || Aborted || Credit != null ? Intent.Donor : Intent.Recipient;
}
