using System;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A conditional catalog operation on a slot claim or one immutable interval.</summary>
/// <param name="Action">The requested transition.</param>
/// <param name="Slot">The affected Redis-compatible slot.</param>
/// <param name="ClaimIndex">The exact committed catalog claim, zero when claiming.</param>
/// <param name="AttemptIndex">The exact catalog interval intent, zero when opening a new interval.</param>
/// <param name="Source">The expected serving group when claiming.</param>
/// <param name="Target">The intended target group when claiming.</param>
/// <param name="Epoch">The expected serving epoch when claiming.</param>
/// <param name="Upper">Exclusive next bound when opening an interval, or null for positive infinity.</param>
/// <param name="Decision">The exact freeze and target readiness evidence for a commit decision.</param>
/// <param name="Observation">The data-group position at which activation or abort was applied.</param>
/// <param name="CursorIndex">The expected previous cursor revision when opening an interval.</param>
/// <param name="Range">An optional contiguous set of slots claimed together, beginning at Slot.</param>
[Immutable]
internal sealed record CatalogTransferCommand(
    CatalogTransferAction Action,
    int Slot,
    ulong ClaimIndex,
    ulong AttemptIndex,
    Guid Source = default,
    Guid Target = default,
    ulong Epoch = 0,
    HandoffBoundary? Upper = null,
    CatalogTransferDecision? Decision = null,
    HandoffLogPosition? Observation = null,
    ulong CursorIndex = 0,
    CatalogTransferRange? Range = null)
{
    internal bool HasShape() => Slot is >= 0 and < RedisHashSlot.Count && (Action == CatalogTransferAction.Claim ? IsClaim() : IsTransition());

    private bool IsClaim() => ClaimIndex == 0 && AttemptIndex == 0 && Source != Guid.Empty && Target != Guid.Empty &&
        Source != Target && Epoch is > 0 and < ulong.MaxValue && CursorIndex == 0 && Upper == null && Decision == null && Observation == null &&
        (Range == null || (Range.Start == Slot && Range.IsValid()));

    private bool IsTransition() => ClaimIndex != 0 && Source == Guid.Empty && Target == Guid.Empty && Epoch == 0 && Range == null && MatchesAction();

    private bool MatchesAction() => Action switch
    {
        CatalogTransferAction.BeginBatch => AttemptIndex == 0 && Upper?.IsValid() != false && Decision == null && Observation == null,
        CatalogTransferAction.Cancel => CursorIndex == 0 && AttemptIndex == 0 && Upper == null && Decision == null && Observation == null,
        CatalogTransferAction.Decide => NamesAttempt() && Decision?.IsValid() == true && Observation == null,
        CatalogTransferAction.AbortBatch => NamesAttempt() && Decision == null && Observation == null,
        CatalogTransferAction.ObserveAbort or CatalogTransferAction.ObserveActivation or CatalogTransferAction.PublishActivation =>
            NamesAttempt() && Decision == null && Observation?.IsValid() == true,
        _ => false,
    };

    private bool NamesAttempt() => CursorIndex == 0 && AttemptIndex > ClaimIndex && Upper == null;
}
