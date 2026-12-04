using System;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>The source's current and retired authority for one slot and ownership epoch.</summary>
/// <param name="Slot">The affected Redis slot.</param>
/// <param name="Epoch">The source ownership epoch.</param>
/// <param name="AttemptIndex">The newest attempt this slot has seen, including aborts.</param>
/// <param name="LastPosition">The source log position of that transition.</param>
/// <param name="RetiredUpper">The exclusive upper bound of the retired prefix.</param>
/// <param name="RetiredAll">Whether the entire slot has been retired.</param>
/// <param name="Frozen">The current frozen interval, if any.</param>
[Immutable]
internal sealed record ReplicaSourceHandoffSlot(
    int Slot,
    ulong Epoch,
    ulong AttemptIndex,
    HandoffLogPosition LastPosition,
    HandoffBoundary? RetiredUpper = null,
    bool RetiredAll = false,
    ReplicaSourceHandoffFence? Frozen = null)
{
    internal bool IsValid(Guid group, ulong through, ulong term) =>
        Epoch != 0 && AttemptIndex != 0 && LastPosition.IsValid() && LastPosition.Index <= through && LastPosition.Term <= term &&
        (LastPosition.Index < through || LastPosition.Term == term) &&
        RetiredUpper?.IsValid() != false && (!RetiredAll || Frozen == null) && MatchesActive(group);

    private bool MatchesActive(Guid group) =>
        Frozen is not { } active ||
        (active.Position == LastPosition && active.Intent.Source == group && active.Intent.Slot == Slot && active.Intent.Epoch == Epoch &&
         active.Intent.Lower == RetiredUpper && active.Intent.AttemptIndex == AttemptIndex && active.Intent.IsValid());
}
