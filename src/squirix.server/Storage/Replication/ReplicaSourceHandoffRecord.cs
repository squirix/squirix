using System;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>An ordered change to the authority of the source between two catalog bounds.</summary>
/// <param name="Version">The record format version.</param>
/// <param name="ClusterId">The cluster whose metadata authorized this record.</param>
/// <param name="Position">The exact position in the source log.</param>
/// <param name="Action">The source fence transition.</param>
/// <param name="Intent">The catalog's matching slot claim and interval.</param>
/// <param name="DecisionIndex">The exact committed catalog decision, zero for an undecided freeze.</param>
/// <param name="Freeze">The source freeze named by the completed decision.</param>
/// <param name="Ready">The staged target record named by the completed decision.</param>
/// <param name="Activation">The applied target log position when retiring data.</param>
[Immutable]
internal sealed record ReplicaSourceHandoffRecord(
    int Version,
    Guid ClusterId,
    HandoffLogPosition Position,
    ReplicaSourceHandoffAction Action,
    HandoffInterval Intent,
    ulong DecisionIndex = 0,
    HandoffLogPosition? Freeze = null,
    HandoffLogPosition? Ready = null,
    HandoffLogPosition? Activation = null)
{
    internal const int CurrentVersion = 1;

    internal bool HasShape() => Version == CurrentVersion && ClusterId != Guid.Empty && Position.IsValid() &&
        Intent?.IsValid() == true && Action switch
        {
            ReplicaSourceHandoffAction.Freeze => DecisionIndex == 0 && Freeze == null && Ready == null && Activation == null,
            ReplicaSourceHandoffAction.Abort => DecisionIndex > Intent.AttemptIndex && Freeze == null && Ready == null && Activation == null,
            ReplicaSourceHandoffAction.Retire => DecisionIndex > Intent.AttemptIndex && Freeze?.IsValid() == true &&
                                                Ready is { } staged && staged.IsValid() && Activation is { } applied && applied.Follows(in staged),
            _ => false,
        };
}
