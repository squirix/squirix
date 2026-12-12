using System.Text.Json.Serialization;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>An immutable interval bound to one committed intent and at most one decision.</summary>
/// <param name="AttemptIndex">The committed catalog index allocating this attempt.</param>
/// <param name="Upper">The exclusive upper bound, or positive infinity if null.</param>
/// <param name="Decision">The exact evidence committed by the catalog, if accepted.</param>
/// <param name="DecisionIndex">The committed decision index, zero while undecided.</param>
/// <param name="PublishedActivation">The target position published before source cleanup, if any.</param>
/// <param name="PublicationIndex">The catalog revision authorizing service of the activated interval.</param>
[Immutable]
internal sealed record CatalogTransferBatch(
    ulong AttemptIndex,
    HandoffBoundary? Upper,
    CatalogTransferDecision? Decision = null,
    ulong DecisionIndex = 0,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] HandoffLogPosition? PublishedActivation = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] ulong PublicationIndex = 0)
{
    internal bool IsAborted => DecisionIndex != 0 && Decision == null;

    internal bool IsValid(ulong after, ulong revision, HandoffBoundary? lower) =>
        AttemptIndex > after && AttemptIndex <= revision &&
        (Upper == null || (Upper.IsValid() && Upper.IsAfter(lower))) &&
        (DecisionIndex == 0 ? Decision == null : DecisionIndex > AttemptIndex && DecisionIndex <= revision && Decision?.IsValid() != false) &&
        (PublishedActivation is { } applied
            ? Decision != null && applied.Follows(Decision.Ready) && PublicationIndex > DecisionIndex && PublicationIndex <= revision
            : PublicationIndex == 0);
}
