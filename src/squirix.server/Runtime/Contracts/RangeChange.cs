using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Transport.Wire;

namespace Squirix.Server.Runtime.Contracts;

internal sealed record RangeChange(
    Guid Plan,
    Guid Attempt,
    ulong SourceConfiguration,
    ulong TargetConfiguration,
    ImmutableArray<RangeRoute> Parents,
    ImmutableArray<RangeRoute> Successors)
{
    [JsonInclude]
    internal HandoffBoundary? After { get; init; }

    internal bool IsSplitTransfer => Parents.Length == 1 && Successors.Length == 2 && Successors[1].Owner != Parents[0].Owner;

    internal bool IsTransfer => (Parents.Length == 1 && Successors.Length == 1) || IsSplitTransfer;

    internal RangeRoute Destination => Successors[^1];

    [JsonInclude]
    internal HandoffBoundary? Through { get; init; }

    internal bool SameAs(RangeChange other) => Plan == other.Plan && Attempt == other.Attempt && After == other.After && Through == other.Through &&
                                               SourceConfiguration == other.SourceConfiguration && TargetConfiguration == other.TargetConfiguration &&
                                               Parents.AsSpan().SequenceEqual(other.Parents.AsSpan()) && Successors.AsSpan().SequenceEqual(other.Successors.AsSpan());
}
