using System;
using System.Collections.Generic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Only charges tied to this exact freeze travel with the entries and retry evidence.</summary>
/// <param name="Receipts">Retained operation results.</param>
/// <param name="Floors">Interval-specific rejection boundaries.</param>
/// <param name="SourceGrants">Source capacity charges bound to the freeze.</param>
internal sealed record RangeTransferPayloadResult(
    GroupIdempotencyRecord[] Receipts, RangeRejectionFloor[] Floors, RangeFreezeGrant[] SourceGrants)
{
    internal Dictionary<string, List<string>> Entries { get; init; } = [with(StringComparer.Ordinal)];
}
