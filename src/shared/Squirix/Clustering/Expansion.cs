using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>The accepted expansion and any terminal evidence retained by the catalog.</summary>
public sealed partial class Expansion
{
    /// <summary>Gets the accepted plan identifier.</summary>
    [JsonInclude]
    public Guid OperationId { get; internal init; }

    /// <summary>Gets the destination group.</summary>
    [JsonInclude]
    public Guid TargetGroupId { get; internal init; }

    /// <summary>Gets the revision that accepted the plan.</summary>
    [JsonInclude]
    public ulong AcceptedRevision { get; internal init; }

    /// <summary>Gets the completion revision after final cleanup, or null while active.</summary>
    [JsonInclude]
    public ulong? CompletedRevision { get; internal init; }

    /// <summary>Gets a value indicating whether repeated export failures prevent new batches.</summary>
    [JsonInclude]
    public bool IsBlocked { get; internal init; }
}
