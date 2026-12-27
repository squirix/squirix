using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>One page of published base intervals in key order.</summary>
public sealed class ClusterRangesResult : ClusterPageResult
{
    internal ClusterRangesResult(ClusterReadView view, bool confirmed)
        : base(view, confirmed)
    {
        Ranges = view.Ranges;
        if (Ranges != null && view.Checkpoint?.Ranges is { } map)
        {
            RangeMapRevision = map.Revision;
            HasRangeOverlays = !map.Metadata.Overlays.IsEmpty;
        }
    }

    /// <summary>Gets a value indicating whether the requested page is available.</summary>
    [MemberNotNullWhen(true, nameof(Ranges))]
    public bool IsSuccess => Ranges != null;

    /// <summary>Gets the published base map revision on success.</summary>
    public ulong? RangeMapRevision { get; }

    /// <summary>Gets whether published prefixes supplement the base map, or null on refusal.</summary>
    public bool? HasRangeOverlays { get; }

    /// <summary>Gets published base intervals in key order, or null on refusal.</summary>
    public IReadOnlyList<ClusterRange>? Ranges { get; }
}
