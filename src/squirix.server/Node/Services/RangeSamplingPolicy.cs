using System;
using System.Runtime.InteropServices;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Version one defaults to ten-second monotonic windows. Never treat missing data as a cold range.</summary>
/// <param name="Version">Sampling algorithm version.</param>
/// <param name="Revision">Policy revision.</param>
/// <param name="MaximumRanges">Maximum number of ranges to observe.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeSamplingPolicy(int Version, ulong Revision, int MaximumRanges)
{
    internal const int MaximumCardinality = RangeCatalogPolicy.MaximumObservedRanges;
    internal const int MinimumRequests = 100;
    internal static readonly TimeSpan Duration = AppContext.GetData("Squirix.Test.RangeSamplingInterval") is TimeSpan { TotalSeconds: >= 1 and <= 10 } interval
        ? interval
        : TimeSpan.FromSeconds(10);

    internal static readonly TimeSpan MaximumAge = Duration + Duration;

    internal bool Valid => Version == 1 && Revision > 0 && MaximumRanges is > 0 and <= MaximumCardinality;

    internal static RangeSamplingPolicy From(in RangeCatalogPolicy policy) => new(policy.Version, policy.Revision, MaximumCardinality);
}
