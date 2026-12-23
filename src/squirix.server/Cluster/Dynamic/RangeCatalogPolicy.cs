using System.Runtime.InteropServices;
using System.Text.Json.Serialization;

namespace Squirix.Server.Cluster.Dynamic;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeCatalogPolicy(int Version, ulong Revision, bool ObserveOnly, bool Paused, int Low, int High, int Concurrency)
{
    internal const int MaximumObservedRanges = 4096;

    [JsonInclude]
    [JsonRequired]
    internal RangePlacementExecution Execution { get; init; }

    internal bool ValidSettings => Version == 1 && Low > 0 && High < 10000 && Low < High &&
        Concurrency is >= 1 and <= 4;
}
