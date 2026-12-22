namespace Squirix.Server.Storage.Replication;

/// <summary>Bounds the retained range pre-copy and the suffix from its anchor to the freeze.</summary>
internal static class HandoffPrecopy
{
    internal const int MaximumEntries = 128;
    internal const int MaximumBytes = 1024 * 1024;
    internal const int MaximumChunks = 96;

    internal static bool WithinRetention(ulong first, ulong current) =>
        first <= current && current - first < MaximumEntries;
}
