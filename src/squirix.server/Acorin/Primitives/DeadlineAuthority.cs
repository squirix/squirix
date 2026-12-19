namespace Squirix.Server.Acorin.Primitives;

/// <summary>Who decides that a cache entry has expired and may be dropped from the node.</summary>
internal enum DeadlineAuthority
{
    /// <summary>The node clock decides expiry.</summary>
    LocalClock = 1,

    /// <summary>Only committed records decide expiry.</summary>
    CommittedRecords = 2,
}
