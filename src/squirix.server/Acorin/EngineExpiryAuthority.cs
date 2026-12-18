namespace Squirix.Server.Acorin;

/// <summary>Who decides that a cache entry has expired and may be dropped from the node.</summary>
internal enum EngineExpiryAuthority
{
    /// <summary>The node clock decides expiry.</summary>
    LocalClock = 1,

    /// <summary>Only committed records decide expiry.</summary>
    CommittedRecords = 2,
}
