#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>The strongest outcome established for a command.</summary>
public enum CommandOutcome
{
    /// <summary>Dispatch may have occurred but the effect is uncertain.</summary>
    Unknown = 0,

    /// <summary>The requested change was refused.</summary>
    Rejected = 1,

    /// <summary>The catalog recorded the request. Inspect the operation for progress or a terminal blocking condition.</summary>
    Accepted = 2,

    /// <summary>The requested state was confirmed.</summary>
    Completed = 3,
}
