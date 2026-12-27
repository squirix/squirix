namespace Squirix.Server;

/// <summary>The strongest outcome established for a command.</summary>
public enum ClusterCommandOutcome
{
    /// <summary>Dispatch may have occurred but the effect is uncertain.</summary>
    Unknown = 0,

    /// <summary>The requested change was refused.</summary>
    Rejected = 1,

    /// <summary>Work was recorded and has not finished.</summary>
    Accepted = 2,

    /// <summary>The requested state was confirmed.</summary>
    Completed = 3,
}
