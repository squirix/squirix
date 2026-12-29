#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome supported by the retained catalog evidence.</summary>
public enum OperationState
{
    /// <summary>The evidence cannot establish the requested effect.</summary>
    Unknown = 0,

    /// <summary>The catalog accepted work that has no terminal evidence yet.</summary>
    Accepted = 1,

    /// <summary>The operation is blocked. A placement evaluation with a terminal revision has finished without proposing an action.</summary>
    Blocked = 2,

    /// <summary>The operation reached its recorded completion stage.</summary>
    Completed = 3,

    /// <summary>A retained decision rejected this attempt.</summary>
    Rejected = 4,
}
