namespace Squirix.Server.Runtime.Contracts;

internal enum RangeClientOutcome
{
    /// <summary>The request completed successfully.</summary>
    Success = 0,

    /// <summary>The owner refused the request before execution.</summary>
    Refused = 1,

    /// <summary>The caller could not establish the outcome.</summary>
    Ambiguous = 2,

    /// <summary>The group reached its local grant.</summary>
    LocalGrant = 3,

    /// <summary>Capacity prevented admission.</summary>
    Capacity = 4,

    /// <summary>The operation failed.</summary>
    Failed = 5,
}
