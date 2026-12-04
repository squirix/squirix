namespace Squirix.Transport.Wire.Cache;

/// <summary>The committed slot assignment and observed leader used to choose a direct native endpoint.</summary>
/// <param name="GroupId">The replica group named by the discovered route.</param>
/// <param name="Epoch">The committed epoch of the Redis slot.</param>
/// <param name="Term">The observed data-group leader term.</param>
/// <param name="Asking">Whether the caller follows a temporary redirect for this operation.</param>
internal readonly record struct ClusterDirectHint(string GroupId, ulong Epoch, ulong Term, bool Asking = false);
