using System;

namespace Squirix.Server;

/// <summary>Authorization decision for a single cluster command.</summary>
public sealed class ClusterCommandGrant
{
    private ClusterCommandGrant(Guid? actorId)
    {
        ActorId = actorId;
    }

    /// <summary>Gets the decision for an absent, expired or invalid credential.</summary>
    public static ClusterCommandGrant Unauthenticated { get; } = new(null);

    /// <summary>Gets the decision for an authenticated principal without the requested permission.</summary>
    public static ClusterCommandGrant Forbidden { get; } = new(null);

    internal Guid? ActorId { get; }

    /// <summary>Grants the requested command to an authenticated administrator.</summary>
    /// <param name="actorId">A stable, nonempty audit identifier for this principal. Never use a credential.</param>
    /// <returns>A grant bound to this authorization decision.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The actor identifier is empty.</exception>
    public static ClusterCommandGrant Administer(Guid actorId) =>
        actorId == Guid.Empty ? throw new ArgumentOutOfRangeException(nameof(actorId)) : new ClusterCommandGrant(actorId);
}
