using System;

namespace Squirix.Server.Clustering;

/// <summary>Authorization decision for a single cluster command.</summary>
public sealed class CommandGrant
{
    private CommandGrant(Guid? actorId)
    {
        ActorId = actorId;
    }

    /// <summary>Gets the decision for an absent, expired or invalid credential.</summary>
    public static CommandGrant Unauthenticated { get; } = new(null);

    /// <summary>Gets the decision for an authenticated principal without the requested permission.</summary>
    public static CommandGrant Forbidden { get; } = new(null);

    internal Guid? ActorId { get; }

    /// <summary>Grants the requested command to an authenticated administrator.</summary>
    /// <param name="actorId">A stable, nonempty audit identifier for this principal. Never use a credential.</param>
    /// <returns>A grant bound to this authorization decision.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The actor identifier is empty.</exception>
    public static CommandGrant Administer(Guid actorId) =>
        actorId == Guid.Empty ? throw new ArgumentOutOfRangeException(nameof(actorId)) : new CommandGrant(actorId);
}
