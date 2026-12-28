namespace Squirix.Server.Clustering;

/// <summary>Resumes observations on the server that supplied the snapshot or last event.</summary>
public sealed class WatchQuery
{
    /// <summary>Gets the opaque snapshot or event cursor. Replay starts immediately after this position.</summary>
    public required string Cursor { get; init; }
}
