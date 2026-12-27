namespace Squirix.Server.Acorin.Primitives;

/// <summary>The origin a copy inherited when its group changed at handoff.</summary>
/// <param name="Origin">The origin before the handoff move.</param>
internal sealed record EntryInheritedVersion(EntryOrigin Origin);
