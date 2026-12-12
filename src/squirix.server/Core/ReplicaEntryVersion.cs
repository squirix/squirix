using Squirix.Server.Attributes;

namespace Squirix.Server.Core;

/// <summary>A moved entry's exact logical version, independent of its current physical copy.</summary>
/// <param name="Origin">The committed mutation's group and index.</param>
[Immutable]
internal sealed record ReplicaEntryVersion(ReplicaEntryOrigin Origin);
