using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>The exact applied source freeze, retained until it is aborted or retired.</summary>
/// <param name="Intent">The immutable authority grant that was frozen.</param>
/// <param name="Position">The source log position at which the interval stopped serving.</param>
[Immutable]
internal sealed record ReplicaSourceHandoffFence(HandoffInterval Intent, HandoffLogPosition Position);
