using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>One cache value, operation floor or retained outcome in the staged image of an interval.</summary>
/// <param name="Entry">The value with its version and absolute expiry.</param>
/// <param name="Outcome">A client retry result and its full routing tuple.</param>
/// <param name="Floor">Inclusive rejection fence for the staged slot.</param>
[Immutable]
internal readonly record struct ReplicaHandoffImageItem(ReplicaStateEntry? Entry = null, GroupIdempotencyRecord? Outcome = null, long? Floor = null);
