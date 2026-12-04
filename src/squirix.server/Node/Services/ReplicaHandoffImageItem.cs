using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>One cache value or retained outcome in the staged image of an interval.</summary>
/// <param name="Entry">The value with its version and absolute expiry.</param>
/// <param name="Outcome">A client retry result and its full routing tuple.</param>
[Immutable]
internal readonly record struct ReplicaHandoffImageItem(ReplicaStateEntry? Entry = null, GroupIdempotencyRecord? Outcome = null);
