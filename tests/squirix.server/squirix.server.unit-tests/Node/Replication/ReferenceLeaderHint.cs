using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Leader observation used by the independent routing reference model.</summary>
/// <param name="Cluster">Cluster identity.</param>
/// <param name="Group">Replica group.</param>
/// <param name="Configuration">Configuration index.</param>
/// <param name="Term">Election term.</param>
/// <param name="Node">Observed leader identity.</param>
internal readonly record struct ReferenceLeaderHint(Guid Cluster, Guid Group, ulong Configuration, ulong Term, CatalogNodeIdentity Node);
