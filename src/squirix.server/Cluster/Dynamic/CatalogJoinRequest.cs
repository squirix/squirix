using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Request to admit one persistent peer identity into a known cluster.</summary>
/// <param name="ClusterId">The target cluster.</param>
/// <param name="OperationId">The request identity preserved across retries.</param>
/// <param name="ProtocolVersion">The protocol understood by the joiner.</param>
/// <param name="Node">The new node's persistent identity and advertised endpoints.</param>
/// <param name="KnownRevision">The newest checkpoint the caller has already installed.</param>
[Immutable]
internal sealed record CatalogJoinRequest(Guid ClusterId, Guid OperationId, int ProtocolVersion, CatalogNodeIdentity Node, ulong KnownRevision = 0);
