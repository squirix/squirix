using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>A durable binding between a node identity and the catalog operation admitting it.</summary>
/// <param name="Node">The admitted node.</param>
/// <param name="OperationId">The stable admission ID, empty for initial genesis voters.</param>
/// <param name="Revision">The committed catalog index of the admission.</param>
[Immutable]
internal sealed record CatalogAdmission(CatalogNodeIdentity Node, Guid OperationId, ulong Revision);
