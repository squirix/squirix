using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server;

/// <summary>Checks the supplied bearer credential for one HTTPS administration request.</summary>
/// <param name="clusterId">The running cluster's identity, independent of the request body.</param>
/// <param name="command">The requested operation.</param>
/// <param name="bearerToken">The credential to validate for expiry, audience and permissions. Never log or retain it.</param>
/// <param name="cancellationToken">The request deadline and shutdown signal.</param>
/// <returns>The decision for this request only.</returns>
public delegate ValueTask<ClusterCommandGrant> ClusterCommandAuthorizer(Guid clusterId, ClusterCommandKind command, string bearerToken, CancellationToken cancellationToken);
