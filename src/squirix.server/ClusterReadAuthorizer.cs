using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server;

/// <summary>Authenticates a bearer token and grants access to the local cluster for one request.</summary>
/// <param name="clusterId">The persistent identity of the server's cluster.</param>
/// <param name="bearerToken">The supplied credential. Never log or retain this value.</param>
/// <param name="cancellationToken">The management request deadline and server shutdown signal.</param>
/// <returns>The current grant after checking identity, expiry and scope.</returns>
public delegate ValueTask<ClusterReadAccess> ClusterReadAuthorizer(Guid clusterId, string bearerToken, CancellationToken cancellationToken);
