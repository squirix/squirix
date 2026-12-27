using System;
using System.Threading;
using Squirix.Transport;

namespace Squirix.Internal.Cluster.Transport;

/// <summary>Pins all connections to the first authenticated server mode and cluster.</summary>
internal sealed class SessionIdentity
{
    private readonly Lock _gate = new();
    private Guid? _id;

    internal bool IsCluster => _id is { } id && id != Guid.Empty;

    internal void Validate(Guid id, bool authenticated)
    {
        lock (_gate)
        {
            if (_id is { } current && current != id)
            {
                throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "Endpoints belong to different clusters or server modes."))
                {
                    IdentityMismatch = true,
                };
            }

            if (authenticated)
                _id ??= id;
        }
    }
}
