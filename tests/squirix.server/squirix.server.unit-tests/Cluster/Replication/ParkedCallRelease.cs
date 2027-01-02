using System;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Declare after the sender so parked calls are released before sender shutdown.</summary>
internal sealed class ParkedCallRelease : IDisposable
{
    private readonly ParkingFollowerGateway _gateway;

    internal ParkedCallRelease(ParkingFollowerGateway gateway)
    {
        _gateway = gateway;
    }

    public void Dispose() => _gateway.ReleaseAll();
}
