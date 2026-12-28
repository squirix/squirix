namespace Squirix.Server.ClusterRuntime.Replication;

internal interface IReplicaTrafficSource
{
    ReplicaTraffic Traffic { get; }
}
