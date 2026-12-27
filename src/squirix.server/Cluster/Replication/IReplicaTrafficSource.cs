namespace Squirix.Server.Cluster.Replication;

internal interface IReplicaTrafficSource
{
    ReplicaTraffic Traffic { get; }
}
