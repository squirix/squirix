using System;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Finds the elected participant and sends an exact handoff request through its authenticated channel.</summary>
internal sealed partial class CatalogHandoffPeerClient
{
    private static readonly TimeSpan ShortBudget = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan ImageBudget = TimeSpan.FromSeconds(90);

    private readonly string _self;
    private readonly IGroupLeaderTable _leaders;
    private readonly IServerClientPool _peers;
    private readonly IRangeHandoffHandler _local;
    private readonly TimeProvider _clock;

    internal CatalogHandoffPeerClient(string self, IGroupLeaderTable leaders, IServerClientPool peers, IRangeHandoffHandler local, TimeProvider clock)
    {
        _self = self;
        _leaders = leaders;
        _peers = peers;
        _local = local;
        _clock = clock;
    }
}
