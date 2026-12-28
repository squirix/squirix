using System;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;

namespace Squirix.Server.Node.Services;

/// <summary>Finds the elected participant and sends an exact handoff request through its authenticated channel.</summary>
internal sealed partial class CatalogHandoffPeerClient
{
    private static readonly TimeSpan ImageBudget = TimeSpan.FromSeconds(90);
    private static readonly TimeSpan ShortBudget = TimeSpan.FromSeconds(3);
    private readonly TimeProvider _clock;
    private readonly IGroupLeaderTable _leaders;
    private readonly IRangeHandoffHandler _local;
    private readonly IServerClientPool _peers;

    private readonly string _self;

    internal CatalogHandoffPeerClient(string self, IGroupLeaderTable leaders, IServerClientPool peers, IRangeHandoffHandler local, TimeProvider clock)
    {
        _self = self;
        _leaders = leaders;
        _peers = peers;
        _local = local;
        _clock = clock;
    }
}
