using System.Collections.Generic;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>Returns the native and RESP reservations only once the entire fixture has stopped, including any restarts.</summary>
internal static class CatalogListenPorts
{
    internal static void Return(ListenPortPool pool, ClusterNode[] nodes, IReadOnlyList<CatalogNodeIdentity> voters, CatalogNodeIdentity? applicant = null)
    {
        foreach (var node in nodes)
            pool.ReturnPort(node.Uri.Port);

        foreach (var voter in voters)
            pool.ReturnPort(voter.RespAddress.Port);

        if (applicant != null)
            pool.ReturnPort(applicant.RespAddress.Port);
    }
}
