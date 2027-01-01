using System;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.Replication;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Builds owner routers over an unfenced ring agreement.</summary>
internal static class OwnerRouters
{
    /// <summary>The leader wait the routers use unless a test sets its own.</summary>
    internal static readonly TimeSpan LeaderWait = TimeSpan.FromSeconds(2);

    /// <summary>Creates a replica group locator whose every group holds every given node.</summary>
    /// <param name="nodes">The voters of the group; at most five.</param>
    /// <returns>The locator.</returns>
    internal static IReplicaGroupLocator Locator(params ReadOnlySpan<string> nodes) => new ReplicaGroupLocator(new ReplicaAssignments(nodes), nodes.Length);

    /// <summary>Creates a router over the static leader table of <paramref name="self" />, as on a node no election leads.</summary>
    /// <param name="ownership">Resolves the slot owner of a key.</param>
    /// <param name="invocation">Tells whether the call is a trusted internal owner RPC.</param>
    /// <param name="self">This node.</param>
    /// <returns>The router.</returns>
    internal static OwnerRouter Static(INodeOwnershipResolver ownership, IRemoteInvocationState invocation, string self) => new(
        ownership,
        invocation,
        RingAgreements.Create(),
        new StaticLeaderTable(self),
        LeaderWait,
        TimeProvider.System,
        Locator(self));
}
