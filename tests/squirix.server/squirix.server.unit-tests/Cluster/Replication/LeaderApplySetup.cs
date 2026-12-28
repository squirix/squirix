using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using static Squirix.Server.UnitTests.Cluster.Replication.LeaderAuthoritySetup;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

internal static class LeaderApplySetup
{
    internal const string HeartbeatCall = "heartbeat";

    /// <summary>Starts a driver of a three-member group and runs it until its leader-term entry is committed and it has authority.</summary>
    /// <param name="scope">The driver parts.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The driver, leading with authority.</returns>
    /// <exception cref="InvalidOperationException">The leader did not get authority.</exception>
    internal static async Task<ReplicaGroupElection> AuthorizedAsync(ElectionScope scope, CancellationToken cancellationToken)
    {
        scope.Leadership.AnswerPromotions(false);
        var election = await ElectAsync(scope, cancellationToken);
        var authorized = await LeadForAsync(scope, election, Slice, cancellationToken);
        return authorized.Event == ElectionEvent.Authorized
            ? election
            : throw new InvalidOperationException($"The leader must be authorized, but the step was {authorized.Event}.");
    }

    internal static int CountHeartbeats(ElectionScope scope)
    {
        var calls = scope.Leadership.Calls;
        var count = 0;
        var at = calls.IndexOf(HeartbeatCall, StringComparison.Ordinal);
        while (at >= 0)
        {
            count++;
            at = calls.IndexOf(HeartbeatCall, at + HeartbeatCall.Length, StringComparison.Ordinal);
        }

        return count;
    }
}
