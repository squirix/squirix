using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

internal static class LeaderAuthoritySetup
{
    /// <summary>The time a node does not campaign after it gave a group up, with the timing of the driver tests.</summary>
    internal static readonly TimeSpan Abstain = Options.ElectionTimeout + Options.MaxJitter + (Options.VoteRpcTimeout * 2);

    /// <summary>The span of one leader tick of <see cref="LeadForAsync" />.</summary>
    internal static readonly TimeSpan Slice = TimeSpan.FromMilliseconds(400);

    internal static readonly string[] Three = ["n2", "n1", "n3"];

    /// <summary>The smallest step of fake time.</summary>
    internal static readonly TimeSpan Tick = TimeSpan.FromMilliseconds(1);

    /// <summary>Starts a driver of a three-member group and runs it until it won the election after its full timeout.</summary>
    /// <param name="scope">The driver parts.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The driver, leading.</returns>
    internal static async Task<ReplicaGroupElection> ElectAsync(ElectionScope scope, CancellationToken cancellationToken)
    {
        var election = CreateElection(scope, Three);
        _ = await election.StepAsync(cancellationToken);
        scope.Time.Advance(scope.State.Options.ElectionTimeout + scope.State.Options.MaxJitter);
        _ = await election.StepAsync(cancellationToken);
        return election;
    }

    /// <summary>Answers every vote call with a grant.</summary>
    /// <param name="call">The vote call.</param>
    /// <returns>The grant.</returns>
    internal static FollowerLogVoteResult? Grant(VoteCall call) => new(true, string.Empty, call.PreVote ? 0UL : call.Term);

    /// <summary>Runs leader ticks for a span of fake time, with one follower answering before each, until the leader gives up.</summary>
    /// <param name="scope">The driver parts.</param>
    /// <param name="election">The driver.</param>
    /// <param name="span">The fake time to run.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The outcome of the last tick; the run ends at a step-down.</returns>
    internal static async Task<ElectionOutcome> LeadForAsync(ElectionScope scope, ReplicaGroupElection election, TimeSpan span, CancellationToken cancellationToken)
    {
        var outcome = new ElectionOutcome(ElectionEvent.None, scope.State.Term);
        var remaining = span;
        while (remaining > TimeSpan.Zero && outcome.Event is not (ElectionEvent.SteppedDown or ElectionEvent.ApplyTimedOut))
        {
            var slice = remaining < Slice ? remaining : Slice;
            _ = scope.State.RecordFollowerContact(0, scope.State.Term);
            scope.Time.Advance(slice);
            outcome = await election.StepAsync(cancellationToken);
            remaining -= slice;
        }

        return outcome;
    }
}
