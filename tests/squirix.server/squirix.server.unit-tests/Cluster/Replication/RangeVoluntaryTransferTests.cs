using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Catalog preferences can only trigger a normal campaign after the old tenure is fenced.</summary>
public sealed class RangeVoluntaryTransferTests
{
    private static readonly Guid Intent = Guid.NewGuid();

    /// <summary>Checks that fences only for caught up named voter and keeps elections live.</summary>
    /// <param name="closeDuringRetirement">Whether to close the participant during retirement.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OnlyFencesForCaughtUpNamedVoter(bool closeDuringRetirement, CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? call.Term - 1 : call.Term));
        await using var scope = await OpenAsync("range", 3, votes);
        var election = await ElectAsync(scope, members, token);
        var pending = true;

        _ = await Assert.That(RangeVoluntaryTransfer.TryRequest(scope.State, new RangeVoluntaryTransfer("range", "n1", "n2", 2, 1, Intent, Authorized))).IsFalse();
        _ = await Assert.That(RangeVoluntaryTransfer.TryRequest(scope.State, new RangeVoluntaryTransfer("range", "n1", "n3", 2, 1, Guid.NewGuid(), Authorized))).IsFalse();
        SetFollowerProgress(scope);
        _ = await Assert.That(Request()).IsTrue();
        await VerifyLeaderRetainedAsync(scope, election, votes, token);

        scope.Leadership.MatchIndexes[2] = 2;
        _ = await Assert.That(Request(3)).IsTrue();
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(Request()).IsTrue();
        pending = false;
        await VerifyLeaderRetainedAsync(scope, election, votes, token);

        pending = true;
        scope.Leadership.DuringRetirement = () => pending = !closeDuringRetirement;
        ReplicaRpcHeader hint = default;
        votes.TransferReply = header =>
        {
            hint = header;
            return Task.FromException(new IOException("The reply was lost after sending the transfer hint."));
        };
        _ = await Assert.That(Request()).IsTrue();
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.SteppedDown, 2));
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
        _ = await Assert.That(scope.State.IsElectionDriven).IsTrue();
        _ = await Assert.That(Request()).IsFalse();
        _ = await Assert.That(string.Join(',', votes.TransferTargets)).IsEqualTo(closeDuringRetirement ? string.Empty : "n3");
        await AssertHintAsync(closeDuringRetirement, hint);

        // The preferred peer did not win. The former leader can win an ordinary election in a later term.
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 3));
        _ = await Assert.That(Request()).IsFalse();
        _ = await Assert.That(votes.TransferTargets.Count).IsEqualTo(closeDuringRetirement ? 0 : 1);
        return;

        bool Authorized(string group, string source, string target, ulong term, Guid id)
        {
            return pending && string.Equals(group, "range", StringComparison.Ordinal) && string.Equals(source, "n1", StringComparison.Ordinal) &&
                   string.Equals(target, "n3", StringComparison.Ordinal) && term == 2 && id == Intent;
        }

        bool Request(ulong configuration = 1)
        {
            return RangeVoluntaryTransfer.TryRequest(scope.State, new RangeVoluntaryTransfer("range", "n1", "n3", 2, configuration, Intent, Authorized));
        }
    }

    /// <summary>Checks that refuses joint voting even when target is in both majorities.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RefusesJointVotingDespiteOverlap(CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? call.Term - 1 : call.Term));
        await using var scope = await OpenAsync("range", 3, votes);
        var election = await ElectAsync(scope, members, token);
        var voters = new ReplicaVotingConfiguration(4, 0b0111, 0b1101);
        var joint = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], in voters);
        FollowerLogEntry[] entries = [new(3, 2, ReplicaVotingRecordCodec.Encode(joint))];
        var appended = await scope.Log.AppendAsync(new FollowerLogAppendRequest("n1", 2, 2, 2, 2, entries), token);
        _ = await Assert.That(appended.Success).IsTrue();
        scope.Leadership.MatchIndexes[2] = 3;
        _ = scope.State.RecordFollowerContact(2, 2, canStand: true);
        var queued = RangeVoluntaryTransfer.TryRequest(scope.State, new RangeVoluntaryTransfer("range", "n1", "n3", 2, 3, Intent, static (_, _, _, _, _) => true));
        _ = await Assert.That(queued).IsTrue();
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
    }

    private static async Task AssertHintAsync(bool closeDuringRetirement, ReplicaRpcHeader hint)
    {
        if (!closeDuringRetirement)
        {
            _ = await Assert.That(hint.TransferIntent).IsEqualTo(Intent);
            _ = await Assert.That((hint.SenderNodeId, hint.Term, hint.EffectiveVoting!.Index)).IsEqualTo(("n1", 2UL, 1UL));
        }
    }

    private static async Task<ReplicaGroupElection> ElectAsync(ElectionScope scope, string[] members, CancellationToken token)
    {
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], "n1", token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 2));
        FollowerLogEntry[] entries = [new(2, 2, new byte[] { 1 })];
        var appended = await scope.Log.AppendAsync(new FollowerLogAppendRequest("n1", 2, 1, 1, 0, entries), token);
        _ = await Assert.That(appended.Success).IsTrue();
        _ = await Assert.That((await scope.Log.AdvanceCommitAsync(2, token)).Success).IsTrue();
        return election;
    }

    private static void SetFollowerProgress(ElectionScope scope)
    {
        _ = scope.State.RecordFollowerContact(1, 2, canStand: true);
        _ = scope.State.RecordFollowerContact(2, 2, canStand: true);
        scope.Leadership.MatchIndexes[1] = 2;
        scope.Leadership.MatchIndexes[2] = 1;
    }

    private static async Task VerifyLeaderRetainedAsync(ElectionScope scope, ReplicaGroupElection election, ScriptedVotes votes, CancellationToken token)
    {
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
    }
}
