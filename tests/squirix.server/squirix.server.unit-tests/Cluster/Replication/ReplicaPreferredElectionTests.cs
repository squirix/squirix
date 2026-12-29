using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Support.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Checks campaign timing for a catalog-authorized group with a preferred first leader.</summary>
public sealed class ReplicaPreferredElectionTests
{
    /// <summary>The early catalog campaign cannot elect an isolated voter or shorten retries.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task IsolatedCatalogVoterResumesNormalTimer(CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static _ => new FollowerLogVoteResult(false, string.Empty, 1));
        await using var scope = await OpenAsync(CatalogLogCommand.GroupId, members.Length, votes, preference: ("n1", false));
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], "n1", token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        _ = await Assert.That(election.NextDelay()).IsEqualTo(Options.HeartbeatInterval);
        scope.Time.Advance(Options.HeartbeatInterval);
        _ = await Assert.That((await election.StepAsync(token)).Event).IsEqualTo(ElectionEvent.PreVoteLost);
        _ = await Assert.That(scope.State.HasAuthority).IsFalse();
        _ = await Assert.That((await scope.Log.GetStatusAsync(token)).CurrentTerm).IsEqualTo(1UL);
        _ = await Assert.That(election.NextDelay()).IsEqualTo(Options.ElectionTimeout);
    }

    /// <summary>Contact with an elected leader ends the preferred voter's initial head start.</summary>
    /// <param name="hint">Whether the retiring leader's hint arrives before the ordinary election deadline.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ContactEndsPreferredHeadStart(bool hint, CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? 2UL : call.Term));
        await using var scope = await OpenAsync("expansion", members.Length, votes, preference: ("n1", true));
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], "n1", token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        _ = await Assert.That(election.NextDelay()).IsEqualTo(Options.HeartbeatInterval);
        _ = await scope.Log.ObserveTermAsync(2, token);
        scope.State.ObserveLeaderContact("n2", 2);
        scope.Time.Advance(Options.HeartbeatInterval);
        _ = await Assert.That((await election.StepAsync(token)).Event).IsEqualTo(ElectionEvent.None);
        _ = await Assert.That(election.NextDelay()).IsEqualTo(Options.ElectionTimeout - Options.HeartbeatInterval);
        if (hint)
        {
            var status = await scope.Log.GetStatusAsync(token);
            _ = await Assert.That(scope.State.Transfers.AcceptTransfer("n2", 2, status.VotingConfiguration)).IsTrue();
        }
        else
        {
            scope.Time.Advance(Options.ElectionTimeout - Options.HeartbeatInterval);
        }

        var outcome = await election.StepAsync(token);
        _ = await Assert.That(outcome.TransferSourceTerm).IsEqualTo(hint ? 2UL : 0UL);
        _ = await Assert.That(outcome.Event).IsEqualTo(ElectionEvent.Authorized);
        _ = await Assert.That(outcome.Term).IsEqualTo(3UL);
    }

    /// <summary>A failed ballot preserves initial preference, and the preferred voter has to catch up before retirement.</summary>
    /// <param name="dropHint">Whether the acceleration hint is lost after the old tenure drains.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FirstTenureFencesBeforeHint(bool dropHint, CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(call.PreVote || call.Term > 2, string.Empty, call.PreVote ? call.Term - 1 : call.Term));
        await using var scope = await OpenAsync("expansion", members.Length, votes, preference: ("n3", true));
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], "n3", token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.VoteLost, 2));
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 3));
        await AppendLeaderEntryAsync(scope.Log, 3, token);

        scope.Leadership.MatchIndexes[2] = 2;
        _ = await election.StepAsync(token);
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
        _ = await Assert.That(scope.Leadership.Calls).IsEqualTo("promote:3,heartbeat");
        var starting = new FollowerLogAppendResult(true, string.Empty, 3, 2) { CampaignDeferred = true };
        scope.State.RecordFollowerReply(2, in starting);
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
        _ = scope.State.RecordFollowerContact(2, 3, canStand: true);
        scope.Leadership.MatchIndexes[2] = 1;
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
        await VerifyTransferAfterDrainAsync(scope, election, votes, dropHint, token);
    }

    /// <summary>A persisted joint configuration closes the first-tenure transfer window.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task JointVotingPreventsStartupTransfer(CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? call.Term - 1 : call.Term));
        await using var scope = await OpenAsync("expansion", members.Length, votes, preference: ("n3", true));
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], "n3", token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 2));
        await AppendLeaderEntryAsync(scope.Log, 2, token);

        var voters = new ReplicaVotingConfiguration(4, 0b0111, 0b1101);
        var joint = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], in voters);
        FollowerLogEntry[] entries = [new(3, 2, ReplicaVotingRecordCodec.Encode(joint))];
        var appended = await scope.Log.AppendAsync(new FollowerLogAppendRequest("n1", 2, 2, 2, 2, entries), token);
        _ = await Assert.That(appended.Success).IsTrue();

        scope.Leadership.MatchIndexes[2] = 3;
        _ = scope.State.RecordFollowerContact(2, 2, canStand: true);
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
        _ = await Assert.That(scope.Leadership.Calls).IsEqualTo("promote:2,heartbeat");
    }

    /// <summary>Only the first campaign gives the preferred voter a head start; a different voter can still elect.</summary>
    /// <param name="preferred">The catalog's preferred first leader.</param>
    /// <param name="term">The durable current term after opening the group.</param>
    /// <param name="milliseconds">The expected time until the first campaign of this process.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments("n1", 1UL, 100)]
    [Arguments("n2", 1UL, 1000)]
    [Arguments("n1", 3UL, 500)]
    [Arguments("n2", 3UL, 500)]
    public async Task PrefersOnlyTheInitialCampaign(string preferred, ulong term, int milliseconds, CancellationToken token)
    {
        const string group = "catalog-data";
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? 1 : call.Term));
        await using var scope = await OpenAsync(group, members.Length, votes, preference: (preferred, false));
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], preferred, token);
        _ = await scope.Log.ObserveTermAsync(term, token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        _ = await Assert.That(election.NextDelay()).IsEqualTo(TimeSpan.FromMilliseconds(milliseconds));
        scope.Time.Advance(TimeSpan.FromMilliseconds(milliseconds - 1));
        _ = await Assert.That((await election.StepAsync(token)).Event).IsEqualTo(ElectionEvent.None);
        scope.Time.Advance(TimeSpan.FromMilliseconds(1));
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, term + 1));
    }

    /// <summary>Later elections do not restore startup preference after a possibly committed leader entry.</summary>
    /// <param name="committed">Whether the old entry is known committed on this voter.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PreviousLeaderEntryPreventsFailback(bool committed, CancellationToken token)
    {
        string[] members = ["n1", "n2", "n3"];
        var votes = new ScriptedVotes(static call => new FollowerLogVoteResult(true, string.Empty, call.PreVote ? call.Term - 1 : call.Term));
        await using var scope = await OpenAsync("expansion", members.Length, votes, preference: ("n3", true));
        await ReplicaGroupGenesis.SeedAsync(scope.Log, [.. members], "n3", token);
        await AppendLeaderEntryAsync(scope.Log, 2, token, committed);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 3));

        scope.Leadership.MatchIndexes[2] = 2;
        _ = scope.State.RecordFollowerContact(2, 3, canStand: true);
        _ = await election.StepAsync(token);
        _ = await Assert.That(scope.State.HasAuthority).IsTrue();
        _ = await Assert.That(votes.TransferTargets).IsEmpty();
    }

    private static async Task AppendLeaderEntryAsync(FollowerLog log, ulong term, CancellationToken token, bool committed = true)
    {
        // The leadership fake reports the no-op's result. The real WAL still needs a prior-tenure suffix for election checks.
        var appended = await log.AppendAsync(new FollowerLogAppendRequest("n1", term, 1, 1, 0, new FollowerLogEntry[] { new(2, term, new byte[] { 1 }) }), token);
        _ = await Assert.That(appended.Success).IsTrue();
        if (committed)
            _ = await Assert.That((await log.AdvanceCommitAsync(2, token)).Success).IsTrue();
    }

    private static async Task VerifyTransferAfterDrainAsync(ElectionScope scope, ReplicaGroupElection election, ScriptedVotes votes, bool dropHint, CancellationToken token)
    {
        scope.Leadership.MatchIndexes[2] = 2;
        var retirement = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drained = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        scope.Leadership.DuringRetirement = () => _ = retirement.TrySetResult();
        scope.Leadership.RetireHold = drained;
        ReplicaRpcHeader hint = default;
        votes.TransferReply = header =>
        {
            hint = header;
            return dropHint ? Task.FromException(new IOException("The startup transfer hint was lost.")) : Task.CompletedTask;
        };

        var transferring = election.StepAsync(token);
        try
        {
            await retirement.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(scope.State.HasAuthority).IsFalse();
            _ = await Assert.That(votes.TransferTargets).IsEmpty();
            _ = await Assert.That(scope.Leadership.Calls).EndsWith("startup-fence:3:True,retire:False");
        }
        finally
        {
            _ = drained.TrySetResult(true);
        }

        _ = await Assert.That(await transferring).IsEqualTo(new ElectionOutcome(ElectionEvent.SteppedDown, 3));
        _ = await Assert.That(string.Join(',', votes.TransferTargets)).IsEqualTo("n3");
        _ = await Assert.That((hint.SenderNodeId, hint.Term, hint.EffectiveVoting!.Index)).IsEqualTo(("n1", 3UL, 1UL));
        _ = await Assert.That(scope.State.IsElectionDriven).IsTrue();
        scope.Time.Advance(election.NextDelay());
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, 4));
        _ = scope.State.RecordFollowerContact(2, 4, canStand: true);
        _ = await election.StepAsync(token);
        _ = await Assert.That(string.Join(',', votes.TransferTargets)).IsEqualTo("n3");
    }
}
