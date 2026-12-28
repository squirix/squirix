using System;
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

/// <summary>Drives independent catalog and data elections across a committed voter replacement.</summary>
public sealed class RangeFailoverElectionTests
{
    /// <summary>A promoted learner must win its own majority even while the catalog has a leader.</summary>
    /// <param name="replicas">Data voting replication factor.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task JoinedVoterRecoversWithoutCatalog(int replicas, CancellationToken token)
    {
        var restored = false;
        var catalogOnline = true;
        var votes = new ScriptedVotes(call =>
            (replicas == 5 && string.Equals(call.NodeId, "n3", StringComparison.Ordinal)) || (restored && string.Equals(call.NodeId, "n2", StringComparison.Ordinal))
                ? Grant(call)
                : null);
        await using var catalog = await OpenAsync(CatalogLogCommand.GroupId, 3, new ScriptedVotes(call => catalogOnline ? Grant(call) : null));
        await using var data = await OpenAsync("ca051045c2484e678ab55d5b9d1c7164", replicas, votes);
        string[] members = replicas == 3 ? ["n1", "n2", "n3", "n4"] : ["n1", "n2", "n3", "n4", "n5", "n6"];
        var current = (1UL << replicas) - 1;
        var original = current << 1;
        await CommitAsync(data, members, 1, original, original, token);
        var control = CreateElection(catalog, ["n1", "n2", "n3"]);
        var election = CreateElection(data, members[..replicas]);
        _ = await control.StepAsync(token);
        _ = await election.StepAsync(token);
        _ = await Assert.That(await TickAsync(catalog, control, token)).IsEqualTo(ElectionEvent.Authorized);
        _ = await Assert.That(await TickAsync(data, election, token)).IsEqualTo(ElectionEvent.PreVoteLost);
        _ = await Assert.That(votes.GetCalls()).IsEmpty();

        await CommitAsync(data, members, 2, original, current, token);
        await CommitAsync(data, members, 3, current, current, token);
        _ = await Assert.That(await TickAsync(data, election, token)).IsEqualTo(ElectionEvent.PreVoteLost);
        _ = await Assert.That(votes.GetCalls().Length).IsGreaterThan(0);
        _ = await Assert.That((catalog.State.HasAuthority, data.State.HasAuthority)).IsEqualTo((true, false));

        catalogOnline = false;
        _ = await Assert.That(await TickAsync(catalog, control, token)).IsEqualTo(ElectionEvent.SteppedDown);
        _ = await Assert.That(await TickAsync(catalog, control, token)).IsEqualTo(ElectionEvent.PreVoteLost);
        restored = true;
        _ = await Assert.That(await TickAsync(data, election, token)).IsEqualTo(ElectionEvent.Authorized);
        _ = await Assert.That((catalog.State.HasAuthority, data.State.HasAuthority)).IsEqualTo((false, true));
        var elected = await data.Log.GetStatusAsync(token);
        _ = await Assert.That(elected.VotedFor).IsEqualTo("n1");

        restored = false;
        _ = await Assert.That(await TickAsync(data, election, token)).IsEqualTo(ElectionEvent.SteppedDown);
        _ = await Assert.That(data.State.HasAuthority).IsFalse();
        _ = await Assert.That(await TickAsync(data, election, token)).IsEqualTo(ElectionEvent.PreVoteLost);
        restored = true;
        _ = await Assert.That(await TickAsync(data, election, token)).IsEqualTo(ElectionEvent.Authorized);
        _ = await Assert.That((await data.Log.GetStatusAsync(token)).CurrentTerm).IsGreaterThan(elected.CurrentTerm);
        foreach (var call in votes.GetCalls())
            _ = await Assert.That(string.Equals(call.NodeId, members[^1], StringComparison.Ordinal)).IsFalse();
    }

    private static async Task CommitAsync(ElectionScope data, string[] members, ulong index, ulong oldSet, ulong newSet, CancellationToken token)
    {
        var voting = new ReplicaVotingConfiguration(members.Length, oldSet, newSet);
        var record = new ReplicaVotingRecord(index, 1, [.. members], in voting);
        var entry = new FollowerLogEntry(index, 1, ReplicaVotingRecordCodec.Encode(record));
        var append = new FollowerLogAppendRequest("n2", 1, index - 1, index == 1 ? 0UL : 1UL, index - 1, new[] { entry });
        _ = await Assert.That((await data.Log.AppendAsync(append, token)).Success).IsTrue();
        _ = await data.Log.AdvanceCommitAsync(index, token);
        _ = await data.Log.AdvanceAppliedAsync(index, token);
    }

    private static FollowerLogVoteResult Grant(VoteCall call) => new(true, string.Empty, call.PreVote ? 0UL : call.Term);

    private static async Task<ElectionEvent> TickAsync(ElectionScope scope, ReplicaGroupElection driver, CancellationToken token)
    {
        scope.Time.Advance(Options.ElectionTimeout);
        return (await driver.StepAsync(token)).Event;
    }
}
