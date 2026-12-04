using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Cluster.Replication.ElectionTestDoubles;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Checks campaign timing for a catalog-authorized group with a preferred first leader.</summary>
public sealed class ReplicaPreferredElectionTests
{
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
        await using var scope = await OpenAsync(group, members.Length, votes, preferredInitialLeader: preferred);
        await CatalogDataGroupLog.SeedAsync(scope.Log, new CatalogGroupPlan(Guid.NewGuid(), Guid.NewGuid(), preferred, [.. members]), token);
        _ = await scope.Log.ObserveTermAsync(term, token);
        var election = CreateElection(scope, members);
        _ = await election.StepAsync(token);
        _ = await Assert.That(election.NextDelay()).IsEqualTo(TimeSpan.FromMilliseconds(milliseconds));
        scope.Time.Advance(TimeSpan.FromMilliseconds(milliseconds - 1));
        _ = await Assert.That((await election.StepAsync(token)).Event).IsEqualTo(ElectionEvent.None);
        scope.Time.Advance(TimeSpan.FromMilliseconds(1));
        _ = await Assert.That(await election.StepAsync(token)).IsEqualTo(new ElectionOutcome(ElectionEvent.Authorized, term + 1));
    }
}
