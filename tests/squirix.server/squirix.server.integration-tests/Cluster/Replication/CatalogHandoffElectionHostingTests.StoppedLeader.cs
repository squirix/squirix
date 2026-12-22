using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private enum DecisionFault
    {
        Partition = 0,
        CatalogExit = 1,
        SourceExit = 2,
        TargetExit = 3,
    }

    /// <summary>Delivers a competing decision to a new catalog leader after the old host stops with a sealed target.</summary>
    /// <param name="abortFirst">Whether the first decision on the successor aborts the attempt.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(120_000)]
    public Task CompetingDecisionsSurviveCatalogExit(bool abortFirst, CancellationToken token) =>
        CompetingDecision.VerifyAsync(abortFirst, DecisionFault.CatalogExit, token);

    /// <summary>Stops a data leader after sealing but before deciding and restores the winner after a seedless restart.</summary>
    /// <param name="source">Whether to stop the source instead of the target.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(120_000)]
    public Task SealedAttemptSurvivesDataLeaderExit(bool source, CancellationToken token) =>
        CompetingDecision.VerifyAsync(false, source ? DecisionFault.SourceExit : DecisionFault.TargetExit, token);

    private static class StoppedLeader
    {
        internal static async Task<Authority> ReplaceAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (Authority Metadata, Authority Source, Authority Target) leaders,
            DecisionFault fault,
            (CatalogCheckpoint Pending, RangeTransferRecord Proof) sealedAttempt,
            CancellationToken token)
        {
            var (pending, proof) = sealedAttempt;
            var victim = fault switch
            {
                DecisionFault.CatalogExit => leaders.Metadata,
                DecisionFault.SourceExit => leaders.Source,
                DecisionFault.TargetExit => leaders.Target,
                _ => throw new ArgumentOutOfRangeException(nameof(fault)),
            };
            var group = victim.Committer.GroupId;
            _ = await Assert.That(victim.Committer.Tenure!.Authorized).IsTrue();
            await victim.App.DisposeAsync();
            var next = await FindLeaderAsync(hosts, group, victim.App, token, TimeSpan.FromSeconds(25));
            _ = await Assert.That(next.Term).IsGreaterThan(victim.Term);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, victim.App, token, TimeSpan.FromSeconds(25));
            await WaitForCatalogAsync(metadata, pending.Revision, token);
            var recovered = metadata.App.Services.Require<CatalogHostState>().Current!;
            var id = proof.Identity;
            var original = RangeHandoffProof.Find(pending, id)!;
            await CompetingDecision.SameDecisionAsync(original, recovered, id);
            _ = await Assert.That(original.Decision).IsEqualTo(0UL);
            var pair = await CreateRace.FindAsync(hosts, (id.Parent.Owner.ToString("N"), id.Target.ToString("N")), victim.App, token);
            await CreateRace.WaitForViewsAsync(pair, pending.Revision, token);
            var frozen = await RangeHandoffDriver.ReadLocalAsync(pair.Source.Committer, id.Parent.Owner, id, token);
            _ = await Assert.That(frozen?.Identity).IsEqualTo(id);
            _ = await Assert.That(frozen!.Position).IsEqualTo(proof.Freeze);
            _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(pair.Target.Committer.GroupId, out var log)).IsTrue();
            _ = await Assert.That((await log!.GetStatusAsync(token)).CommitIndex).IsGreaterThanOrEqualTo(proof.Position.Index);
            _ = await Assert.That(pair.Target.Committer.Applier.AppliedIndex).IsGreaterThanOrEqualTo(proof.Position.Index);
            var staged = await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, id.Target, id, token);
            _ = await Assert.That(staged).IsEqualTo(proof);
            await CompetingDecision.VerifyDefaultFenceAsync(pair, id, token);
            await CreateRace.VerifyAsync(pair, ("stopped-while-sealed", id.Parent.Epoch, id.Parent.Epoch),
                (null, null), KeyInRange(id.Parent, "stopped-while-sealed"), null, token);
            await Console.Out.WriteLineAsync($"sealed {fault} group={group} victim={victim.Address} oldTerm={victim.Term} successor={next.Term} attempt={id.Attempt}".AsMemory(), token);
            return metadata;
        }
    }
}
