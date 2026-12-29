using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private enum DecisionFault
    {
        Partition = 0,
        CatalogExit = 1,
        SourceExit = 2,
        TargetExit = 3,
    }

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
            await CreateRace.VerifyAsync(
                pair,
                ("stopped-while-sealed", id.Parent.Epoch, id.Parent.Epoch),
                (null, null),
                KeyInRange(id.Parent, "stopped-while-sealed"),
                null,
                token);
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                $"sealed {fault} group={group} victim={victim.Address} oldTerm={victim.Term} successor={next.Term} attempt={id.Attempt}".AsMemory(),
                token);
            return metadata;
        }
    }
}
