using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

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
            (CatalogCheckpoint Pending, CatalogTransferDecision Proof) sealedAttempt,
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
            var claim = pending.Transfers[0];
            _ = await Assert.That(CatalogTransferLedger.Find(recovered.Transfers, claim.Slot)).IsEqualTo(claim);
            _ = await Assert.That(claim.Batch!.DecisionIndex).IsEqualTo(0UL);
            _ = await Assert.That(recovered.Slots!.Find(claim.Slot)).IsEqualTo(pending.Slots!.Find(claim.Slot));
            var pair = await CreateRace.FindAsync(hosts, (claim.Source.ToString("N"), claim.Target.ToString("N")), victim.App, token);
            await CreateRace.WaitForViewsAsync(pair, pending.Revision, token);
            await Task.WhenAll(pair.Source.Committer.ConfirmReadAsync(token), pair.Target.Committer.ConfirmReadAsync(token));
            var frozen = pair.Source.Committer.Applier.SourceAuthority!.Read(claim.Slot)?.Frozen;
            _ = await Assert.That(frozen).IsNotNull();
            _ = await Assert.That(claim.Names(frozen!.Intent)).IsTrue();
            _ = await Assert.That(frozen.Position).IsEqualTo(proof.Freeze);
            _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(pair.Target.Committer.GroupId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            _ = await Assert.That(pair.Target.Committer.Applier.AppliedIndex).IsGreaterThanOrEqualTo(proof.Ready.Index);
            var staged = await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token);
            _ = await Assert.That(staged).IsNotNull();
            _ = await Assert.That(staged!.Intent).IsEqualTo(frozen.Intent);
            _ = await Assert.That(staged.SourceFreeze).IsEqualTo(proof.Freeze);
            _ = await Assert.That(staged.Ready).IsEqualTo(proof.Ready);
            _ = await Assert.That(staged.Digest).IsEqualTo(proof.ManifestDigest);
            await CompetingDecision.VerifyDefaultFenceAsync(pair, claim.Epoch, token);
            await CreateRace.VerifyAsync(pair, ("stopped-while-sealed", claim.Epoch, claim.Epoch), (null, null), CompetingDecision.Tag, token);
            await Console.Out.WriteLineAsync($"sealed {fault} group={group} victim={victim.Address} oldTerm={victim.Term} successor={next.Address} newTerm={next.Term} catalogTerm={metadata.Term} attempt={claim.Batch.AttemptIndex}".AsMemory(), token);
            return metadata;
        }

        internal static async Task VerifyDecisionAsync(
            CatalogCheckpoint accepted, CatalogCheckpoint replayed, CatalogTransferDecision proof, bool abortFirst, CancellationToken token)
        {
            var winner = accepted.Transfers[0];
            var terminal = winner.Batch!;
            _ = await Assert.That(terminal.DecisionIndex).IsGreaterThan(terminal.AttemptIndex);
            _ = await Assert.That(terminal.DecisionIndex).IsEqualTo(accepted.Revision);
            _ = await Assert.That(terminal.IsAborted).IsEqualTo(abortFirst);
            if (abortFirst)
                _ = await Assert.That(terminal.Decision).IsNull();
            else
                _ = await Assert.That(terminal.Decision).IsEqualTo(proof);
            _ = await Assert.That(replayed.Revision).IsGreaterThan(accepted.Revision);
            _ = await Assert.That(replayed.Transfers[0]).IsEqualTo(winner);
            await Console.Out.WriteLineAsync($"attempt={terminal.AttemptIndex} abortFirst={abortFirst} winner={terminal.DecisionIndex} delayed={replayed.Revision}".AsMemory(), token);
        }
    }
}
