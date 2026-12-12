using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private enum CursorSchedule
    {
        None = 0,
        AfterPublication = 1,
        SourceFirst = 2,
        TargetFirst = 3,
        RestartFrozen = 4,
        RestartDecided = 5,
    }

    /// <summary>Both data leaders exit while the same slot has a published prefix and a decided, unpublished tail.</summary>
    /// <param name="replicas">Voting replicas in each group.</param>
    /// <param name="targetFirst">Whether to stop the target leader first.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3, false)]
    [Arguments(3, true)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    [Timeout(120_000)]
    public Task CursorSurvivesBothExitsBeforePublication(int replicas, bool targetFirst, CancellationToken token)
    {
        var schedule = targetFirst ? CursorSchedule.TargetFirst : CursorSchedule.SourceFirst;
        return replicas == 3
            ? CursorHandoff.RunExpandedAsync(schedule, token)
            : RunHandoffAsync(default, token, replicas: replicas, cursor: schedule);
    }

    private static partial class CursorHandoff
    {
        private static async Task ReplaceBeforePublicationAsync(
            ((ServerApplication App, Uri Address)[] Hosts, Func<Uri, CancellationToken, Task> Restart) cluster,
            (Authority Source, Authority Target) pair,
            Authority metadata,
            PendingBatch tail,
            bool targetFirst,
            CancellationToken token)
        {
            var decided = metadata.App.Services.Require<CatalogHostState>().Current!;
            var claim = decided.Transfers[0];
            _ = await Assert.That(claim.Batch!.Decision).IsNotNull();
            _ = await Assert.That(claim.Batch.AttemptIndex).IsEqualTo(tail.Intent.AttemptIndex);
            _ = await Assert.That(pair.Source.Address).IsNotEqualTo(pair.Target.Address);
            var groups = (pair.Source.Committer.GroupId, pair.Target.Committer.GroupId);
            foreach (var loseTarget in new[] { targetFirst, !targetFirst })
            {
                var victim = loseTarget ? pair.Target : pair.Source;
                var survivor = loseTarget ? pair.Source : pair.Target;
                await victim.App.DisposeAsync();
                var elected = await FindLeaderAsync(cluster.Hosts, victim.Committer.GroupId, victim.App, token, TimeSpan.FromSeconds(30));
                _ = await Assert.That(elected.Term).IsGreaterThan(victim.Term);
                await WaitForCatalogAsync(elected, decided.Revision, token);
                await cluster.Restart(victim.Address, token);
                metadata = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, decided.Revision, token);
                VerifyCursor(metadata, tail);
                var current = metadata.App.Services.Require<CatalogHostState>().Current!;
                _ = await Assert.That(current.Transfers[0]).IsEqualTo(claim);
                _ = await Assert.That(current.Slots!.Find(claim.Slot)).IsEqualTo(decided.Slots!.Find(claim.Slot));
                pair = await CreateRace.FindAsync(cluster.Hosts, groups, null, token);
                if (loseTarget == targetFirst)
                    _ = await Assert.That((loseTarget ? pair.Source : pair.Target).Term).IsEqualTo(survivor.Term);
                await CreateRace.WaitForViewsAsync(pair, decided.Revision, token);
                await CursorWire.ReadPrefixAsync(pair.Target, claim.Epoch, Prefix, PrefixValue, true, token);
                await CursorWire.VerifyFencedAsync(pair, claim.Epoch, [NativeTail, RespTail, Missing], null, token);
                await Console.Out.WriteLineAsync($"cursor slot={claim.Slot} attempt={tail.Intent.AttemptIndex} cursor={claim.CursorIndex} targetExit={loseTarget} victim={victim.Address} oldTerm={victim.Term} successor={elected.Address} newTerm={elected.Term}".AsMemory(), token);
            }

            var settled = await ResumeWorkerAsync(metadata, claim.Slot, token);
            await VerifySingleOwnerAsync(pair, settled, claim, token);
        }

        private static async Task<CatalogCheckpoint> ResumeWorkerAsync(Authority metadata, int slot, CancellationToken token)
        {
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var options = new TopologyOptions(services.Require<TopologyOptions>().Peers) { RebalanceDiagnosticSlot = slot };
            using var worker = new CatalogHandoffWorker(
                catalog,
                services.Require<ReplicaGroupCommitters>(),
                ConnectParticipants(services),
                services.Require<TimeProvider>(),
                services.Require<CatalogHandoffEvents>(),
                services.Require<CatalogHandoffLoad>(),
                options);
            await worker.StartAsync(token);
            try
            {
                await (catalog, slot).WaitUntilAsync(
                    static state => CatalogTransferLedger.Find(state.catalog.Current!.Transfers, state.slot) == null,
                    TimeSpan.FromSeconds(30),
                    TimeProvider.System,
                    token);
                return catalog.Current!;
            }
            finally
            {
                await worker.StopAsync(token);
                await worker.ExecuteTask!;
            }
        }

        private static async Task VerifySingleOwnerAsync(
            (Authority Source, Authority Target) pair, CatalogCheckpoint settled, CatalogTransferClaim claim, CancellationToken token)
        {
            var owner = settled.Slots!.Find(claim.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((claim.Target, claim.Epoch + 1));
            _ = await Assert.That(CatalogTransferLedger.Find(settled.Transfers, claim.Slot)).IsNull();
            await CreateRace.WaitForViewsAsync(pair, settled.Revision, token);
            await CursorWire.ReadPrefixAsync(pair.Target, owner.Epoch, Prefix, PrefixValue, false, token);
            await CursorWire.ReadAsync(pair.Target, owner.Epoch, (NativeTail, NativeBefore, RespTail, RespBefore), null, token);
            await CursorWire.WriteAsync(pair.Target, owner.Epoch, (NativeTail, NativeAfter, RespTail, RespAfter), null, token);
            await CursorWire.VerifyRefusedAsync(pair.Source, claim.Epoch, [Prefix, NativeTail, RespTail, Missing], false, null, token);
            await CursorWire.ReadAsync(pair.Target, owner.Epoch, (NativeTail, NativeAfter, RespTail, RespAfter), null, token);
        }
    }
}
