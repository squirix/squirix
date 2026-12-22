using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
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

    /// <summary>Both data leaders exit while the same range has a published prefix and a decided, unpublished tail.</summary>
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
            CursorState state,
            bool targetFirst,
            CancellationToken token)
        {
            var decided = State(metadata);
            var proof = Proof(decided, state.Tail);
            _ = await Assert.That(proof.Decision).IsGreaterThan(proof.Reservation);
            _ = await Assert.That(proof.Published).IsEqualTo(0UL);
            _ = await Assert.That(pair.Source.Address).IsNotEqualTo(pair.Target.Address);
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
                await VerifyCursorAsync(decided, State(metadata), state);
                pair = await CreateRace.FindAsync(cluster.Hosts, state.Groups, null, token);
                if (loseTarget == targetFirst)
                    _ = await Assert.That((loseTarget ? pair.Source : pair.Target).Term).IsEqualTo(survivor.Term);
                await CreateRace.WaitForViewsAsync(pair, decided.Revision, token);
                await ReadPrefixAsync(pair.Target, state.Keys.Prefix, state.Prefix.Attempt, token);
                await VerifyFencedAsync(pair, state, token);
                await Console.Out.WriteLineAsync($"cursor range={state.Tail.Parent.Id:N} attempt={state.Tail.Attempt:N} targetExit={loseTarget} victim={victim.Address} oldTerm={victim.Term} successor={elected.Address} newTerm={elected.Term}".AsMemory(), token);
            }

            var settled = await ResumeWorkerAsync(metadata, state.Tail, token);
            await VerifySingleOwnerAsync(pair, settled, state, token);
        }

        private static async Task<CatalogCheckpoint> ResumeWorkerAsync(Authority metadata, RangeTransferIdentity tail, CancellationToken token)
        {
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var committers = services.Require<ReplicaGroupCommitters>();
            using var worker = new CatalogHandoffWorker(
                catalog,
                committers,
                services.Require<TimeProvider>(),
                services.Require<CatalogHandoffEvents>(),
                services.Require<CatalogHandoffLoad>(),
                services.Require<TopologyOptions>(),
                ConnectParticipants(services).RangePeers(catalog, committers, null));
            await worker.StartAsync(token);
            try
            {
                await (catalog, tail).WaitUntilAsync(
                    static state => RangeHandoffProof.Find(state.catalog.Current, state.tail) is { Released: > 0, Aborted: false },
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
            (Authority Source, Authority Target) pair, CatalogCheckpoint settled, CursorState state, CancellationToken token)
        {
            var route = settled.Ranges!.Routes[1];
            var tail = state.Tail;
            _ = await Assert.That((route.Owner, route.Epoch)).IsEqualTo((tail.Target, tail.Parent.Epoch + 1));
            _ = await Assert.That(Proof(settled, tail).Change.Successors[0]).IsEqualTo(route);
            _ = await Assert.That(settled.Ranges.Metadata.Overlays).IsEmpty();
            _ = await Assert.That(RangeHandoffWorker.Pending(settled)).IsEmpty();
            await CreateRace.WaitForViewsAsync(pair, settled.Revision, token);
            await ReadPrefixAsync(pair.Target, state.Keys.Prefix, Guid.Empty, token);
            await ReadTailAsync(pair.Target, state.Keys, NativeBefore, RespBefore, token);
            await WriteTailAsync(pair.Target, state.Keys, NativeAfter, RespAfter, token);
            await RefuseNativeAsync(pair.Source, state, false, token);
            await ReadTailAsync(pair.Target, state.Keys, NativeAfter, RespAfter, token);
        }
    }
}
