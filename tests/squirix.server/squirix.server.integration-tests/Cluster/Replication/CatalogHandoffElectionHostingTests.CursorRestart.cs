using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Recovers a published prefix and a fenced tail after every voter restarts without genesis.</summary>
    /// <param name="decided">Whether the tail decision is durable before shutdown.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(155_000)]
    public Task RestartWithPartialCursor(bool decided, CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: 5, cursor: decided ? CursorSchedule.RestartDecided : CursorSchedule.RestartFrozen);

    private static partial class CursorHandoff
    {
        private static async Task RestartCursorAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Nodes) cluster,
            Authority metadata,
            (Authority Source, Authority Target) pair,
            CursorState state,
            CancellationToken token)
        {
            var before = State(metadata);
            var tail = Proof(before, state.Tail);
            _ = await Assert.That(tail.Change.After).IsEqualTo(state.Prefix.Through);
            _ = await Assert.That(tail.Published).IsEqualTo(0UL);
            await VerifyFencedAsync(pair, state, token);

            await cluster.Nodes.RestartWithoutGenesisAsync(token);
            var elected = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
            _ = await Assert.That(elected.Term).IsGreaterThan(metadata.Term);
            await WaitForCatalogAsync(elected, before.Revision, token);
            var recovered = State(elected);
            await VerifyCursorAsync(before, recovered, state);
            _ = await Assert.That(recovered.ClusterId).IsEqualTo(before.ClusterId);
            foreach (var group in new[] { state.Tail.Parent.Owner, state.Tail.Target })
            {
                var prior = before.Groups!.FindPlacement(group)!;
                var active = recovered.Groups!.FindPlacement(group)!;
                _ = await Assert.That(active.Proof).IsEqualTo(prior.Proof);
                _ = await Assert.That(active.EffectiveVoters.AsSpan().SequenceEqual(prior.EffectiveVoters.AsSpan())).IsTrue();
            }

            foreach (var (app, _) in cluster.Hosts)
            {
                var catalog = app.Services.Require<CatalogHostState>();
                await (catalog, recovered.Revision).WaitUntilAsync(static view => view.catalog.Current?.Revision >= view.Revision, token);
                var identity = catalog.Genesis!;
                _ = await Assert.That(identity.Manifest.ClusterId).IsEqualTo(before.ClusterId);
                _ = await Assert.That(identity.LocalIncarnation).IsEqualTo(before.Membership!.FindNode(catalog.LocalNodeId)!.Incarnation);
            }

            var leaders = await CreateRace.FindAsync(cluster.Hosts, state.Groups, null, token);
            _ = await Assert.That(leaders.Source.Term).IsGreaterThan(pair.Source.Term);
            _ = await Assert.That(leaders.Target.Term).IsGreaterThan(pair.Target.Term);
            await CreateRace.WaitForViewsAsync(leaders, recovered.Revision, token);
            await ReadPrefixAsync(leaders.Target, state.Keys.Prefix, state.Prefix.Attempt, token);
            await VerifyFencedAsync(leaders, state, token);

            var settled = await ResumeWorkerAsync(elected, state.Tail, token);
            await VerifySingleOwnerAsync(leaders, settled, state, token);
        }
    }
}
