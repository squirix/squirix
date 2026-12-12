using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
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
            PendingBatch tail,
            CancellationToken token)
        {
            var before = metadata.App.Services.Require<CatalogHostState>().Current!;
            var claim = before.Transfers[0];
            _ = await Assert.That(claim.Cursor).IsEqualTo(Boundary);
            _ = await Assert.That(claim.Batch!.AttemptIndex).IsEqualTo(tail.Intent.AttemptIndex);
            await CursorWire.VerifyFencedAsync(pair, claim.Epoch, [NativeTail, RespTail, Missing], null, token);

            await cluster.Nodes.RestartWithoutGenesisAsync(token);
            var elected = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
            _ = await Assert.That(elected.Term).IsGreaterThan(metadata.Term);
            await WaitForCatalogAsync(elected, before.Revision, token);
            VerifyCursor(elected, tail);
            var recovered = elected.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(recovered.Transfers[0]).IsEqualTo(claim);
            _ = await Assert.That(recovered.Slots!.Find(claim.Slot)).IsEqualTo(before.Slots!.Find(claim.Slot));
            await FullRestart.VerifyIdentityAsync(cluster.Hosts, before, recovered, claim, token);
            var groups = (claim.Source.ToString("N"), claim.Target.ToString("N"));
            var leaders = await CreateRace.FindAsync(cluster.Hosts, groups, null, token);
            _ = await Assert.That(leaders.Source.Term).IsGreaterThan(pair.Source.Term);
            _ = await Assert.That(leaders.Target.Term).IsGreaterThan(pair.Target.Term);
            await CreateRace.WaitForViewsAsync(leaders, recovered.Revision, token);
            await CursorWire.ReadPrefixAsync(leaders.Target, claim.Epoch, Prefix, PrefixValue, true, token);
            await CursorWire.VerifyFencedAsync(leaders, claim.Epoch, [NativeTail, RespTail, Missing], null, token);

            var settled = await ResumeWorkerAsync(elected, claim.Slot, token);
            await VerifySingleOwnerAsync(leaders, settled, claim, token);
        }
    }
}
