using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Activate two ranges on one target in reverse seal order and verify durable neighboring writes.</summary>
    /// <param name="reverse">Swap the two sources.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(120_000)]
    public Task DelayedActivationKeepsNeighborReceipts(bool reverse, CancellationToken token) =>
        RunHandoffAsync(default, token, probe: (nodes, control, stopping) => PublishAsync(nodes, control, reverse, stopping));

    /// <summary>Retirement survives snapshot recovery and a previously valid stamp cannot serve hits or misses.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task CompactedRetirementRejectsStaleMirror(CancellationToken token) =>
        RunHandoffAsync(default, token, probe: RetirementAsync);

    private static async Task PublishAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, bool reverse, CancellationToken token)
    {
        var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
        var catalog = metadata.App.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
        var routes = catalog.Current!.Ranges!.Routes.DistinctBy(static route => route.Owner).Take(3).ToArray();
        _ = await Assert.That(routes.Length).IsEqualTo(3);
        var late = routes[reverse ? 1 : 0];
        var early = routes[reverse ? 0 : 1];
        var local = routes[2];
        var lateKey = KeyInRange(late, "late");
        var earlyKey = KeyInRange(early, "early");
        var neighbor = KeyInRange(local, "neighbor");
        var group = local.Owner.ToString("N");
        using (var writer = CreateBinaryChannel(metadata.Address))
        {
            var client = new CacheWireClient(writer);
            await VerifyWriteAsync(client, lateKey, token);
            await VerifyWriteAsync(client, earlyKey, token);
        }

        var first = await CursorHandoff.ReserveRangeAsync(metadata, late, local.Owner, Guid.NewGuid(), null, null, token);
        await CursorHandoff.AdvanceToAsync(metadata, first, CursorHandoff.CursorCut.Sealed, token);
        var second = await CursorHandoff.ReserveRangeAsync(metadata, early, local.Owner, Guid.NewGuid(), null, null, token);
        var target = await ResumeRangeAsync(nodes, null, second, catalog.Current!.Revision, earlyKey, token);
        var sibling = CreateWrite(earlyKey);
        sibling.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "sibling" } };
        var unrelated = CreateWrite(neighbor);
        unrelated.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "unrelated" } };
        using (var writer = CreateBinaryChannel(target.Address))
        {
            var client = new CacheWireClient(writer);
            _ = await client.SetEntryAsync(sibling, cancellationToken: token);
            _ = await client.SetEntryAsync(unrelated, cancellationToken: token);
        }

        var receipts = Receipts(target);
        _ = await Assert.That(receipts.Item1).IsGreaterThan(0UL);
        _ = await Assert.That(receipts.Item2).IsGreaterThan(receipts.Item1);
        await VerifyAsync(target, false);
        target = await ResumeRangeAsync(nodes, null, first, catalog.Current!.Revision, lateKey, token);
        await VerifyAsync(target, true);
        var revision = catalog.Current!.Revision;
        await control.RestartWithoutGenesisAsync(token);
        var restored = await FindLeaderAsync(nodes, group, null, token);
        await WaitForCatalogAsync(restored, revision, token);
        await VerifyAsync(restored, true);

        (ulong, ulong) Receipts(Authority leader)
        {
            var image = leader.Committer.Applier.RangePrefix!.Image;
            return (image.Receipts.Single(row => row.OperationId == sibling.OperationId).LogIndex,
                image.Receipts.Single(row => row.OperationId == unrelated.OperationId).LogIndex);
        }

        async Task VerifyAsync(Authority leader, bool active)
        {
            await VerifyValueAsync(leader.Address, earlyKey, "sibling", token);
            await VerifyValueAsync(leader.Address, neighbor, "unrelated", token);
            if (active)
                await VerifyValueAsync(leader.Address, lateKey, "catalog-ready", token);
            _ = await Assert.That(Receipts(leader)).IsEqualTo(receipts);
        }
    }

    private static async Task RetirementAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
    {
        var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
        var catalog = metadata.App.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
        var view = catalog.Current!;
        var parent = view.Ranges!.Routes.First();
        var group = parent.Owner.ToString("N");
        var source = await FindLeaderAsync(nodes, group, null, token);
        await WaitForCatalogAsync(source, view.Revision, token);
        var hit = KeyInRange(parent, "published");
        var miss = KeyInRange(parent, "missing");
        await CursorWire.WriteNativeAsync(source, parent.Epoch, hit, "before", token);
        var stamps = new[] { hit, miss }.Select(key => (Key: key, Hint: CursorWire.DirectHint(source, CursorWire.Cache, key, parent.Epoch))).ToArray();
        var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, Other(view.Groups!, parent.Owner), Guid.NewGuid(), null, null, token);
        await ResumeRangeAsync(nodes, null, id, catalog.Current!.Revision, hit, token);
        var revision = catalog.Current!.Revision;
        await WaitForCatalogAsync(source, revision, token);
        var retirement = source.Committer.Applier.RangePrefix!.ForkReplay().Latest(id.Attempt)!;
        _ = await Assert.That(retirement.Step).IsEqualTo(RangeTransferStep.Retire);
        _ = await Assert.That(await CompactCommittedPrefixAsync(source, token)).IsGreaterThanOrEqualTo(retirement.Position.Index);
        await control.RestartWithoutGenesisAsync(token);
        var restored = await FindLeaderAsync(nodes, group, null, token);
        await WaitForCatalogAsync(restored, revision, token);
        var prefix = restored.Committer.Applier.RangePrefix!;
        _ = await Assert.That(prefix.ForkReplay().Latest(id.Attempt)!.Step).IsEqualTo(RangeTransferStep.Retire);
        var former = restored.Committer;
        if (!former.Registry.TryGetLog(group, out var log))
            throw new InvalidOperationException("Missing restored source journal.");
        var before = (await log.GetStatusAsync(token)).LastLogIndex;
        using var channel = CreateBinaryChannel(restored.Address);
        foreach (var (key, hint) in stamps)
        {
            _ = await Assert.That(prefix.Image.Owned.Any(range => range.Id == parent.Id)).IsFalse();
            var address = new CacheKey(CursorWire.Cache, key);
            if (key == hit)
            {
                await former.Local.WaitUntilValueAsync(async (cache, stopping) =>
                    await cache.GetEntryAsync(address, stopping) != null, token);
            }

            var local = await former.Local.GetEntryAsync(address, token);
            _ = await Assert.That(local != null).IsEqualTo(key == hit);
            var lookup = new ReplicaReadLookup(former.Local, CursorWire.Cache, key, former);
            await former.ConfirmReadAsync(token);
            await CursorHandoff.RefusedAsync(lookup.GetEntryAsync(token).AsTask(), token);
            await CursorHandoff.RefusedAsync(former.CommitSetAsync(RpcOperationIdentity.New(), CursorWire.Cache, key,
                CursorHandoff.Value("invalid"), token), token);
            var unchanged = await former.Local.GetEntryAsync(address, token);
            _ = await Assert.That(unchanged?.ReplicaOrigin).IsEqualTo(local?.ReplicaOrigin);
            if (key == hit)
                _ = await Assert.That(System.Text.Encoding.UTF8.GetString(unchanged!.Value.Memory.Span)).IsEqualTo("before");
            var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            await CursorWire.VerifyNativeRefusalAsync(channel, hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, null, token);
            await CursorWire.VerifyNativeRefusalAsync(channel, hint with { Term = restored.Term }, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, null, token);
        }

        _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(before);
        _ = await Assert.That(NativeRangeAuthority.TryResolve(restored.App.Services.Require<CatalogHostState>().Current!, CursorWire.Cache, hit, out var current)).IsTrue();
        var back = await CursorHandoff.ReserveRangeAsync(await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token),
            current.Parent, parent.Owner, Guid.NewGuid(), null, null, token);
        var returned = await ResumeRangeAsync(nodes, null, back, revision, hit, token);
        await CursorWire.WriteNativeAsync(returned, parent.Epoch + 2, hit, "returned", token);
    }

    /// <summary>A frozen prefix rejects Native and RESP while the remaining interval still accepts writes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task FrozenRangeRefusesLiveTraffic(CancellationToken token) =>
        RunHandoffAsync(default, token, probe: CursorHandoff.LiveTrafficAsync);

    private static partial class CursorHandoff
    {
        internal static async Task LiveTrafficAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes.First();
            var keys = CursorKeys.For(parent);
            var target = Other(view.Groups!, parent.Owner);
            var pair = await CreateRace.FindAsync(nodes, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            await CursorWire.WriteNativeAsync(pair.Source, parent.Epoch, keys.Prefix, "preserved", token);
            var boundary = HandoffBoundary.FromKey(CursorWire.Cache, System.Text.Encoding.UTF8.GetBytes(keys.Prefix));
            var attempt = await ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, boundary, token);
            await AdvanceToAsync(metadata, attempt, CursorCut.Sealed, token);
            var pending = catalog.Current!;
            await CreateRace.WaitForViewsAsync(pair, pending.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, parent.Epoch, [keys.Prefix], null, token);
            await CursorWire.WriteNativeAsync(pair.Source, parent.Epoch, keys.NativeTail, "available", token);
            var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, pending.Revision, Proof(pending, attempt).Change);
            var result = await metadata.Committer.CommitCatalogAsync(new CatalogLogCommand(CatalogLogCommand.RangeVersion,
                pending.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: abort), token);
            _ = await Assert.That(Proof(result, attempt).Aborted).IsTrue();
            await AdvanceToAsync(metadata, attempt, CursorCut.Released, token, expectAbort: true);
            await CreateRace.WaitForViewsAsync(pair, catalog.Current!.Revision, token);
            await CursorWire.ReadAsync(pair.Source, parent.Epoch, (keys.Prefix, "preserved", keys.NativeTail, "available"), null, token);
            var retry = await ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            await AdvanceToAsync(metadata, retry, CursorCut.Released, token);
            var revision = catalog.Current!.Revision;
            await control.RestartWithoutGenesisAsync(token);
            var restored = await FindLeaderAsync(nodes, target.ToString("N"), null, token);
            await WaitForCatalogAsync(restored, revision, token);
            await CursorWire.ReadAsync(restored, parent.Epoch + 1, (keys.Prefix, "preserved", keys.NativeTail, "available"), null, token);
        }
    }
}
