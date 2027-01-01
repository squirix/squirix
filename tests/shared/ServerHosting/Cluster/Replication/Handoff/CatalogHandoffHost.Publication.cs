using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static partial class CursorHandoff
    {
        internal static async Task LiveTrafficAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[0];
            var keys = CursorKeys.For(in parent);
            var target = Other(view.Groups!, parent.Owner);
            var pair = await CreateRace.FindAsync(nodes, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            await CursorWire.WriteNativeAsync(pair.Source, parent.Epoch, keys.Prefix, "preserved", token);
            var boundary = HandoffBoundary.FromKey(CursorWire.Cache, Encoding.UTF8.GetBytes(keys.Prefix));
            var attempt = await ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, boundary, token);
            await AdvanceToAsync(metadata, attempt, CursorCut.Sealed, token);
            var pending = catalog.Current!;
            await CreateRace.WaitForViewsAsync(pair, pending.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, parent.Epoch, [keys.Prefix], null, token);
            await CursorWire.WriteNativeAsync(pair.Source, parent.Epoch, keys.NativeTail, "available", token);
            var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, pending.Revision, Proof(pending, attempt).Change);
            var result = await metadata.Committer.CommitCatalogAsync(
                new CatalogLogCommand(CatalogLogCommand.RangeVersion, pending.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: abort),
                token);
            _ = await Assert.That(Proof(result, attempt).Aborted).IsTrue();
            await AdvanceToAsync(metadata, attempt, CursorCut.Released, token, true);
            await CreateRace.WaitForViewsAsync(pair, catalog.Current!.Revision, token);
            await CursorWire.ReadAsync(pair.Source, parent.Epoch, (keys.Prefix, "preserved", keys.NativeTail, "available"), null, token);
            var retry = await ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            await AdvanceToAsync(metadata, retry, CursorCut.Released, token);
            var revision = catalog.Current.Revision;
            await control.RestartWithoutGenesisAsync(token);
            var restored = await FindLeaderAsync(nodes, target.ToString("N"), null, token);
            await WaitForCatalogAsync(restored, revision, token);
            await CursorWire.ReadAsync(restored, parent.Epoch + 1, (keys.Prefix, "preserved", keys.NativeTail, "available"), null, token);
        }
    }

    private static class NeighborReceipts
    {
        internal static RangeRoute[] FirstOwners(ReadOnlySpan<RangeRoute> routes)
        {
            var result = new RangeRoute[3];
            var count = 0;
            foreach (ref readonly var route in routes)
            {
                if ((count > 0 && result[0].Owner == route.Owner) || (count > 1 && result[1].Owner == route.Owner))
                    continue;

                result[count++] = route;
                if (count == result.Length)
                    return result;
            }

            return result[..count];
        }

        internal static ulong Index(RangeGroupImage image, string operationId)
        {
            ulong? index = null;
            foreach (var row in image.Receipts)
            {
                if (!string.Equals(row.OperationId, operationId, StringComparison.Ordinal))
                    continue;
                if (index != null)
                    throw new InvalidOperationException("Multiple receipts match the operation.");
                index = row.LogIndex;
            }

            return index ?? ThrowHelper.Throw<ulong>(new InvalidOperationException("The operation has no receipt."));
        }

        internal static async Task<(Authority Leader, RangeTransferIdentity Transfer)> ReserveAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CatalogCheckpoint initial,
            Guid target,
            RangeRoute parent,
            string key,
            ulong minimum,
            CancellationToken token)
        {
            // Data writes and sealing can span a catalog election. Check the original plan before submitting it once.
            var leader = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(leader, minimum, token);
            var current = leader.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(current, "default", key, out var route)).IsTrue();
            _ = await Assert.That(route.Parent).IsEqualTo(parent);
            foreach (var id in new[] { parent.Owner, target })
            {
                var configuration = RangeDecisionLedger.Configuration(initial, id);
                _ = await Assert.That(configuration).IsGreaterThan(0UL);
                _ = await Assert.That(RangeDecisionLedger.Configuration(current, id)).IsEqualTo(configuration);
            }

            var transfer = await CursorHandoff.ReserveRangeAsync(leader, parent, target, Guid.NewGuid(), null, null, token);
            return (leader, transfer);
        }
    }

    private static class Publication
    {
        internal static async Task PublishNeighborsAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CursorHosts control,
            bool reverse,
            CancellationToken token,
            ReplicaNetworkFaults? election = null)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var initial = catalog.Current!;
            var routes = NeighborReceipts.FirstOwners(initial.Ranges!.Routes.AsSpan());
            _ = await Assert.That(routes.Length).IsEqualTo(3);
            var late = routes[reverse ? 1 : 0];
            var early = routes[reverse ? 0 : 1];
            var local = routes[2];
            var lateKey = KeyInRange(in late, "late");
            var earlyKey = KeyInRange(in early, "early");
            var neighbor = KeyInRange(in local, "neighbor");
            var group = local.Owner.ToString("N");
            await SeedNeighborsAsync(metadata, lateKey, earlyKey, token);

            if (election != null)
                await FullRestart.RangeRestart.ElectSuccessorAsync(nodes, metadata, election, token);

            var (owner, first) = await NeighborReceipts.ReserveAsync(nodes, initial, local.Owner, late, lateKey, initial.Revision, token);
            await CursorHandoff.AdvanceToAsync(owner, first, CursorHandoff.CursorCut.Sealed, token);
            var (next, second) = await NeighborReceipts.ReserveAsync(nodes, initial, local.Owner, early, earlyKey, Revision(owner), token);
            var target = await TransferRunner.ResumeRangeAsync(nodes, null, second, Revision(next), earlyKey, token);
            var (sibling, unrelated) = await WriteNeighborsAsync(target, earlyKey, neighbor, token);
            var receipts = await ReceiptsAsync(target);
            await VerifyReceiptOrderAsync(receipts);
            await VerifyAsync(target, false);
            target = await TransferRunner.ResumeRangeAsync(nodes, null, first, Revision(target), lateKey, token);
            await VerifyAsync(target, true);
            var revision = Revision(target);
            await control.RestartWithoutGenesisAsync(token);
            var restored = await FindLeaderAsync(nodes, group, null, token);
            await WaitForCatalogAsync(restored, revision, token);
            await VerifyAsync(restored, true);
            return;

            static ulong Revision(Authority node)
            {
                return node.App.Services.Require<CatalogHostState>().Current!.Revision;
            }

            async Task<(ulong, ulong)> ReceiptsAsync(Authority leader)
            {
                var image = (await leader.Committer.Applier.WaitForStablePrefixAsync(token)).Image;
                return (NeighborReceipts.Index(image, sibling.OperationId), NeighborReceipts.Index(image, unrelated.OperationId));
            }

            async Task VerifyAsync(Authority leader, bool active)
            {
                await VerifyValueAsync(leader.Address, earlyKey, "sibling", token);
                await VerifyValueAsync(leader.Address, neighbor, "unrelated", token);
                if (active)
                    await VerifyValueAsync(leader.Address, lateKey, "catalog-ready", token);
                _ = await Assert.That(await ReceiptsAsync(leader)).IsEqualTo(receipts);
            }
        }

        internal static async Task RetirementAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[0];
            var group = parent.Owner.ToString("N");
            var source = await FindLeaderAsync(nodes, group, null, token);
            await WaitForCatalogAsync(source, view.Revision, token);
            var hit = KeyInRange(in parent, "published");
            var miss = KeyInRange(in parent, "missing");
            await CursorWire.WriteNativeAsync(source, parent.Epoch, hit, "before", token);
            var stamps = Array.ConvertAll([hit, miss], key => (Key: key, Hint: CursorWire.DirectHint(source, CursorWire.Cache, key, parent.Epoch)));
            var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, Other(view.Groups!, parent.Owner), Guid.NewGuid(), null, null, token);
            _ = await TransferRunner.ResumeRangeAsync(nodes, null, id, catalog.Current!.Revision, hit, token);
            var revision = catalog.Current.Revision;
            await WaitForCatalogAsync(source, revision, token);
            var retired = await source.Committer.Applier.WaitForStablePrefixAsync(token);
            var retirement = retired.ForkReplay().Latest(id.Attempt)!;
            _ = await Assert.That(retirement.Step).IsEqualTo(RangeTransferStep.Retire);
            _ = await Assert.That(await TransferRunner.CompactCommittedPrefixAsync(source, token)).IsGreaterThanOrEqualTo(retirement.Position.Index);
            await control.RestartWithoutGenesisAsync(token);
            var restored = await FindLeaderAsync(nodes, group, null, token);
            await WaitForCatalogAsync(restored, revision, token);
            var prefix = await restored.Committer.Applier.WaitForStablePrefixAsync(token, retirement.Position.Index);
            _ = await Assert.That(prefix.ForkReplay().Latest(id.Attempt)!.Step).IsEqualTo(RangeTransferStep.Retire);
            var former = restored.Committer;
            if (!former.Registry.TryGetLog(group, out var log))
                throw new InvalidOperationException("Missing restored source journal.");
            var before = (await log.GetStatusAsync(token)).LastLogIndex;
            using var channel = CreateBinaryChannel(restored.Address);
            foreach (var stamp in stamps)
                await VerifyRetiredStampAsync(restored, channel, prefix, parent.Id, hit, stamp, token);

            _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(before);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(restored.App.Services.Require<CatalogHostState>().Current!, CursorWire.Cache, hit, out var current)).IsTrue();
            var back = await CursorHandoff.ReserveRangeAsync(
                await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token),
                current.Parent,
                parent.Owner,
                Guid.NewGuid(),
                null,
                null,
                token);
            var returned = await TransferRunner.ResumeRangeAsync(nodes, null, back, revision, hit, token);
            await CursorWire.WriteNativeAsync(returned, parent.Epoch + 2, hit, "returned", token);
        }

        private static async Task SeedNeighborsAsync(Authority metadata, string lateKey, string earlyKey, CancellationToken token)
        {
            using var writer = CreateBinaryChannel(metadata.Address);
            var client = new CacheWireClient(writer);
            await VerifyWriteAsync(client, lateKey, token);
            await VerifyWriteAsync(client, earlyKey, token);
        }

        private static async Task VerifyReceiptOrderAsync((ulong Sibling, ulong Unrelated) receipts)
        {
            _ = await Assert.That(receipts.Sibling).IsGreaterThan(0UL);
            _ = await Assert.That(receipts.Unrelated).IsGreaterThan(receipts.Sibling);
        }

        private static async Task VerifyRetiredStampAsync(
            Authority restored,
            PublicBinaryChannel channel,
            RangeServingPrefix prefix,
            Guid parentId,
            string hit,
            (string Key, ClusterDirectHint Hint) stamp,
            CancellationToken token)
        {
            var former = restored.Committer;
            var (key, hint) = stamp;
            var ownsParent = false;
            foreach (var range in prefix.Image.Owned)
            {
                if (range.Id == parentId)
                {
                    ownsParent = true;
                    break;
                }
            }

            _ = await Assert.That(ownsParent).IsFalse();
            var address = new CacheKey(CursorWire.Cache, key);
            if (string.Equals(key, hit, StringComparison.Ordinal))
                await former.Local.WaitUntilValueAsync(async (cache, stopping) => await cache.GetEntryAsync(address, stopping) != null, token);

            var local = await former.Local.GetEntryAsync(address, token);
            _ = await Assert.That(local != null).IsEqualTo(string.Equals(key, hit, StringComparison.Ordinal));
            var lookup = new ReplicaReadLookup(former.Local, CursorWire.Cache, key, former);
            await former.ConfirmReadAsync(token);
            await CursorHandoff.RefusedAsync(lookup.GetEntryAsync(token).AsTask(), token);
            await CursorHandoff.RefusedAsync(former.CommitSetAsync(RpcOperationIdentity.New(), CursorWire.Cache, key, CursorHandoff.Value("invalid"), token), token);
            var unchanged = await former.Local.GetEntryAsync(address, token);
            _ = await Assert.That(unchanged?.ReplicaOrigin).IsEqualTo(local?.ReplicaOrigin);
            if (string.Equals(key, hit, StringComparison.Ordinal))
                _ = await Assert.That(Encoding.UTF8.GetString(unchanged!.Value.Memory.Span)).IsEqualTo("before");
            var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            await CursorWire.VerifyNativeRefusalAsync(channel, hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, null, token);
            await CursorWire.VerifyNativeRefusalAsync(channel, hint with { Term = restored.Term }, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, null, token);
        }

        private static async Task<(SetEntryAsyncRequest Sibling, SetEntryAsyncRequest Unrelated)> WriteNeighborsAsync(
            Authority target,
            string earlyKey,
            string neighbor,
            CancellationToken token)
        {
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

            return (sibling, unrelated);
        }
    }
}
