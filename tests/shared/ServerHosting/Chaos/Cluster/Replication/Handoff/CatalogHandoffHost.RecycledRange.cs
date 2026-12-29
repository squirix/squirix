using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal static class RecycledRange
    {
        internal static async Task<Uri> LeaderAsync((ServerApplication App, Uri Address)[] hosts, string group, CancellationToken token) =>
            (await FindLeaderAsync(hosts, group, null, token)).Address;

        internal static async Task<(ServerApplication First, ServerApplication Second)> MetadataPairAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
        {
            var leader = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            return (leader.App, leader.App == hosts[0].App ? hosts[1].App : hosts[0].App);
        }

        internal static async Task ReplayAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ServerApplication former,
            RangePeerFrame request,
            string key,
            Action<string> stage,
            CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var old = request.Identity;
            var state = metadata.App.Services.Require<CatalogHostState>().Current!;
            var previous = RangeHandoffProof.Find(state, old)!;
            _ = await Assert.That(previous.Released).IsGreaterThan(0UL);
            stage("replay-reserve");
            var pending = await ReserveAsync(metadata, Resolve(state, key), old.Target, token);
            var active = RangeHandoffWorker.Pending(pending)[0].Identity;
            _ = await Assert.That(RangeHandoffProof.Find(pending, active)!.Reservation).IsGreaterThan(previous.Reservation);
            _ = await Assert.That(active.Attempt).IsNotEqualTo(old.Attempt);
            var current = await FindLeaderAsync(hosts, old.Parent.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(current, pending.Revision, token);
            stage("replay-refuse-old-freeze");
            await RefuseOldFreezeAsync(current, former, request, token);
            stage("replay-check-value");
            using var channel = CreateBinaryChannel(current.Address);
            var client = new CacheWireClient(channel);
            var read = new GetValueAsyncRequest { CacheName = "default", Key = key };
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
            const string updated = "after-replay";
            var write = CreateWrite(key);
            write.Entry = new NodeCacheEntry<object?> { Value = updated, Version = 2 }.MapToWire();
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(current.Address, key, updated, token);
            stage("replay-complete-transfer");
            var published = await CompleteAsync(metadata, active, token);
            var owner = Resolve(published, key);
            _ = await Assert.That((owner.Owner, owner.Epoch)).IsEqualTo((old.Target, old.Parent.Epoch + 3));
            stage("replay-verify-target");
            var target = await FindLeaderAsync(hosts, old.Target.ToString("N"), null, token);
            await WaitForCatalogAsync(target, published.Revision, token);
            await VerifyValueAsync(target.Address, key, updated, token);
        }

        internal static async Task<RangePeerFrame> ReturnAsync((ServerApplication App, Uri Address)[] hosts, RangeRoute owner, string key, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var target = Other(catalog.Current!.Groups!, owner.Owner);
            var first = await ReserveAsync(metadata, owner, target, token);
            var source = await FindLeaderAsync(hosts, owner.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(source, first.Revision, token);
            var identity = RangeHandoffWorker.Pending(first)[0].Identity;
            var captured = await CaptureFreezeAsync(metadata, source, first, identity, token);
            var away = await CompleteAsync(metadata, identity, token);
            var next = Resolve(away, key);
            _ = await Assert.That((next.Owner, next.Epoch)).IsEqualTo((target, owner.Epoch + 1));
            var second = await ReserveAsync(metadata, next, owner.Owner, token);
            var returned = await CompleteAsync(metadata, RangeHandoffWorker.Pending(second)[0].Identity, token);
            var final = Resolve(returned, key);
            _ = await Assert.That((final.Owner, final.Epoch)).IsEqualTo((owner.Owner, owner.Epoch + 2));
            _ = await Assert.That(RangeHandoffWorker.Pending(returned)).IsEmpty();
            _ = await Assert.That(await TransferRunner.CompactCommittedPrefixAsync(metadata, token)).IsGreaterThanOrEqualTo(returned.Revision);
            return captured;
        }

        private static async Task<RangePeerFrame> CaptureFreezeAsync(
            Authority metadata,
            Authority source,
            CatalogCheckpoint state,
            RangeTransferIdentity identity,
            CancellationToken token)
        {
            var request = new RangePeerFrame
            {
                Action = RangePeerAction.Append,
                Group = identity.Parent.Owner,
                Identity = identity,
                Term = source.Term,
                Record = RangeHandoffProgress.ParticipantStep(state, identity, null, null),
            };
            var bytes = request.ToByteArray();
            var services = metadata.App.Services;
            RangePeerFrame? response;
            if (source.App == metadata.App)
            {
                var handler = services.Require<IRangeHandoffHandler>();
                response = await handler.ExecuteRangeAsync(services.Require<CatalogHostState>().LocalNodeId, RangePeerFrame.Parser.ParseFrom(bytes), token);
            }
            else
            {
                var remote = source.App.Services.Require<CatalogHostState>().LocalNodeId;
                using var channel = services.Require<IServerClientPool>().LeaseChannel(remote, token);
                response = await channel.Client.SendAsync(PeerOperation.RangeHandoff, request, RangePeerFrame.Parser, channel.Token);
            }

            var captured = RangePeerFrame.Parser.ParseFrom(bytes);
            _ = await Assert.That(response!.Record!.Identity).IsEqualTo(captured.Identity);
            _ = await Assert.That(response.Record.Step).IsEqualTo(RangeTransferStep.Freeze);
            _ = await Assert.That(response.Record.Position.Term).IsEqualTo(captured.Term);
            return captured;
        }

        private static async Task<CatalogCheckpoint> CompleteAsync(Authority metadata, RangeTransferIdentity identity, CancellationToken token)
        {
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var peers = ConnectParticipants(services).RangePeers(catalog, services.Require<ReplicaGroupCommitters>(), null);
            var driver = new RangeHandoffDriver(new RangeBatchScheduler(TimeProvider.System), catalog.LocalNodeId, peers);
            Exception? lastFailure = null;
            var advances = 0;
            var idle = 0;
            try
            {
                await (catalog, driver, identity).WaitUntilValueAsync(
                    async (work, stopping) =>
                    {
                        var state = work.catalog.Current!;
                        if (RangeHandoffProof.Find(state, work.identity) is { Released: > 0, Aborted: false })
                            return true;

                        try
                        {
                            if (await work.driver.AdvanceAsync(state, RangeHandoffWorker.Pending(state), stopping))
                                advances++;
                            else
                                idle++;
                        }
                        catch (Exception error) when (CatalogHandoffWorker.Retryable(error))
                        {
                            lastFailure = error;
                        }

                        return false;
                    },
                    TimeSpan.FromSeconds(10),
                    token);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                var current = catalog.Current!;
                var proof = RangeHandoffProof.Find(current, identity);
                TestContext.GetRequiredCurrent().Output.WriteLine(
                    $"Cancelled attempt={identity.Attempt:N} catalog={current.Revision} decision={proof?.Decision} published={proof?.Published} released={proof?.Released} advances={advances} idle={idle} lastFailure={lastFailure?.GetType().Name}");
                throw;
            }
            catch (TimeoutException timeout)
            {
                var current = catalog.Current!;
                var proof = RangeHandoffProof.Find(current, identity);
                throw new TimeoutException(
                    $"Attempt {identity.Attempt:N}, catalog {current.Revision}, decision {proof?.Decision}, publication {proof?.Published}, released {proof?.Released}, advances {advances}, idle {idle}, last failure {lastFailure}",
                    timeout);
            }

            return catalog.Current!;
        }

        private static async Task RefuseOldFreezeAsync(Authority current, ServerApplication former, RangePeerFrame request, CancellationToken token)
        {
            var receiver = current.App.Services.Require<CatalogHostState>();
            var remote = receiver.LocalNodeId;
            var pool = former.Services.Require<IServerClientPool>();
            using var lease = pool.LeaseChannel(remote, token);
            var pending = lease.Client.SendAsync(PeerOperation.RangeHandoff, request, RangePeerFrame.Parser, lease.Token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            var sender = former.Services.Require<CatalogHostState>().LocalNodeId;
            var expected = receiver.IsMetadataVoter(sender) ? FrameStatus.Unavailable : FrameStatus.PermissionDenied;
            _ = await Assert.That(error.StatusCode).IsEqualTo(expected);
            var handler = current.App.Services.Require<IRangeHandoffHandler>();
            var retargeted = new RangePeerFrame
            {
                Action = request.Action,
                Group = request.Group,
                Identity = request.Identity,
                Term = current.Term,
                Record = request.Record,
            };
            _ = await Assert.That(await handler.ExecuteRangeAsync("n1", retargeted, token)).IsNull();
            var owner = RangeHandoffWorker.Pending(receiver.Current!)[0].Identity.Parent;
            _ = await Assert.That((owner.Owner, owner.Epoch)).IsEqualTo((request.Identity.Parent.Owner, request.Identity.Parent.Epoch + 2));
        }

        private static async Task<CatalogCheckpoint> ReserveAsync(Authority metadata, RangeRoute parent, Guid target, CancellationToken token)
        {
            var state = metadata.App.Services.Require<CatalogHostState>().Current!;
            var successor = parent with { Id = Guid.NewGuid(), Owner = target, Epoch = parent.Epoch + 1 };
            var change = new RangeChange(
                Guid.NewGuid(),
                Guid.NewGuid(),
                RangeDecisionLedger.Configuration(state, parent.Owner),
                RangeDecisionLedger.Configuration(state, target),
                [parent],
                [successor]);
            var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change);
            var command = new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: reserve);
            var pending = await metadata.Committer.CommitCatalogAsync(command, token);
            _ = await Assert.That(RangeHandoffWorker.Pending(pending).Count).IsEqualTo(1);
            _ = await Assert.That(RangeHandoffWorker.Pending(pending)[0].Identity).IsEqualTo(RangeHandoffProof.Identity(state.ClusterId, change));
            return pending;
        }

        private static RangeRoute Resolve(CatalogCheckpoint state, string key) =>
            NativeRangeAuthority.TryResolve(state, "default", key, out var owner) && owner.Attempt == Guid.Empty
                ? owner.Parent
                : throw new InvalidOperationException("The released range has no stable owner.");
    }
}
