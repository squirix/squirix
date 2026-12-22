using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>A fresh learner restores the compacted destination after its original source leader has lost its disk.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(300_000)]
    public Task LearnerRestoresLargeMovedSlot(CancellationToken token) => LargeBootstrap.VerifyAsync(token);

    private static class LargeBootstrap
    {
        internal static async Task VerifyAsync(CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("large-range-learner");
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var gate = new LearnerProofGate();
            var applicant = Voter(peers[3], 4);
            var path = Path.Join(directory, "genesis.json");
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                await using var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, Path.Join(directory, nodes[0].NodeId), token, gate.Bind);
                await using var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, Path.Join(directory, nodes[1].NodeId), token, gate.Bind);
                await using var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, Path.Join(directory, nodes[2].NodeId), token, gate.Bind);
                (ServerApplication App, Uri Address)[] hosts = [(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)];
                var moved = await MoveAsync(hosts, token);
                await moved.Source.App.DisposeAsync();
                LargeStage.ParkVolume(directory, nodes, moved.Source.Address);
                var target = await FindLeaderAsync(hosts, moved.Group, moved.Source.App, token, TimeSpan.FromSeconds(30));
                await WaitForCatalogAsync(target, moved.Revision, token);
                var replay = await DeleteAndRecreateAsync(target, moved.Route, token);
                var through = await CompactCommittedPrefixAsync(target, token);
                var survivors = Array.FindAll(hosts, host => host.App != moved.Source.App);
                var originals = (survivors[0].App, survivors[1].App);
                var victim = Array.FindIndex(nodes, node => node.Uri == moved.Source.Address);
                var first = Array.FindIndex(nodes, node => node.Uri == survivors[0].Address);
                var second = Array.FindIndex(nodes, node => node.Uri == survivors[1].Address);
                var settings = new SquirixServerJoinOptions
                {
                    PeerAddress = applicant.PeerAddress,
                    NativeAddress = applicant.NativeAddress,
                    RespAddress = applicant.RespAddress,
                    Seeds = [JoinSeed(peers[first]), JoinSeed(peers[second])],
                };
                await using var learner = await StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(directory, "fresh"), token, (settings, manifest.ClusterId));
                await EnrollHostAsync(originals, applicant.NodeId, token);
                gate.Hold(moved.Group);
                try
                {
                    await AssignLearnerAsync(originals, moved.Route.Owner, applicant.NodeId, nodes[victim].NodeId, token);
                    await VerifyLearnerAsync(learner, moved, (target, through, replay), token);
                }
                finally
                {
                    gate.Release();
                }
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, applicant);
            }
        }

        private static async Task<Move> MoveAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var placement = catalog.Current!;
            var ranges = placement.Ranges!.Routes;
            var target = ranges[0].Owner;
            var owner = ranges[1];
            _ = await Assert.That(target).IsNotEqualTo(owner.Owner);
            var tag = KeyInRange(in owner, "large");
            var sourceGroup = owner.Owner.ToString("N");
            var source = await FindLeaderAsync(hosts, sourceGroup, null, token);
            await WaitForCatalogAsync(source, placement.Revision, token);
            using var channel = CreateBinaryChannel(source.Address);
            var image = await LargeReplicaImage.StoreAsync(new CacheWireClient(channel), tag, token, owner);
            _ = await Assert.That(source.Committer.Registry.TryGetLog(sourceGroup, out var log)).IsTrue();
            image = await image.CaptureOutcomeAsync(source.Committer.Applier, (await log!.GetStatusAsync(token)).CommitIndex, token);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var intent = await MoveRangeAsync(metadata.App, metadata.Address, metadata.Committer, owner, target, token);
            var settled = metadata.App.Services.Require<CatalogHostState>().Current!;
            var decision = RangeHandoffProof.Find(settled, intent)!;
            _ = await Assert.That(decision.Released).IsGreaterThan(decision.Published);
            _ = await Assert.That(settled.Ranges!.Metadata.Overlays.IsEmpty).IsTrue();
            var successor = decision.Change.Successors[0];
            _ = await Assert.That(settled.Ranges.Routes.AsSpan().Contains(successor)).IsTrue();
            _ = await Assert.That(successor.Owner).IsEqualTo(target);
            var group = target.ToString("N");
            var serving = await FindLeaderAsync(hosts, group, null, token);
            await WaitForCatalogAsync(serving, settled.Revision, token);
            var publication = await RangeHandoffDriver.ReadLocalAsync(serving.Committer, target, intent, token);
            _ = await Assert.That(publication!.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(publication.Sequence).IsGreaterThan(1);
            image = image.Transferred(successor, publication.Position.Index);
            await image.VerifyAsync(serving.App, group, token);
            await WaitForSurvivingPrefixesAsync(hosts, source, (source.Committer.GroupId, group), token);
            return new Move(source, group, image, settled.Revision, successor, intent);
        }

        private static async Task<RemoveAsyncRequest> DeleteAndRecreateAsync(Authority destination, RangeRoute route, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(destination.Address);
            var client = new CacheWireClient(channel);
            var key = KeyInRange(in route, "deduplicated");
            await VerifyWriteAsync(client, key, token);
            var remove = new RemoveAsyncRequest { CacheName = "default", Key = key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await client.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
            var replacement = CreateWrite(key);
            replacement.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "recreated" } };
            _ = await client.SetEntryAsync(replacement, cancellationToken: token);
            return remove;
        }

        private static async Task VerifyLearnerAsync(
            ServerApplication learner, Move moved, (Authority Target, ulong Through, RemoveAsyncRequest Replay) transfer, CancellationToken token)
        {
            var registry = learner.Services.Require<ReplicaGroupRegistry>();
            await (registry, moved.Group, transfer.Through).WaitUntilValueAsync(
                static async (state, stopping) =>
                    state.registry.TryGetLog(state.Group, out var replica) &&
                    (await replica.GetRetentionAsync(stopping)).SnapshotIndex >= state.Through &&
                    (await replica.GetStatusAsync(stopping)).MemberState == GroupMemberState.Complete,
                TimeSpan.FromSeconds(90),
                token);
            _ = await Assert.That(registry.TryGetLog(moved.Source.Committer.GroupId, out _)).IsFalse();
            _ = await Assert.That(registry.IsLearner(moved.Group)).IsTrue();
            _ = await Assert.That(registry.TryGetLog(moved.Group, out var log)).IsTrue();
            var index = (await log!.GetRetentionAsync(token)).SnapshotIndex;
            var baseline = await log.ReadRangeImageAsync(token);
            _ = await Assert.That(baseline!.Applied.Index).IsEqualTo(index);
            _ = await Assert.That(baseline.Owned.AsSpan().Contains(moved.Route)).IsTrue();
            var published = baseline.Restore().Latest(moved.Intent.Attempt);
            _ = await Assert.That(published!.Identity).IsEqualTo(moved.Intent);
            _ = await Assert.That(published.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(published.Decision!.Value.Index).IsGreaterThan(0UL);
            _ = await Assert.That(published.Chunk.IsEmpty).IsTrue();
            _ = await Assert.That(baseline.SummarizedAttempts.AsSpan().Contains(moved.Intent.Attempt)).IsTrue();
            var request = transfer.Replay;
            var fingerprint = ReplicaOperationFingerprints.Remove(request.OperationId, request.CacheName, request.Key);
            var lookup = log.Idempotency.Lookup(request.CacheName, request.OperationId, fingerprint, out var outcome);
            _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(outcome.IsResolved).IsTrue();
            using var channel = CreateBinaryChannel(transfer.Target.Address);
            _ = await Assert.That((await new CacheWireClient(channel).RemoveAsync(request, cancellationToken: token)).Removed).IsTrue();
            await VerifyValueAsync(transfer.Target.Address, request.Key, "recreated", token);
            var local = learner.Services.Require<OwnerCache>().Value;
            _ = await Assert.That(StoredValueProbe.Text((await local.GetEntryAsync(new CacheKey(request.CacheName, request.Key), token))?.Value)).IsEqualTo("recreated");
            await moved.Image.VerifyAsync(learner, moved.Group, token);
        }

        private sealed record Move(Authority Source, string Group, LargeReplicaImage Image, ulong Revision, RangeRoute Route, RangeTransferIdentity Intent);
    }
}
