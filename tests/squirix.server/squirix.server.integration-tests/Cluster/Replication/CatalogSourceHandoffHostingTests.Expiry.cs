using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogSourceHandoffHostingTests
{
    /// <summary>A slower elected owner preserves the source miss and a later create survives delayed expiry recovery.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [NotInParallel]
    public async Task ExpirySurvivesElectionAndReplay(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var root = new TempDirectory("expiry-election");
        var network = new ReplicaNetworkFaults();
        var path = Path.Join(root, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token, configuration: (null, null, new AdjustableClock(), network.Bind("n1")));
            await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token, configuration: (null, null, new AdjustableClock(), network.Bind("n2")));
            await ExpiryElection.RunAsync((a, nodes[0].Uri), (b, nodes[1].Uri), network, token);
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);

            foreach (var voter in manifest.Voters)
                ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
        }
    }

    private static class ExpiryElection
    {
        private const string Fresh = "created-after-expiry";
        private const string Cache = "default";

        internal static async Task RunAsync(
            (ServerApplication App, Uri Uri) first, (ServerApplication App, Uri Uri) second, ReplicaNetworkFaults network, CancellationToken token)
        {
            var catalog = first.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static view => view.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var state = catalog.Current!;
            var slot = RedisHashSlot.GetSlot(HandoffExpiry.Key);
            var owner = state.Slots!.Find(slot);
            var destination = Planning.OtherGroup(state.Groups!, owner.GroupId);
            var nodes = (first.App.Services.Require<ReplicaGroupCommitters>(), second.App.Services.Require<ReplicaGroupCommitters>());
            var (metadata, _) = await AuthorizedAsync(nodes, CatalogLogCommand.GroupId, token);
            var (source, sourceFirst) = await AuthorizedAsync(nodes, owner.GroupId.ToString("N"), token);
            var (target, targetFirst) = await AuthorizedAsync(nodes, destination.ToString("N"), token);
            var fast = sourceFirst ? first : second;
            var slow = sourceFirst ? second : first;
            if (targetFirst == sourceFirst)
                target = await ElectAsync(target, slow.App, network, token);

            using var original = CreateBinaryChannel(fast.Uri);
            var client = new CacheWireClient(original);
            await VerifyWriteAsync(client, "live{handoff}", token);
            var deadline = await HandoffExpiry.SeedAsync(fast.App, client, token);
            var index = await HandoffExpiry.ExposeMissAsync((fast.App, slow.App), source, client, deadline, token);
            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, destination, owner.Epoch);
            var planned = (await metadata.CommitCatalogAsync(Command(state.ClusterId, claim), token)).Transfers[0];
            var revision = await MoveAsync(metadata, (source, target), (fast.App, slow.App), planned, state.ClusterId, token);
            using var moved = CreateBinaryChannel(slow.Uri);
            await VerifyBeforeDeadlineAsync(slow.App, new CacheWireClient(moved), deadline, token);
            await CatalogRespDiscoveryHostingTests.WaitForSharedPrefixAsync(slow.App.Services, fast.App.Services, target.GroupId, token);
            var elected = await ElectAsync(target, fast.App, network, token);
            await WaitCatalogAsync(elected, revision, token);
            using var resumed = CreateBinaryChannel(fast.Uri);
            var current = new CacheWireClient(resumed);
            await VerifyBeforeDeadlineAsync(fast.App, current, deadline, token);
            await RecreateAsync(current, token);
            await ReplayAsync(fast.App, source, index, destination, token);
            var read = await current.GetValueAsync(new GetValueAsyncRequest { CacheName = Cache, Key = HandoffExpiry.Key }, cancellationToken: token);
            _ = await Assert.That(read.Value?.StringValue).IsEqualTo(Fresh);
        }

        private static async Task<ReplicaGroupCommitter> ElectAsync(
            ReplicaGroupCommitter former, ServerApplication node, ReplicaNetworkFaults network, CancellationToken token)
        {
            var term = former.Tenure!.Term;
            var registry = node.Services.Require<ReplicaGroupCommitters>();
            network.AdmitOnlyCandidate(former.GroupId, node.Services.Require<CatalogHostState>().LocalNodeId);
            try
            {
                former.Election!.Voting.YieldLeadership(term);
                await (registry, former.GroupId).WaitUntilAsync(
                    static state => state.registry.FindAuthorized(state.GroupId) != null,
                    TimeSpan.FromSeconds(25),
                    TimeProvider.System,
                    token);
                var next = registry.FindAuthorized(former.GroupId)!;
                _ = await Assert.That(next.Tenure!.Term).IsGreaterThan(term);
                return next;
            }
            finally
            {
                network.RestoreCandidates();
            }
        }

        private static async Task<ulong> MoveAsync(
            ReplicaGroupCommitter metadata,
            (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target) groups,
            (ServerApplication Fast, ServerApplication Slow) hosts,
            CatalogTransferClaim claim,
            Guid cluster,
            CancellationToken token)
        {
            var clock = ThrowHelper.Required(hosts.Fast.Services.Require<TimeProvider>() as AdjustableClock, "The source clock is not adjustable.");
            clock.SetOffset(TimeSpan.FromMinutes(6));
            try
            {
                var registry = hosts.Slow.Services.Require<ReplicaGroupRegistry>();
                _ = await Assert.That(registry.TryGetLog(groups.Source.GroupId, out var log)).IsTrue();
                var freeze = await StartIntervalAsync(metadata, groups, claim, null, cluster, token);
                var image = await CopyFrozenImageAsync((groups.Source, groups.Target, log!), freeze, token);
                var complete = await ActivateAsync(metadata, groups, freeze, image, token);
                await WaitCatalogAsync(groups.Target, complete.Revision, token);
                await WaitCatalogAsync(groups.Source, complete.Revision, token);
                return complete.Revision;
            }
            finally
            {
                clock.SetOffset(TimeSpan.Zero);
            }
        }

        private static async Task VerifyBeforeDeadlineAsync(ServerApplication node, CacheWireClient client, DateTime deadline, CancellationToken token)
        {
            var live = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = Cache, Key = "live{handoff}" }, cancellationToken: token);
            _ = await Assert.That(live.Value?.StringValue).IsEqualTo("catalog-ready");
            await HandoffExpiry.VerifyMissingAsync(client, token);
            _ = await Assert.That(node.Services.Require<TimeProvider>().GetUtcNow().UtcDateTime).IsLessThan(deadline);
        }

        private static async Task RecreateAsync(CacheWireClient client, CancellationToken token)
        {
            var create = new TryAddEntryAsyncRequest
            {
                CacheName = Cache,
                Key = HandoffExpiry.Key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = Fresh } },
            };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
        }

        private static async Task ReplayAsync(ServerApplication node, ReplicaGroupCommitter source, ulong index, Guid destination, CancellationToken token)
        {
            _ = await Assert.That(source.Registry.TryGetLog(source.GroupId, out var live)).IsTrue();
            var committed = (await live!.GetStatusAsync(token)).CommitIndex;
            _ = await Assert.That(committed).IsGreaterThan(index);

            // The local activation barrier can release the applied source frames. Replay a lagging copy from disk.
            using var directory = new TempDirectory("expiry-replay");
            await using var log = HandoffPrecopyTests.Open(directory, source.Applier.ReplicaGroup);
            await log.OpenSeededAsync(token);
            var history = await live.ReadEntriesAsync(1, int.CreateChecked(committed), token);
            _ = await Assert.That(history.Retained).IsTrue();
            _ = await Assert.That(history.Entries.Count).IsEqualTo(int.CreateChecked(committed));
            FollowerLogEntry[] entries = [.. history.Entries];
            var request = new FollowerLogAppendRequest("leader", entries[^1].Term, 0, 0, 0, entries);
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(committed, token)).Success).IsTrue();
            var local = node.Services.Require<OwnerLocalCache>().Value;
            var replay = new ReplicaGroupApplier(local, NullLogger.Instance, source.GroupId, node.Services.Require<CatalogHostState>().LocalNodeId)
            {
                ReplicaGroup = source.Applier.ReplicaGroup,
                Owners = source.Applier.Owners,
                SourceAuthority = new ReplicaSourceAuthority(),
                SourceRetirement = source.Applier.SourceRetirement,
            };
            var before = await local.GetEntryAsync(Cache, HandoffExpiry.Key, token);
            _ = await Assert.That(before?.ReplicaOrigin.Group == destination).IsTrue();
            _ = await Assert.That(StoredValueProbe.Text(before?.Value)).IsEqualTo(Fresh);
            var partial = replay.CatchUpAsync(log, index - 1, index, token);
            _ = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(partial, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(replay.AppliedIndex).IsEqualTo(index - 1);
            _ = await Assert.That((await local.GetEntryAsync(Cache, HandoffExpiry.Key, token))?.Version).IsEqualTo(before!.Version);
            await replay.CatchUpAsync(log, index - 1, committed, token);
            _ = await Assert.That(replay.AppliedIndex).IsEqualTo(committed);
            var after = await local.GetEntryAsync(Cache, HandoffExpiry.Key, token);
            _ = await Assert.That(after?.Version).IsEqualTo(before.Version);
            _ = await Assert.That(StoredValueProbe.Text(after?.Value)).IsEqualTo(Fresh);
        }
    }
}
