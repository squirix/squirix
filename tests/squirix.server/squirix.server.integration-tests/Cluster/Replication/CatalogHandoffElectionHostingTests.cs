using System;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Elects new serving authorities while a real three-log handoff is still pending.</summary>
public sealed class CatalogHandoffElectionHostingTests : NodeIntegrationTestBase
{
    private const string DefaultTag = "{handoff-election}";

    /// <summary>Finishes a pending handoff after election and verifies recovery from a compacted target.</summary>
    /// <param name="loseSource">Whether the old source stops before the decision or the old target stops after it.</param>
    /// <param name="loseBoth">Whether one stopped host holds both participant leaderships after the decision.</param>
    /// <param name="large">Whether to rebuild more active data than the closed snapshot limit.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true, false, false)]
    [Arguments(false, false, false)]
    [Arguments(false, true, false)]
    [Arguments(false, false, true)]
    [Timeout(170_000)]
    public async Task HandoffContinuesAfterLeaderLoss(bool loseSource, bool loseBoth, bool large, CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var directory = new TempDirectory("catalog-handoff-election");
        var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        var path = Path.Join(directory, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var first = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token);
            await using var second = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token);
            var shared = loseBoth ? await FindSharedPrimaryAsync(nodes[0].Uri, token) : null;
            await using var third = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token);
            var rebuild = await ExerciseAsync(
                [(first, nodes[0].Uri), (second, nodes[1].Uri), (third, nodes[2].Uri)],
                (loseSource, shared, large),
                token);
            if (rebuild is { } target)
            {
                var former = Array.Find(nodes, node => node.Uri == target.FormerTarget);
                await using var blank = await StartVoterAsync(owned, (former, peers), path, Path.Join(directory, "fresh-target"), token);
                await VerifyRebuiltTargetAsync(blank, target, token);
            }
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);

            foreach (var voter in manifest.Voters)
                ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
        }
    }

    private static async Task<SharedPrimary> FindSharedPrimaryAsync(Uri seed, CancellationToken token)
    {
        var (source, target) = await CatalogRespDiscoveryHostingTests.CoLocatedGroupsAsync(seed, token);
        return new SharedPrimary("{" + source.Key + "}", Guid.ParseExact(target.Group, "N"));
    }

    private static async Task<RecoveryTarget?> ExerciseAsync(
        (ServerApplication App, Uri Address)[] hosts, (bool LoseSource, SharedPrimary? Shared, bool Large) loss, CancellationToken token)
    {
        var tag = loss.Shared?.Tag ?? DefaultTag;
        var key = "survives" + tag;
        var slot = RedisHashSlot.GetSlot(key);
        var initial = hosts[0].App.Services.Require<CatalogHostState>();
        await initial.WaitUntilAsync(static view => view.Current?.Slots != null, token);
        var original = initial.Current!.Slots!.Find(slot);
        var target = loss.Shared?.TargetGroup ?? Other(initial.Current.Groups!, original.GroupId);
        var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
        using (var channel = CreateBinaryChannel(metadata.Address))
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);

        var groups = (Source: original.GroupId.ToString("N"), Target: target.ToString("N"));
        var before = await CreateRace.FindAsync(hosts, groups, null, token);
        await CreateRace.VerifyAsync(before, ("before", original.Epoch, original.Epoch), (true, null), tag, token);

        var transfer = await StartAsync(metadata, (slot, original, target), loss.LoseSource ? before.Source : null, token);
        if (!loss.LoseSource)
            transfer = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);

        var outage = (Revision: transfer.Revision, original.Epoch, Tag: tag);
        var stopped = await ObserveElectionAsync(hosts, groups, (loss.LoseSource, loss.Shared), outage, token);
        var survivingMetadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, stopped.App, token);
        await WaitForCatalogAsync(survivingMetadata, transfer.Revision, token);

        if (loss.LoseSource)
            _ = await AdvanceAsync(survivingMetadata, CatalogTransferAction.Decide, token);

        var finished = await AdvanceAsync(survivingMetadata, CatalogTransferAction.ObserveActivation, token);
        var active = finished.Slots!.Find(slot);
        _ = await Assert.That(active.GroupId).IsEqualTo(target);
        _ = await Assert.That(active.Epoch).IsGreaterThan(original.Epoch);
        var activePair = await CreateRace.FindAsync(hosts, groups, stopped.App, token);
        await CreateRace.VerifyActivatedAsync(activePair, (original.Epoch, active.Epoch, finished.Revision), (key, tag), token);
        if (loss.LoseSource || loss.Shared != null)
            return null;

        var large = loss.Large ? await LargeTargetState.StoreAsync(activePair.Target.Address, tag, token) : null;
        var snapshot = await CompactCommittedPrefixAsync(activePair.Target, token);
        return new RecoveryTarget(stopped.Address, groups.Target, key, snapshot, large);
    }

    private static async Task<Authority> ObserveElectionAsync(
        (ServerApplication App, Uri Address)[] hosts,
        (string Source, string Target) groups,
        (bool LoseSource, SharedPrimary? Shared) loss,
        (ulong Revision, ulong Epoch, string Tag) outage,
        CancellationToken token)
    {
        var preparing = await CreateRace.FindAsync(hosts, groups, null, token);
        await CreateRace.WaitForViewsAsync(preparing, outage.Revision, token);
        await CreateRace.VerifyAsync(preparing, ("frozen-before", outage.Epoch, outage.Epoch), (null, null), outage.Tag, token);
        var stopped = loss.LoseSource ? preparing.Source : preparing.Target;
        if (loss.Shared != null)
        {
            _ = await Assert.That(preparing.Source.Address).IsEqualTo(preparing.Target.Address);
            var backup = hosts[^1].App.Services;
            await Task.WhenAll(
                CatalogRespDiscoveryHostingTests.WaitForSharedPrefixAsync(stopped.App.Services, backup, groups.Source, token),
                CatalogRespDiscoveryHostingTests.WaitForSharedPrefixAsync(stopped.App.Services, backup, groups.Target, token));
        }

        await CreateRace.VerifyDuringExitAsync(preparing, (stopped, hosts), (outage.Epoch, outage.Tag), token);
        var elected = await CreateRace.FindAsync(hosts, groups, stopped.App, token);
        var changed = loss.LoseSource ? elected.Source : elected.Target;
        _ = await Assert.That(changed.Term).IsGreaterThan(stopped.Term);
        if (loss.Shared != null)
            _ = await Assert.That(elected.Source.Term).IsGreaterThan(preparing.Source.Term);

        await CreateRace.WaitForViewsAsync(elected, outage.Revision, token);
        await CreateRace.VerifyAsync(elected, ("frozen-after", outage.Epoch, outage.Epoch), (null, null), outage.Tag, token);
        return stopped;
    }

    private static async Task<ulong> CompactCommittedPrefixAsync(Authority authority, CancellationToken token)
    {
        var journal = authority.App.Services.Require<IJournalCoordinator>();
        var group = authority.Committer.GroupId;
        _ = await Assert.That(authority.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
        var commit = (await log!.GetStatusAsync(token)).CommitIndex;
        _ = await Assert.That(commit).IsGreaterThan(1UL);
        await (authority.Committer, Journal: journal, Log: log, Through: commit).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                _ = await state.Committer.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(1, 1, 1), state.Journal, stopping);
                return (await state.Log.GetRetentionAsync(stopping)).SnapshotIndex >= state.Through;
            },
            TimeSpan.FromSeconds(30),
            token);
        return (await log.GetRetentionAsync(token)).SnapshotIndex;
    }

    private static async Task VerifyRebuiltTargetAsync(ServerApplication blank, RecoveryTarget target, CancellationToken token)
    {
        var registry = blank.Services.Require<ReplicaGroupRegistry>();
        var local = blank.Services.Require<OwnerLocalCache>().Value;
        await (Registry: registry, Target: target, Local: local).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                return state.Registry.TryGetLog(state.Target.Group, out var log) &&
                       (await log.GetRetentionAsync(stopping)).SnapshotIndex >= state.Target.Through &&
                       (await log.GetStatusAsync(stopping)).MemberState == GroupMemberState.Complete &&
                       string.Equals(StoredValueProbe.Text((await state.Local.GetEntryAsync("default", state.Target.Key, stopping))?.Value), "catalog-ready", StringComparison.Ordinal);
            },
            TimeSpan.FromSeconds(90),
            token);
        if (target.Large != null)
            await target.Large.VerifyAsync(blank, target.Group, token);
    }

    private static async Task<CatalogCheckpoint> StartAsync(
        Authority metadata, (int Slot, CatalogSlotRange Owner, Guid Target) placement, Authority? compactSource, CancellationToken token)
    {
        var (slot, owner, target) = placement;
        var cluster = metadata.App.Services.Require<CatalogHostState>();
        var id = cluster.Current!.ClusterId;
        var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, target, owner.Epoch);
        var planned = (await metadata.Committer.CommitCatalogAsync(Command(id, claim), token)).Transfers[0];
        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, slot, planned.ClaimIndex, 0);
        var pending = await metadata.Committer.CommitCatalogAsync(Command(id, begin), token);
        var batch = pending.Transfers[0].Batch!;
        var intent = new HandoffInterval(slot, owner.GroupId, target, owner.Epoch, planned.ClaimIndex, batch.AttemptIndex, null, null);
        var peer = ConnectParticipants(metadata.App.Services);
        var participant = (Peer: peer, Groups: pending.Groups!, Id: id, Intent: intent);
        HandoffLogPosition? freezePoint = null;
        await participant.WaitUntilValueAsync(
            async (state, stopping) =>
            {
                var freeze = new HandoffPeerRequest { Cluster = state.Id, Intent = state.Intent, Step = HandoffPeerStep.Freeze };
                var frozen = await state.Peer.SendAsync(state.Groups, freeze, stopping);
                freezePoint = frozen?.Position;
                return freezePoint != null;
            },
            token);

        if (compactSource is { } source)
        {
            var boundary = await CompactCommittedPrefixAsync(source, token);
            _ = await Assert.That(boundary).IsGreaterThanOrEqualTo(freezePoint.GetValueOrDefault().Index);
        }

        await (Participant: participant, Freeze: freezePoint.GetValueOrDefault()).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                var (client, groups, clusterId, interval) = state.Participant;
                var capture = new HandoffPeerRequest { Cluster = clusterId, Intent = interval, Step = HandoffPeerStep.Capture, Freeze = state.Freeze };
                var exported = await client.SendAsync(groups, capture, stopping);
                return exported is { Ready: not null, Chunks: > 0 };
            },
            token);
        return pending;
    }

    private static async Task<CatalogCheckpoint> AdvanceAsync(Authority metadata, CatalogTransferAction action, CancellationToken token)
    {
        var catalog = metadata.App.Services.Require<CatalogHostState>();
        var peer = ConnectParticipants(metadata.App.Services);
        await (Catalog: catalog, Peer: peer, Metadata: metadata.Committer, Action: action).WaitUntilValueAsync(
            static async (state, cancellation) =>
            {
                var current = state.Catalog.Current!;
                if (current.Transfers.IsEmpty)
                    return state.Action == CatalogTransferAction.ObserveActivation;

                var claim = current.Transfers[0];
                var batch = claim.Batch!;
                if (state.Action == CatalogTransferAction.Decide && batch.Decision != null)
                    return true;

                _ = await new CatalogHandoffBatch(current.ClusterId, state.Metadata, current.Groups!, claim, batch, state.Peer).AdvanceAsync(cancellation);
                return false;
            },
            token);
        return catalog.Current!;
    }

    private static async Task<Authority> FindLeaderAsync(
        (ServerApplication App, Uri Address)[] hosts, string group, ServerApplication? removed, CancellationToken token)
    {
        Authority? found = null;
        await hosts.WaitUntilAsync(
            cluster =>
            {
                foreach (var (app, address) in cluster)
                {
                    if (app == removed ||
                        app.Services.Require<ReplicaGroupCommitters>().FindAuthorized(group) is not { Tenure: { Authorized: true } tenure } elected)
                        continue;

                    found = new Authority(app, address, elected, tenure.Term);
                    return true;
                }

                return false;
            },
            token);
        return found!;
    }

    private static Guid Other(CatalogGroupDirectory groups, Guid source)
    {
        foreach (var placement in groups.Placements)
        {
            if (placement.Plan.GroupId != source)
                return placement.Plan.GroupId;
        }

        throw new InvalidOperationException("No destination group is ready.");
    }

    private static Task WaitForCatalogAsync(Authority leader, ulong revision, CancellationToken token) =>
        (Catalog: leader.App.Services.Require<CatalogHostState>(), Revision: revision)
            .WaitUntilAsync(static state => state.Catalog.Current?.Revision >= state.Revision, token);

    private static CatalogHandoffPeerClient ConnectParticipants(IServiceProvider services) =>
        new(
            services.Require<CatalogHostState>().LocalNodeId,
            services.Require<IGroupLeaderTable>(),
            services.Require<IServerClientPool>(),
            services.Require<IHandoffPeerHandler>(),
            services.Require<TimeProvider>());

    private static CatalogLogCommand Command(Guid cluster, CatalogTransferCommand transfer) =>
        new(1, cluster, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: transfer);

    private sealed record SharedPrimary(string Tag, Guid TargetGroup);

    private sealed record RecoveryTarget(Uri FormerTarget, string Group, string Key, ulong Through, LargeTargetState? Large);

    private sealed record LargeTargetState(string Tag, DateTime Expiry, string OperationId)
    {
        private const string Cache = "large-snapshot";
        private const string Markers = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!?.-";
        private const int Payload = 1024 * 1024;

        internal static async Task<LargeTargetState> StoreAsync(Uri endpoint, string tag, CancellationToken token)
        {
            var expiry = DateTimeOffset.FromUnixTimeMilliseconds(TimeProvider.System.GetUtcNow().AddMinutes(20).ToUnixTimeMilliseconds()).UtcDateTime;
            var remembered = RpcOperationIdentity.New();
            using var channel = CreateBinaryChannel(endpoint);
            var client = new CacheWireClient(channel);
            for (var index = 0; index < Markers.Length; index++)
            {
                var request = new TryAddEntryAsyncRequest
                {
                    CacheName = Cache,
                    Key = Key(tag, index),
                    OperationId = index == 0 ? remembered : RpcOperationIdentity.New(),
                    Entry = new CacheEntryWire { Value = new CacheValue { StringValue = new string(Markers[index], Payload) }, ExpiresUtc = expiry },
                };
                _ = await Assert.That((await client.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            }

            return new LargeTargetState(tag, expiry, remembered);
        }

        internal async Task VerifyAsync(ServerApplication blank, string group, CancellationToken token)
        {
            var registry = blank.Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
            var retained = false;
            foreach (var outcome in log!.Idempotency.ExportResolved(out _))
            {
                if (!string.Equals(outcome.OperationId, OperationId, StringComparison.Ordinal))
                    continue;

                retained = outcome.IsResolved;
                break;
            }

            _ = await Assert.That(retained).IsTrue();
            long bytesRestored = 0;
            var cache = blank.Services.Require<OwnerLocalCache>().Value;
            for (var index = 0; index < Markers.Length; index++)
            {
                var key = Key(Tag, index);
                var entry = await cache.GetEntryAsync(Cache, key, token);
                _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(Expiry).Because(key);
                var bytes = entry!.Value.Bytes;
                bytesRestored += bytes.Length;
                _ = await Assert.That(bytes.Length).IsEqualTo(Payload).Because(key);
                _ = await Assert.That(bytes.AsSpan().IndexOfAnyExcept(byte.CreateChecked(Markers[index]))).IsEqualTo(-1).Because(key);
            }

            _ = await Assert.That(bytesRestored).IsGreaterThan(GroupSnapshotStore.DefaultMaxSnapshotBytes);
        }

        private static string Key(string tag, int index) => string.Create(CultureInfo.InvariantCulture, $"large-{index:D2}{tag}");
    }

    private static class CreateRace
    {
        private const string CacheName = "default";

        internal static async Task<(Authority Source, Authority Target)> FindAsync(
            (ServerApplication App, Uri Address)[] hosts, (string Source, string Target) groups, ServerApplication? removed, CancellationToken token)
        {
            var source = await FindLeaderAsync(hosts, groups.Source, removed, token);
            var target = await FindLeaderAsync(hosts, groups.Target, removed, token);
            return (source, target);
        }

        internal static Task WaitForViewsAsync((Authority Source, Authority Target) pair, ulong revision, CancellationToken token) =>
            Task.WhenAll(WaitForCatalogAsync(pair.Source, revision, token), WaitForCatalogAsync(pair.Target, revision, token));

        internal static async Task VerifyAsync(
            (Authority Source, Authority Target) pair, (string Phase, ulong SourceEpoch, ulong TargetEpoch) route, (bool? Source, bool? Target) expected, string tag, CancellationToken token)
        {
            var key = route.Phase + tag;
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = AddAsync(pair.Source, (key, route.SourceEpoch, "source"), gate.Task, token);
            var target = AddAsync(pair.Target, (key, route.TargetEpoch, "target"), gate.Task, token);
            gate.SetResult();
            var outcomes = await Task.WhenAll(source, target);
            _ = await Assert.That((outcomes[0], outcomes[1])).IsEqualTo(expected).Because(route.Phase);
            var result = $"Create race {route.Phase}: source {pair.Source.Term}/{route.SourceEpoch}={outcomes[0]?.ToString() ?? "refused"}, target {pair.Target.Term}/{route.TargetEpoch}={outcomes[1]?.ToString() ?? "refused"}";
            await Console.Out.WriteLineAsync(result.AsMemory(), token);
        }

        internal static async Task VerifyDuringExitAsync(
            (Authority Source, Authority Target) pair, (Authority Stopped, (ServerApplication App, Uri Address)[] Hosts) exit, (ulong Epoch, string Tag) route, CancellationToken token)
        {
            var candidate = FindSurvivor(exit.Hosts, exit.Stopped.App);
            var source = pair.Source.App == exit.Stopped.App ? pair.Source with { Address = candidate } : pair.Source;
            var target = pair.Target.App == exit.Stopped.App ? pair.Target with { Address = candidate } : pair.Target;
            var stopped = exit.Stopped.App.DisposeAsync();
            try
            {
                await VerifyAsync((source, target), ("electing", route.Epoch, route.Epoch), (null, null), route.Tag, token);
            }
            finally
            {
                await stopped;
            }
        }

        internal static async Task VerifyActivatedAsync(
            (Authority Source, Authority Target) pair, (ulong SourceEpoch, ulong TargetEpoch, ulong Revision) route, (string Prior, string Tag) keys, CancellationToken token)
        {
            await WaitForViewsAsync(pair, route.Revision, token);
            await VerifyAsync(pair, ("active", route.SourceEpoch, route.TargetEpoch), (null, true), keys.Tag, token);
            using var channel = CreateBinaryChannel(pair.Target.Address);
            var reader = new CacheWireClient(channel);
            var read = await reader.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = keys.Prior }, cancellationToken: token);
            _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
            await VerifyStoredAsync(reader, keys.Tag, token);
        }

        private static async Task<bool?> AddAsync(Authority authority, (string Key, ulong Epoch, string Value) write, Task gate, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(authority.Address);
            var add = new TryAddEntryAsyncRequest
            {
                CacheName = CacheName,
                Key = write.Key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = write.Value } },
            };
            var direct = new ClusterDirectCall
            {
                Operation = BinaryOperation.TryAddEntry,
                Hint = new ClusterDirectHint(authority.Committer.GroupId, write.Epoch, authority.Term),
                PayloadMessage = add,
            };

            await gate.WaitAsync(token);
            try
            {
                var response = await channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, TryAddAsyncResponse.Parser, null, token);
                return response.Added;
            }
            catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
            {
                return null;
            }
        }

        private static Uri FindSurvivor((ServerApplication App, Uri Address)[] hosts, ServerApplication stopped)
        {
            foreach (var (app, address) in hosts)
            {
                if (app != stopped)
                    return address;
            }

            throw new InvalidOperationException("No host remains to receive the stale direct routing hint.");
        }

        private static async Task VerifyStoredAsync(CacheWireClient client, string tag, CancellationToken token)
        {
            foreach (var (phase, value) in new (string Phase, string? Value)[] { ("before", "source"), ("frozen-before", null), ("electing", null), ("frozen-after", null), ("active", "target") })
            {
                var read = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = phase + tag }, cancellationToken: token);
                _ = await Assert.That((read.Found, read.Value?.StringValue)).IsEqualTo((value != null, value)).Because(phase);
            }
        }
    }

    private sealed record Authority(ServerApplication App, Uri Address, ReplicaGroupCommitter Committer, ulong Term);
}
