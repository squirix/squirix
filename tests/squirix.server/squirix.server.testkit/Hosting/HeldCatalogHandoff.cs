using System;
using System.Globalization;
using System.IO;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Holds one real catalog handoff between the source freeze and the remaining protocol steps.</summary>
internal sealed class HeldCatalogHandoff
{
    private readonly ReplicaGroupCommitter _metadata;
    private readonly ServerApplication[] _hosts;
    private readonly CatalogHostState _catalog;
    private readonly CatalogHandoffPeerClient _peers;
    private readonly HandoffInterval _slot;

    private HeldCatalogHandoff(ServerApplication[] hosts, ServerApplication metadataHost, ReplicaGroupCommitter metadata, HandoffInterval slot)
    {
        _hosts = hosts;
        _metadata = metadata;
        _slot = slot;
        var services = metadataHost.Services;
        _catalog = services.Require<CatalogHostState>();
        _peers = new CatalogHandoffPeerClient(
            services.Require<CatalogHostState>().LocalNodeId,
            services.Require<IGroupLeaderTable>(),
            services.Require<IServerClientPool>(),
            services.Require<IHandoffPeerHandler>(),
            services.Require<TimeProvider>());
    }

    internal static async Task RunAsync(
        string moving, Func<HeldCatalogHandoff, Uri, string, CancellationToken, Task> exercise, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-held-batch");
        var ports = ListenPortPool.EndToEndTests;
        ClusterNode[] nodes = [new("n1", ports.HoldHttpUri()), new("n2", ports.HoldHttpUri()), new("n3", ports.HoldHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], ports), Voter(peers[1], ports), Voter(peers[2], ports)]);
        try
        {
            var path = Path.Join(directory, "genesis.json");
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartAsync(owned, (nodes[0], peers), (path, Path.Join(directory, "a")), token);
            await using var b = await StartAsync(owned, (nodes[1], peers), (path, Path.Join(directory, "b")), token);
            await using var c = await StartAsync(owned, (nodes[2], peers), (path, Path.Join(directory, "c")), token);
            var (handoff, stable) = await PrepareAsync([a, b, c], moving, token);
            await exercise(handoff, nodes[0].Uri, stable, token);
        }
        finally
        {
            foreach (var node in nodes)
                ports.ReleasePort(node.Uri.Port);
            foreach (var voter in manifest.Voters)
                ports.ReleasePort(voter.RespAddress.Port);
        }
    }

    internal static SslClientAuthenticationOptions ClientTls() =>
        new()
        {
            RemoteCertificateValidationCallback = static (_, certificate, _, errors) =>
                certificate is X509Certificate2 leaf &&
                (errors & ~(SslPolicyErrors.RemoteCertificateChainErrors | SslPolicyErrors.RemoteCertificateNameMismatch)) == SslPolicyErrors.None &&
                DevelopmentCertificate.Shared is { } expected && leaf.RawData.AsSpan().SequenceEqual(expected.RawData),
        };

    internal async Task FreezeAsync(CancellationToken token)
    {
        var start = new CatalogTransferCommand(CatalogTransferAction.Claim, _slot.Slot, 0, 0, _slot.Source, _slot.Target, _slot.Epoch);
        var claim = (await WriteAsync(start, token)).Transfers[0];
        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, claim.Slot, claim.ClaimIndex, 0);
        var pending = await WriteAsync(begin, token);
        var intent = _slot with { ClaimIndex = claim.ClaimIndex, AttemptIndex = pending.Transfers[0].Batch!.AttemptIndex };
        var freeze = new HandoffPeerRequest { Step = HandoffPeerStep.Freeze, Cluster = pending.ClusterId, Intent = intent };
        await (_peers, pending.Groups!, freeze).WaitUntilValueAsync(
            static async (state, stopping) => (await state._peers.SendAsync(state.Item2, state.freeze, stopping))?.Position != null, token);
        await WaitForViewsAsync(pending.Revision, token);
    }

    internal async Task VerifyFrozenAsync(CancellationToken token)
    {
        var (_, source) = await FindLeaderAsync(_hosts, _slot.Source.ToString("N"), token);
        var frozen = source.Applier.SourceAuthority?.Read(_slot.Slot)?.Frozen;
        var view = _catalog.Current!;
        var claim = CatalogTransferLedger.Find(view.Transfers, _slot.Slot);
        if (frozen == null || claim?.Names(frozen.Intent) != true || claim.Batch?.DecisionIndex != 0)
            throw new InvalidOperationException($"Held freeze changed: epoch={view.Slots!.Find(_slot.Slot).Epoch}, expected={_slot.Epoch}, frozen={frozen != null}, decision={claim?.Batch?.DecisionIndex}.");
    }

    internal async Task ActivateAsync(CancellationToken token)
    {
        await (Catalog: _catalog, Metadata: _metadata, Peers: _peers, _slot.Slot).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                var current = state.Catalog.Current!;
                var claim = CatalogTransferLedger.Find(current.Transfers, state.Slot);
                if (claim == null)
                    return true;

                _ = await new CatalogHandoffBatch(current.ClusterId, state.Metadata, current.Groups!, claim, claim.Batch!, state.Peers).AdvanceAsync(stopping);
                return false;
            },
            TimeSpan.FromSeconds(30),
            token);
        var completed = _catalog.Current!;
        await WaitForViewsAsync(completed.Revision, token);
        var owner = completed.Slots!.Find(_slot.Slot);
        if (owner.GroupId != _slot.Target || owner.Epoch != _slot.Epoch + 1)
            throw new InvalidOperationException("The held slot did not move to its intended target.");
    }

    internal async Task<(ulong Interrupted, ulong Aborted, ulong Retried)> RecoverIncompleteSourceAsync(
        string cache, string key, CancellationToken token)
    {
        await FreezeAsync(token);
        var retained = await PersistUnsealedSourceAsync(cache, key, token);
        _ = await AdvanceBatchAsync(token);
        var aborted = _catalog.Current!.Transfers[0].Batch!;
        if (!aborted.IsAborted || aborted.AttemptIndex != retained.Intent.AttemptIndex)
            throw new InvalidOperationException("The coordinator did not durably abort the interrupted source attempt.");

        await WaitForViewsAsync(aborted.DecisionIndex, token);
        _ = await AdvanceBatchAsync(token);
        var claim = _catalog.Current.Transfers[0];
        if (claim.Batch != null || claim.Cursor != retained.Intent.Lower)
            throw new InvalidOperationException("Aborting the incomplete image changed the committed interval or left the old batch active.");

        var cleared = await ReadSourceStageAsync(token);
        if (cleared?.AbortIndex != aborted.DecisionIndex || cleared.ChunkCount != 0 || !cleared.IsTerminal)
            throw new InvalidOperationException("The unsealed source bytes remain visible after the observed abort.");

        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, claim.Slot, claim.ClaimIndex, 0, CursorIndex: claim.CursorIndex);
        var retried = (await WriteAsync(begin, token)).Transfers[0].Batch!.AttemptIndex;
        await WaitForViewsAsync(retried, token);
        await ActivateAsync(token);
        return (retained.Intent.AttemptIndex, aborted.DecisionIndex, retried);
    }

    private static async Task<(HeldCatalogHandoff Handoff, string Stable)> PrepareAsync(
        ServerApplication[] hosts, string moving, CancellationToken token)
    {
        var (metadataHost, metadata) = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, token);
        var state = metadataHost.Services.Require<CatalogHostState>();
        try
        {
            await state.WaitUntilAsync(static catalog => catalog.Current?.Slots != null, token);
        }
        catch (TimeoutException error)
        {
            var progress = await DescribeBootstrapAsync(hosts);
            throw new TimeoutException($"{error.Message} Waiting for initial slots on {state.LocalNodeId}.{progress}", error);
        }

        var view = state.Current!;
        var slot = RedisHashSlot.GetSlot(moving);
        var owner = view.Slots!.Find(slot);
        var target = Guid.Empty;
        foreach (var group in view.Groups!.Placements)
        {
            if (group.Plan.GroupId != owner.GroupId && group.Proof != null)
            {
                target = group.Plan.GroupId;
                break;
            }
        }

        if (target == Guid.Empty)
            throw new InvalidOperationException("The held slot has no distinct ready target.");
        var stable = FindOtherKey(view.Slots, owner.GroupId);
        return (new HeldCatalogHandoff(hosts, metadataHost, metadata, new HandoffInterval(slot, owner.GroupId, target, owner.Epoch, 0, 0, null, null)), stable);
    }

    private static async Task<(ServerApplication Host, ReplicaGroupCommitter Leader)> FindLeaderAsync(
        ServerApplication[] hosts, string group, CancellationToken token)
    {
        (ServerApplication Host, ReplicaGroupCommitter Leader)? result = null;
        await hosts.WaitUntilAsync(
            candidates =>
            {
                foreach (var host in candidates)
                {
                    if (host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(group) is { } leader)
                    {
                        result = (host, leader);
                        return true;
                    }
                }

                return false;
            },
            token);
        return result.GetValueOrDefault();
    }

    private static async Task<string> DescribeBootstrapAsync(ServerApplication[] hosts)
    {
        var report = new StringBuilder();
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(2), TimeProvider.System);
        foreach (var host in hosts)
        {
            var services = host.Services;
            var state = services.Require<CatalogHostState>();
            var view = state.Current;
            _ = report.AppendLine().Append(CultureInfo.InvariantCulture, $"node={state.LocalNodeId} revision={view?.Revision} slots={view?.Slots != null} stopping={services.Require<INodeLifetime>().ApplicationStopping.IsCancellationRequested}");
            await DescribeGroupAsync(services, CatalogLogCommand.GroupId, report, budget.Token);
            if (view?.Groups is not { } groups)
                continue;

            foreach (var placement in groups.Placements)
            {
                _ = report.Append(CultureInfo.InvariantCulture, $" proof={placement.Proof != null}");
                await DescribeGroupAsync(services, placement.StorageId, report, budget.Token);
            }
        }

        return report.ToString();
    }

    private static async Task DescribeGroupAsync(IServiceProvider services, string group, StringBuilder report, CancellationToken token)
    {
        var leader = services.Require<IGroupLeaderTable>().Read(group);
        _ = report.Append(CultureInfo.InvariantCulture, $" group={group} leader={leader.Known.NodeId} authority={leader.HasAuthority} term={leader.Term}");
        if (!services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var log))
        {
            _ = report.Append(" log=not-open");
            return;
        }

        try
        {
            var status = await log.GetStatusAsync(token);
            var term = status.CommitIndex == 0 ? 0UL : await log.GetTermAtAsync(status.CommitIndex, token);
            _ = report.Append(CultureInfo.InvariantCulture, $" state={status.MemberState}/{status.Readiness} logTerm={status.CurrentTerm} committed={status.CommitIndex}@{term} applied={status.LastAppliedIndex} voting={status.VotingConfiguration?.Index}");
        }
        catch (Exception error) when (error is OperationCanceledException or InvalidOperationException or IOException or ArgumentOutOfRangeException)
        {
            _ = report.Append(CultureInfo.InvariantCulture, $" log={error.GetType().Name}");
        }
    }

    private static string FindOtherKey(CatalogSlotMap slots, Guid moving)
    {
        for (var index = 0; index < RedisHashSlot.Count; index++)
        {
            var key = $"stable-batch-{index}";
            if (slots.Find(RedisHashSlot.GetSlot(key)).GroupId != moving)
                return key;
        }

        throw new InvalidOperationException("The held batch needs a second data group.");
    }

    private static CatalogNodeIdentity Voter(ServerPeer peer, ListenPortPool ports) =>
        new(peer.NodeId, Guid.NewGuid(), peer.InterNodeUri!, peer.Uri, new UriBuilder("rediss", peer.Uri.Host, ports.AllocatePort()).Uri);

    private static async Task<ServerApplication> StartAsync(
        ClusterIdentity identity, (ClusterNode Node, ServerPeer[] Peers) member, (string Manifest, string Directory) paths, CancellationToken token)
    {
        var topology = new TopologyOptions(member.Peers) { NodeId = member.Node.NodeId, Uri = member.Node.Uri, ReplicaCount = 3 };
        var (_, mtls, certificate, _, _) = await ClusterIdentity.ResolveForBindAsync(identity, topology, null, token);
        var services = TestNodeBuilder.CreateServices(false);
        _ = await services.ConfigureNodeAsync(
            options =>
            {
                options.NodeId = member.Node.NodeId;
                options.Uri = member.Node.Uri;
                options.GenesisManifestPath = paths.Manifest;
                options.ReplicaCount = 3;
                options.ReplicationEnabled = true;
                options.AutomaticFailoverEnabled = true;
                options.QuorumReadsEnabled = true;
                options.UsePersistence(paths.Directory);
            },
            null,
            false,
            args =>
            {
                args.MtlsOptions = mtls;
                args.Certificate = certificate;
                args.ManagementUri = new Uri("https://127.0.0.1:0");
                args.ServerCertificate = DevelopmentCertificate.Shared;
            },
            token);

        // This fixture advances the same durable attempt explicitly between client calls.
        ManualWorker.Suppress<CatalogHandoffWorker>(services);
        ListenPortPool.ReleaseHeldPrimary(topology.Uri);
        var application = services.BuildNode();
        await SquirixServer.ApplicationHandle.StartWithRollbackAsync(
            application, static (host, stopping) => ServerHostingComposition.OpenStorageAsync(host.Services, stopping), token);
        return application;
    }

    private async Task<ReplicaTargetStageState> PersistUnsealedSourceAsync(string cache, string key, CancellationToken token)
    {
        var (host, source) = await FindLeaderAsync(_hosts, _slot.Source.ToString("N"), token);
        if (source.Applier.SourceAuthority?.Read(_slot.Slot)?.Frozen is not { } freeze)
            throw new InvalidOperationException("The committed freeze did not reach the elected source.");

        var entry = await host.Services.Require<OwnerCache>().Value.GetEntryAsync(new CacheKey(cache, key), token) ??
            ThrowHelper.Throw<NodeCacheEntry<StoredValue>>(new InvalidOperationException("The frozen source does not contain the acknowledged value."));
        var image = new ReplicaHandoffImageItem(new ReplicaStateEntry(cache, Encoding.UTF8.GetBytes(key), ReplicaCacheApplier.EncodeEntry(entry), entry.ExpiresUtc?.Ticks ?? 0));
        var chunk = new ReplicaTargetStageRecord(1, _catalog.Current!.ClusterId, default, ReplicaTargetStageAction.Chunk, freeze.Intent, freeze.Position, Payload: ReplicaHandoffImageCodec.Encode(in image));
        var committed = await source.CommitSourceImageAsync(chunk, token);
        var durable = await ReadSourceStageAsync(token);
        var matches = committed is { ChunkCount: 1, Ready: null } && durable?.LastPosition == committed.LastPosition &&
                      string.Equals(durable.Digest, committed.Digest, StringComparison.Ordinal);
        return matches ? committed! : throw new InvalidOperationException($"Expected one unsealed source chunk. Committed={committed?.ChunkCount}, durable={durable?.ChunkCount}, ready={durable?.Ready}, abort={durable?.AbortIndex}.");
    }

    private async Task<ReplicaTargetStageState?> ReadSourceStageAsync(CancellationToken token)
    {
        var (_, source) = await FindLeaderAsync(_hosts, _slot.Source.ToString("N"), token);
        if (!source.Registry.TryGetLog(source.GroupId, out var log))
            throw new InvalidOperationException("The elected source does not hold a replica log.");

        var status = await log.GetStatusAsync(token);
        return await log.ReadTargetStageAsync(_slot.Slot, status.CommitIndex, token);
    }

    private Task<bool> AdvanceBatchAsync(CancellationToken token)
    {
        var current = _catalog.Current!;
        var claim = current.Transfers[0];
        return new CatalogHandoffBatch(current.ClusterId, _metadata, current.Groups!, claim, claim.Batch!, _peers).AdvanceAsync(token);
    }

    private Task WaitForViewsAsync(ulong revision, CancellationToken token) =>
        (_hosts, Revision: revision).WaitUntilAsync(
            static state =>
            {
                foreach (var host in state._hosts)
                {
                    if (!(host.Services.Require<CatalogHostState>().Current?.Revision >= state.Revision))
                        return false;
                }

                return true;
            },
            token);

    private Task<CatalogCheckpoint> WriteAsync(CatalogTransferCommand command, CancellationToken token) =>
        _metadata.CommitCatalogAsync(new CatalogLogCommand(1, _catalog.Current!.ClusterId, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: command), token);
}
