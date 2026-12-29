using System;
using System.Globalization;
using System.IO;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Holds one real catalog handoff between the source freeze and the remaining protocol steps.</summary>
internal sealed class HeldCatalogHandoff
{
    private readonly CatalogHostState _catalog;
    private readonly ServerApplication[] _hosts;
    private readonly ReplicaGroupCommitter _metadata;
    private readonly RangeRoute _parent;
    private readonly RangeHandoffDriver.Peers _peers;
    private readonly Guid _target;
    private RangeTransferIdentity? _attempt;

    private HeldCatalogHandoff(ServerApplication[] hosts, ServerApplication metadataHost, ReplicaGroupCommitter metadata, in RangeRoute parent, Guid target, string moving)
    {
        _hosts = hosts;
        _metadata = metadata;
        _parent = parent;
        _target = target;
        Missing = FindKey(in parent, moving);
        var services = metadataHost.Services;
        _catalog = services.Require<CatalogHostState>();
        _peers = new CatalogHandoffPeerClient(
            services.Require<CatalogHostState>().LocalNodeId,
            services.Require<IGroupLeaderTable>(),
            services.Require<IServerClientPool>(),
            services.Require<IRangeHandoffHandler>(),
            services.Require<TimeProvider>()).RangePeers(_catalog, services.Require<ReplicaGroupCommitters>(), null);
    }

    internal string Missing { get; }

    private RangeTransferIdentity Attempt => _attempt ?? ThrowHelper.Throw<RangeTransferIdentity>(new InvalidOperationException("No range is reserved."));

    internal static SslClientAuthenticationOptions ClientTls() => new()
    {
        RemoteCertificateValidationCallback = static (_, certificate, _, errors) => certificate is X509Certificate2 leaf &&
                                                                                    (errors & ~(SslPolicyErrors.RemoteCertificateChainErrors |
                                                                                                SslPolicyErrors.RemoteCertificateNameMismatch)) == SslPolicyErrors.None &&
                                                                                    DevelopmentCertificate.Shared is { } expected &&
                                                                                    leaf.RawData.AsSpan().SequenceEqual(expected.RawData),
    };

    internal static async Task RunAsync(string moving, Func<HeldCatalogHandoff, Uri, string, CancellationToken, Task> exercise, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-held-batch");
        var ports = ListenPortPool.EndToEndTests;
        ClusterNode[] nodes = [new("n1", ports.HoldHttpUri()), new("n2", ports.HoldHttpUri()), new("n3", ports.HoldHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], ports), Voter(peers[1], ports), Voter(peers[2], ports)]);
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

    internal async Task ActivateAsync(CancellationToken token)
    {
        await FinishAsync(false, token);
        var next = Decision(_catalog.Current!).Change.Successors[0];
        if (next.Owner != _target || next.Epoch != _parent.Epoch + 1 || !_catalog.Current!.Ranges!.Routes.AsSpan().Contains(next))
            throw new InvalidOperationException("The held range did not move to its intended target.");
    }

    internal async Task FreezeAsync(CancellationToken token)
    {
        var view = _catalog.Current!;
        var successor = _parent with { Owner = _target, Id = Guid.NewGuid(), Epoch = _parent.Epoch + 1 };
        var change = new RangeChange(
            Guid.NewGuid(),
            Guid.NewGuid(),
            RangeDecisionLedger.Configuration(view, _parent.Owner),
            RangeDecisionLedger.Configuration(view, _target),
            [_parent],
            [successor]);
        _attempt = RangeHandoffProof.Identity(view.ClusterId, change);
        var pending = await _metadata.CommitCatalogAsync(
            new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                view.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, view.Revision, change)),
            token);
        if (Decision(pending).Reservation <= view.Revision)
            throw new InvalidOperationException("The catalog did not reserve the held range.");

        await WaitForViewsAsync(pending.Revision, token);
        await AdvanceUntilAsync(async stopping => (await _peers.ReadAsync(_parent.Owner, Attempt, stopping))?.Step == RangeTransferStep.Freeze, token);
        await VerifyFrozenAsync(token);
    }

    internal async Task<(ulong Interrupted, ulong Aborted, ulong Retried)> RecoverIncompleteSourceAsync(string cache, string key, CancellationToken token)
    {
        await FreezeAsync(token);
        var original = Attempt;
        var reservation = Decision(_catalog.Current!).Reservation;
        var (host, source) = await FindLeaderAsync(_hosts, _parent.Owner.ToString("N"), token);
        var entry = await host.Services.Require<OwnerCache>().Value.GetEntryAsync(new CacheKey(cache, key), token);
        if (entry == null || entry.ReplicaOrigin.Group != _parent.Owner)
            throw new InvalidOperationException("The frozen source lost the acknowledged value.");

        var freeze = ThrowHelper.Required(await RangeHandoffDriver.ReadLocalAsync(source, _parent.Owner, original, token), "The frozen range has no applied barrier.");

        // V2 stores the resumable prefix on the target. Interrupt the export one byte
        // before the end of its first chunk, with a valid digest for the bytes delivered.
        await using (var export = await _peers.ExportAsync(freeze, token))
        {
            var size = int.CreateChecked(Math.Min(export.Length, HandoffFields.ImageChunkBytes)) - 1;
            if (size < 1)
                throw new InvalidDataException("Expected a populated export.");
            var bytes = new byte[size];
            await export.ReadExactlyAsync(bytes, token);
            var digest = ReplicaTargetStageDigest.Hash(bytes);
            var committed = await _peers.AppendAsync(new RangeTransferRecord(original, default, RangeTransferStep.Chunk, freeze.Position, 0, digest, bytes), false, token);
            var copy = await _peers.ReadAsync(_target, original, token);
            if (copy is not { Step: RangeTransferStep.Chunk, Sequence: 1, Seal: null } || copy.Identity != original || copy.Position != committed.Position ||
                copy.Freeze != freeze.Position || !string.Equals(copy.Digest, ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, digest), StringComparison.Ordinal))
                throw new InvalidDataException("The target did not retain the exact interrupted prefix.");
        }

        await FinishAsync(true, token);
        var aborted = Decision(_catalog.Current!);
        var target = await ReadReleasedAsync(_target, original, token);
        var reopened = await ReadReleasedAsync(_parent.Owner, original, token);
        var decision = new HandoffLogPosition(aborted.Decision, aborted.DecisionTerm);
        if (!aborted.Aborted || aborted.Published != 0 || aborted.Decision <= reservation || aborted.Released <= aborted.Decision ||
            target is not { Step: RangeTransferStep.Abort, Seal: null } || target.Decision != decision || reopened.Step != RangeTransferStep.ReleaseFence ||
            reopened.Decision != decision || reopened.Position != aborted.Cleanup || !_catalog.Current!.Ranges!.Routes.AsSpan().Contains(_parent))
            throw new InvalidOperationException("An aborted prefix must release both participants without changing ownership.");

        await FreezeAsync(token);
        var retried = Decision(_catalog.Current).Reservation;
        if (Attempt.Attempt == original.Attempt || retried <= aborted.Released)
            throw new InvalidOperationException("The retry did not start a new attempt after cleanup.");
        await ActivateAsync(token);
        return (reservation, aborted.Decision, retried);
    }

    internal async Task VerifyFrozenAsync(CancellationToken token)
    {
        var frozen = await _peers.ReadAsync(_parent.Owner, Attempt, token);
        var view = _catalog.Current!;
        var proof = Decision(view);
        if (frozen?.Identity != Attempt || frozen.Step != RangeTransferStep.Freeze || frozen.Position != frozen.Freeze || proof.Aborted || proof.Decision != 0 ||
            proof.Published != 0 || proof.Released != 0 || !view.Ranges!.Routes.AsSpan().Contains(_parent))
            throw new InvalidOperationException($"Held freeze changed at revision {view.Revision}, attempt {Attempt.Attempt}.");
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
            _ = report.AppendLine().Append(
                CultureInfo.InvariantCulture,
                $"node={state.LocalNodeId} revision={view?.Revision} ranges={view?.Ranges != null} stopping={services.Require<INodeLifetime>().ApplicationStopping.IsCancellationRequested}");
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
            _ = report.Append(
                CultureInfo.InvariantCulture,
                $" state={status.MemberState}/{status.Readiness} logTerm={status.CurrentTerm} committed={status.CommitIndex}@{term} applied={status.LastAppliedIndex} voting={status.VotingConfiguration?.Index}");
        }
        catch (Exception error) when (error is OperationCanceledException or InvalidOperationException or IOException or ArgumentOutOfRangeException)
        {
            _ = report.Append(CultureInfo.InvariantCulture, $" log={error.GetType().Name}");
        }
    }

    private static string FindKey(in RangeRoute range, string exclude)
    {
        for (var index = 0; index < 4096; index++)
        {
            var key = $"batch-{index}";
            var hash = RangePartitioner.Hash(key);
            if (!string.Equals(key, exclude, StringComparison.Ordinal) && hash >= range.Start && hash < range.End)
                return key;
        }

        throw new InvalidOperationException("No matching range key.");
    }

    private static async Task<(ServerApplication Host, ReplicaGroupCommitter Leader)> FindLeaderAsync(ServerApplication[] hosts, string group, CancellationToken token)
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

    private static async Task<(HeldCatalogHandoff Handoff, string Stable)> PrepareAsync(ServerApplication[] hosts, string moving, CancellationToken token)
    {
        var (metadataHost, metadata) = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, token);
        var state = metadataHost.Services.Require<CatalogHostState>();
        try
        {
            await state.WaitUntilAsync(static catalog => catalog.Current?.Ranges is { Revision: > 0 }, token);
        }
        catch (TimeoutException error)
        {
            var progress = await DescribeBootstrapAsync(hosts);
            throw new TimeoutException($"{error.Message} Waiting for initial ranges on {state.LocalNodeId}.{progress}", error);
        }

        var view = state.Current!;
        if (!NativeRangeAuthority.TryResolve(view, "held-batch", moving, out var route))
            throw new InvalidOperationException("No range for the moving key.");
        var owner = route.Parent;
        var target = Guid.Empty;
        foreach (var group in view.Groups!.Placements)
        {
            if (group.Plan.GroupId != owner.Owner && group.Proof != null)
            {
                target = group.Plan.GroupId;
                break;
            }
        }

        if (target == Guid.Empty)
            throw new InvalidOperationException("The held range has no distinct ready target.");
        foreach (var other in view.Ranges!.Routes)
        {
            if (other.Owner != owner.Owner)
                return (new HeldCatalogHandoff(hosts, metadataHost, metadata, in owner, target, moving), FindKey(in other, moving));
        }

        throw new InvalidOperationException("The held batch needs a second data group.");
    }

    private static async Task<ServerApplication> StartAsync(
        ClusterIdentity identity,
        (ClusterNode Node, ServerPeer[] Peers) member,
        (string Manifest, string Directory) paths,
        CancellationToken token)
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
            application,
            static (host, stopping) => ServerHostingComposition.OpenStorageAsync(host.Services, stopping),
            token);
        return application;
    }

    private static CatalogNodeIdentity Voter(ServerPeer peer, ListenPortPool ports) => new(
        peer.NodeId,
        Guid.NewGuid(),
        peer.InterNodeUri!,
        peer.Uri,
        new UriBuilder("rediss", peer.Uri.Host, ports.AllocatePort()).Uri);

    private Task AdvanceUntilAsync(Func<CancellationToken, Task<bool>> stop, CancellationToken token)
    {
        var driver = new RangeHandoffDriver(new RangeBatchScheduler(TimeProvider.System), _catalog.LocalNodeId, _peers);
        return _catalog.WaitUntilValueAsync(
            async (state, stopping) =>
            {
                try
                {
                    if (await stop(stopping))
                        return true;
                    var view = state.Current!;
                    _ = await driver.AdvanceAsync(view, RangeHandoffWorker.Pending(view), stopping);
                }
                catch (Exception error) when (CatalogHandoffWorker.Retryable(error))
                {
                    // Recheck the committed proof after transport or leadership changes.
                }

                return false;
            },
            TimeSpan.FromSeconds(30),
            token);
    }

    private RangeDecision Decision(CatalogCheckpoint view) => ThrowHelper.Required(RangeHandoffProof.Find(view, Attempt), "The catalog lost the exact attempt.");

    private async Task FinishAsync(bool abort, CancellationToken token)
    {
        await AdvanceUntilAsync(
            _ =>
            {
                var proof = Decision(_catalog.Current!);
                return proof.Decision != 0 && proof.Aborted != abort
                    ? throw new InvalidOperationException("Unexpected decision for the held transfer.")
                    : Task.FromResult(proof.Released > 0);
            },
            token);
        await WaitForViewsAsync(_catalog.Current!.Revision, token);
    }

    private async Task<RangeTransferRecord> ReadReleasedAsync(Guid group, RangeTransferIdentity original, CancellationToken token)
    {
        // Peer discovery is restricted to live reservations. Verify that fence before inspecting the applied log.
        try
        {
            _ = await _peers.ReadAsync(group, original, token);
            throw new InvalidOperationException("Peer discovery accepted a released transfer.");
        }
        catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable && string.Equals(
                                                    error.Message,
                                                    ServerOpContract.SlotTransferInProgressDetail,
                                                    StringComparison.Ordinal))
        {
            // The catalog has closed this attempt on every host.
        }

        var (_, leader) = await FindLeaderAsync(_hosts, group.ToString("N"), token);
        var record = await RangeHandoffDriver.ReadLocalAsync(leader, group, original, token);
        return record?.Identity == original ? record : throw new InvalidDataException($"Group {group:N} has no matching record for released attempt {original.Attempt:N}.");
    }

    private Task WaitForViewsAsync(ulong revision, CancellationToken token) => (_hosts, Revision: revision).WaitUntilAsync(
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
}
