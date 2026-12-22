using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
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
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Elects new serving authorities while a real three-log handoff is still pending.</summary>
[NotInParallel]
public sealed partial class CatalogHandoffElectionHostingTests : NodeIntegrationTestBase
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
    public Task HandoffContinuesAfterLeaderLoss(bool loseSource, bool loseBoth, bool large, CancellationToken token) =>
        RunHandoffAsync((loseSource, loseBoth, large, false), token);

    /// <summary>Resumes a multi-chunk handoff after losing the target leader and access to its volume.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(300_000)]
    public Task LargeStagingSurvivesTargetDiskLoss(CancellationToken token) =>
        RunHandoffAsync((false, false, false, true), token);

    /// <summary>Data elects through a metadata outage while a previously frozen interval stays fenced.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(130_000)]
    public Task FrozenRangeSurvivesMetadataOutage(CancellationToken token) => MetadataOutage.VerifyAsync(token);

    /// <summary>Restarts the whole cluster with a frozen handoff before or after its catalog decision.</summary>
    /// <param name="decided">Whether the decision is durable before stopping the hosts.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(130_000)]
    public Task HandoffResumesAfterSeedlessRestart(bool decided, CancellationToken token) => FullRestart.VerifyAsync(decided, token);

    /// <summary>Delivers two previously successful replication replies after both participant groups elect new leaders.</summary>
    /// <param name="replicas">Data group size.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(130_000)]
    public Task LatePeerRepliesCannotRestoreAuthority(int replicas, CancellationToken token) =>
        RunHandoffAsync((false, true, false, false), token, new ReplicaNetworkFaults(), replicas);

    /// <summary>Replays the original activation and chunk against the recovered target after a later acknowledged overwrite.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task ActivationReplayAfterSnapshot(CancellationToken token) => FullRestart.VerifyAsync(true, token, true);

    /// <summary>Races directed creates across the source fence and a five-voter election.</summary>
    /// <param name="both">Whether the stopped node leads both groups after the decision.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(180_000)]
    public Task FiveVotersFenceCompetingCreates(bool both, CancellationToken token) =>
        RunHandoffAsync((!both, both, false, false), token, replicas: 5);

    private static CatalogSlotRange FindUnrelatedRange(CatalogCheckpoint view, Guid source, Guid target)
    {
        foreach (var range in view.Slots!.Ranges)
        {
            if (range.GroupId != source && range.GroupId != target)
                return range;
        }

        throw new InvalidOperationException("The test needs a data group outside the handoff.");
    }

    private static async Task RunHandoffAsync(
        (bool LoseSource, bool LoseBoth, bool LargeAfter, bool LoseVolume) scenario, CancellationToken token, ReplicaNetworkFaults? network = null, int replicas = 3, CursorSchedule cursor = CursorSchedule.None, RestartPoint restart = RestartPoint.None, (int Prefix, ConcurrentQueue<string> Ballots)? apply = null)
    {
        var nodes = new ClusterNode[replicas];
        for (var i = 0; i < nodes.Length; i++)
            nodes[i] = new ClusterNode($"n{i + 1}", GetNextHttpUri());
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var directory = new TempDirectory("catalog-handoff-election");
        var voters = new CatalogNodeIdentity[replicas];
        for (var i = 0; i < voters.Length; i++)
            voters[i] = Voter(peers[i], i + 1);
        var manifest = cursor != CursorSchedule.None || restart != RestartPoint.None || apply != null
            ? RangeHostingManifest.Create(Guid.NewGuid(), [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)], replicas,
                [.. voters.AsSpan(GenesisManifest.MetadataVoters)])
            : new GenesisManifest(1, Guid.NewGuid(), [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)])
            {
                DataMembers = [.. voters.AsSpan(GenesisManifest.MetadataVoters)],
            };
        var hosts = new (ServerApplication App, Uri Address)[replicas];
        var path = Path.Join(directory, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var cursorHandoff = cursor != CursorSchedule.None;
            var setup = network ?? (scenario.LoseBoth || cursorHandoff ? new ReplicaNetworkFaults() : null);
            var control = new CursorHosts((owned, nodes, peers), (path, directory), (hosts, voters, setup, cursorHandoff || scenario.LoseBoth || restart == RestartPoint.SealingLeader));
            var handoff = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            if (restart == RestartPoint.SealingLeader || apply != null)
                FullRestart.DelayWorkers(control, handoff.Task, apply?.Ballots);
            await control.StartAllAsync(token);
            if (restart != RestartPoint.None || cursorHandoff || apply != null)
            {
                await (restart switch
                {
                    RestartPoint.SealingLeader => FullRestart.LoseSealingLeaderAsync(hosts, setup!, (directory, nodes, handoff), token),
                    RestartPoint.Activated or RestartPoint.Published => FullRestart.RangeRestart.ActivatedAsync(hosts, control, restart, token),
                    RestartPoint.None when apply is { } interruption => FullRestart.InterruptVoterAsync(hosts, control, handoff, interruption.Prefix, token),
                    RestartPoint.None => CursorHandoff.RunAsync(hosts, (setup!, control), cursor, token),
                    _ => throw new ArgumentOutOfRangeException(nameof(restart)),
                });
                return;
            }

            var rebuild = await ExerciseAsync(
                hosts,
                (scenario.LoseSource, scenario.LoseBoth, scenario.LargeAfter, scenario.LoseVolume ? address => LargeStage.ParkVolume(directory, nodes, address) : null),
                (LateReplies: network, Setup: setup),
                token);
            if (rebuild is { } target)
            {
                var former = Array.Find(nodes, node => node.Uri == target.FormerTarget);
                await using var blank = await VoterHost.StartDataVoterAsync(owned, (former, peers, replicas), path, Path.Join(directory, "fresh-target"), token);
                await VerifyRebuiltTargetAsync(blank, target, token);
            }
        }
        finally
        {
            await DisposeHostsAsync(hosts, nodes, manifest);
        }
    }

    private static async Task DisposeHostsAsync((ServerApplication App, Uri Address)[] hosts, ClusterNode[] nodes, GenesisManifest manifest)
    {
        foreach (var (app, _) in hosts)
        {
            if (app != null)
                await app.DisposeAsync();
        }

        CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Members);
    }

    private static async Task WaitForInitialSlotsAsync(CatalogHostState catalog, CancellationToken token)
    {
        try
        {
            // Bootstrap includes a separate election and a committed readiness proof for every data group.
            await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
        }
        catch (TimeoutException error)
        {
            var snapshot = catalog.Current;
            var placements = snapshot?.Groups?.Placements ?? [];
            var ready = 0;
            foreach (var placement in placements)
            {
                if (placement.Proof != null)
                    ready++;
            }

            throw new TimeoutException($"Initial slots unavailable on {catalog.LocalNodeId}, revision {snapshot?.Revision}, ready groups {ready}/{placements.Length}.", error);
        }
    }

    private static async Task<RecoveryTarget?> ExerciseAsync(
        (ServerApplication App, Uri Address)[] hosts, (bool LoseSource, bool LoseBoth, bool LargeAfter, Action<Uri>? ParkVolume) loss, (ReplicaNetworkFaults? LateReplies, ReplicaNetworkFaults? Setup) network, CancellationToken token)
    {
        const string tag = DefaultTag;
        const string key = "survives" + tag;
        var slot = RedisHashSlot.GetSlot(key);
        var initial = hosts[0].App.Services.Require<CatalogHostState>();
        await WaitForInitialSlotsAsync(initial, token);
        var original = initial.Current!.Slots!.Find(slot);
        var target = Other(initial.Current.Groups!, original.GroupId);
        var groups = (Source: original.GroupId.ToString("N"), Target: target.ToString("N"));
        var staged = loss.ParkVolume != null ? await LargeStage.WriteAsync(hosts, groups.Source, tag, initial.Current.Revision, token) : null;
        var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
        using (var channel = CreateBinaryChannel(metadata.Address))
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);

        var before = await CreateRace.FindAsync(hosts, groups, null, token);
        await Task.WhenAll(
            CreateRace.VerifyAsync(before, ("before", original.Epoch, original.Epoch), (true, null), tag, token),
            loss.LoseBoth && network.LateReplies == null ? RespRace.VerifyAsync(hosts, before, null, RespRace.Before, token) : Task.CompletedTask,
            network.LateReplies != null ? FreshReads.SeedAsync(before.Source, original.Epoch, token) : Task.CompletedTask);

        var beforeDecision = loss.LoseSource || loss.ParkVolume != null;
        var transfer = await StartAsync(metadata, (slot, original, target), beforeDecision ? before.Source : null, token);
        var pendingPrefix = staged != null ? await LargeStage.CommitFirstChunkAsync(metadata, transfer, token) : null;
        if (!beforeDecision)
            transfer = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);

        var outage = (Revision: transfer.Revision, original.Epoch, Tag: tag);
        if (network.LateReplies != null)
        {
            await LateReplies.VerifyAsync(hosts, network.LateReplies, metadata, (slot, original.Epoch, key, tag), transfer, token);
            return null;
        }

        var stopped = await ObserveElectionAsync(hosts, groups, (loss.LoseSource, loss.LoseBoth, network.Setup), outage, token);
        loss.ParkVolume?.Invoke(stopped.Address);
        var survivingMetadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, stopped.App, token);
        await WaitForCatalogAsync(survivingMetadata, transfer.Revision, token);

        if (pendingPrefix != null)
            await LargeStage.ResumeAsync(survivingMetadata, transfer, pendingPrefix, token);
        else if (beforeDecision)
            _ = await AdvanceAsync(survivingMetadata, CatalogTransferAction.Decide, token);

        var finished = await AdvanceAsync(survivingMetadata, CatalogTransferAction.ObserveActivation, token);
        var active = finished.Slots!.Find(slot);
        _ = await Assert.That(active.GroupId).IsEqualTo(target);
        _ = await Assert.That(active.Epoch).IsGreaterThan(original.Epoch);
        var activePair = await CreateRace.FindAsync(hosts, groups, stopped.App, token);
        await CreateRace.VerifyActivatedAsync(activePair, (original.Epoch, active.Epoch, finished.Revision), (key, tag), token);
        if (loss.LoseBoth)
            await RespRace.VerifyAsync(hosts, activePair, stopped.App, RespRace.Active, token);

        return loss.LoseSource || loss.LoseBoth
            ? null
            : await LargeStage.PrepareRecoveryAsync(hosts, activePair.Target, (stopped, key, tag), loss.LargeAfter, staged, token);
    }

    private static async Task<Authority> ObserveElectionAsync(
        (ServerApplication App, Uri Address)[] hosts,
        (string Source, string Target) groups,
        (bool LoseSource, bool LoseBoth, ReplicaNetworkFaults? Setup) loss,
        (ulong Revision, ulong Epoch, string Tag) outage,
        CancellationToken token)
    {
        var preparing = loss.LoseBoth
            ? await AlignLeadersAsync(hosts, groups, loss.Setup!, token)
            : await CreateRace.FindAsync(hosts, groups, null, token);
        await CreateRace.WaitForViewsAsync(preparing, outage.Revision, token);
        await CreateRace.VerifyAsync(preparing, ("frozen-before", outage.Epoch, outage.Epoch), (null, null), outage.Tag, token);
        var stopped = loss.LoseSource ? preparing.Source : preparing.Target;
        if (loss.LoseBoth)
        {
            await RespRace.VerifyAsync(hosts, preparing, null, RespRace.FrozenBefore, token);
            await WaitForSurvivingPrefixesAsync(hosts, stopped, groups, token);
        }

        await CreateRace.VerifyDuringExitAsync(preparing, (stopped, hosts, loss.LoseBoth), (outage.Epoch, outage.Tag), token);
        var elected = await CreateRace.FindAsync(hosts, groups, stopped.App, token);
        var changed = loss.LoseSource ? elected.Source : elected.Target;
        _ = await Assert.That(changed.Term).IsGreaterThan(stopped.Term);
        if (loss.LoseBoth)
            _ = await Assert.That(elected.Source.Term).IsGreaterThan(preparing.Source.Term);

        await CreateRace.WaitForViewsAsync(elected, outage.Revision, token);
        await CreateRace.VerifyAsync(elected, ("frozen-after", outage.Epoch, outage.Epoch), (null, null), outage.Tag, token);
        if (loss.LoseBoth)
            await RespRace.VerifyAsync(hosts, elected, stopped.App, RespRace.FrozenAfter, token);

        return stopped;
    }

    private static async Task<(Authority Source, Authority Target)> AlignLeadersAsync(
        (ServerApplication App, Uri Address)[] hosts, (string Source, string Target) groups, ReplicaNetworkFaults network, CancellationToken token)
    {
        var pair = await CreateRace.FindAsync(hosts, groups, null, token);
        if (pair.Source.App == pair.Target.App)
            return pair;

        var chosen = pair.Source.App.Services.Require<CatalogHostState>().LocalNodeId;
        network.AdmitOnlyCandidate(groups.Target, chosen);
        try
        {
            pair.Target.Committer.Election!.Voting.YieldLeadership(pair.Target.Term);
            var shared = pair.Source.App.Services.Require<ReplicaGroupCommitters>();
            await (Committers: shared, groups.Source, groups.Target).WaitUntilAsync(
                static state => state.Committers.FindAuthorized(state.Source) != null && state.Committers.FindAuthorized(state.Target) != null,
                TimeSpan.FromSeconds(25),
                TimeProvider.System,
                token);
            var current = await CreateRace.FindAsync(hosts, groups, null, token);
            _ = await Assert.That(current.Source.Address).IsEqualTo(current.Target.Address);
            _ = await Assert.That(current.Target.Term).IsGreaterThan(pair.Target.Term);
            await Console.Out.WriteLineAsync($"Prepared common authority at {current.Target.Address} in target term {current.Target.Term}.".AsMemory(), token);
            return current;
        }
        finally
        {
            network.RestoreCandidates();
        }
    }

    private static async Task WaitForSurvivingPrefixesAsync(
        (ServerApplication App, Uri Address)[] hosts, Authority stopped, (string Source, string Target) groups, CancellationToken token)
    {
        foreach (var (app, _) in hosts)
        {
            if (app == stopped.App)
                continue;

            await Task.WhenAll(
                CatalogRespDiscoveryHostingTests.WaitForSharedPrefixAsync(stopped.App.Services, app.Services, groups.Source, token),
                CatalogRespDiscoveryHostingTests.WaitForSharedPrefixAsync(stopped.App.Services, app.Services, groups.Target, token));
        }

        await Console.Out.WriteLineAsync($"Stopping the verified common hosted authority at {stopped.Address}.".AsMemory(), token);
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
        var local = blank.Services.Require<OwnerCache>().Value;
        try
        {
            await (Registry: registry, Target: target, Local: local).WaitUntilValueAsync(
                static async (state, stopping) =>
                {
                    return state.Registry.TryGetLog(state.Target.Group, out var log) &&
                           (await log.GetRetentionAsync(stopping)).SnapshotIndex >= state.Target.Through &&
                           (await log.GetStatusAsync(stopping)).MemberState == GroupMemberState.Complete &&
                           string.Equals(StoredValueProbe.Text((await state.Local.GetEntryAsync(new CacheKey("default", state.Target.Key), stopping))?.Value), "catalog-ready", StringComparison.Ordinal);
                },
                TimeSpan.FromSeconds(90),
                token);
        }
        catch (TimeoutException error)
        {
            if (!registry.TryGetLog(target.Group, out var log))
                throw new InvalidOperationException($"Blank target did not open replica group {target.Group}.", error);

            var status = await log.GetStatusAsync(token);
            var retention = await log.GetRetentionAsync(token);
            var key = await local.GetEntryAsync(new CacheKey("default", target.Key), token);
            throw new InvalidOperationException(
                $"Blank target group {target.Group} did not restore the selected key. Expected snapshot index >= {target.Through}; observed {retention.SnapshotIndex}. Member {status.MemberState}, committed {status.CommitIndex}, applied {status.LastAppliedIndex}, key present {key != null}.",
                error);
        }

        if (target.Large != null)
            await target.Large.VerifyAsync(blank, target.Group, token);
    }

    private static async Task<CatalogCheckpoint> StartAsync(
        Authority metadata,
        (int Slot, CatalogSlotRange Owner, Guid Target) placement,
        Authority? compactSource,
        CancellationToken token,
        Action<HandoffPeerRequest>? captureFreeze = null)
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
                if (freezePoint != null)
                    captureFreeze?.Invoke(freeze);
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
                if (exported is { Ready: not null, Chunks: > 0 })
                    return true;

                var inspect = new HandoffPeerRequest { Cluster = clusterId, Intent = interval, Step = HandoffPeerStep.InspectSource };
                var retained = await client.SendAsync(groups, inspect, stopping);
                if (retained is { Chunks: > 0, Ready: null })
                    throw new InvalidOperationException($"Source capture left {retained.Chunks} unsealed chunks at {state.Freeze}. The attempt requires catalog abort.");

                _ = await Assert.That(retained is { Ready: not null, Chunks: 0 }).IsFalse().Because("A populated slot cannot produce an empty image.");
                return retained is { Ready: not null, Chunks: > 0 } && retained.Freeze == state.Freeze;
            },
            TimeSpan.FromSeconds(90),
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
            TimeSpan.FromSeconds(90),
            token);
        return catalog.Current!;
    }

    private static async Task<Authority> FindLeaderAsync(
        (ServerApplication App, Uri Address)[] hosts, string group, ServerApplication? removed, CancellationToken token, TimeSpan? timeout = null)
    {
        Authority? found = null;
        try
        {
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
                timeout ?? TimeSpan.FromSeconds(10),
                TimeProvider.System,
                token);
        }
        catch (TimeoutException ex)
        {
            var details = await CatalogElectionDiagnostics.DescribeAsync(hosts, group, removed, token);
            throw new TimeoutException($"No authorized leader. {details}", ex);
        }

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

    private static bool HasAppliedCatalog((ServerApplication App, Uri Address)[] hosts, ulong revision)
    {
        foreach (var (app, _) in hosts)
        {
            var current = app.Services.Require<CatalogHostState>().Current;
            if (current == null || current.Revision < revision)
                return false;
        }

        return true;
    }

    private static async Task VerifyValueAsync(Uri address, string key, string expected, CancellationToken token)
    {
        using var channel = CreateBinaryChannel(address);
        var request = new GetValueAsyncRequest { CacheName = "default", Key = key };
        await (Client: new CacheWireClient(channel), Request: request, Expected: expected).WaitUntilValueAsync(
            static async (state, stopping) =>
            {
                try
                {
                    var read = await state.Client.GetValueAsync(state.Request, cancellationToken: stopping);
                    _ = await Assert.That((read.Found, read.Value?.StringValue)).IsEqualTo((true, state.Expected));
                    return true;
                }
                catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable &&
                    string.Equals(error.Message, ServerOpContract.NoLeaderAuthorityDetail, StringComparison.Ordinal))
                {
                    return false;
                }
            },
            token);
    }

    private sealed record RecoveryTarget(Uri FormerTarget, string Group, string Key, ulong Through, LargeReplicaImage? Large);

    private static class LateReplies
    {
        internal static async Task VerifyAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority metadata,
            (int Slot, ulong Epoch, string Key, string Tag) state,
            CatalogCheckpoint transfer,
            CancellationToken token)
        {
            var claim = transfer.Transfers[0];
            var groups = (Source: claim.Source.ToString("N"), Target: claim.Target.ToString("N"));
            var before = await AlignLeadersAsync(hosts, groups, network, token);
            _ = await Assert.That(before.Source.Address).IsEqualTo(before.Target.Address);
            await CreateRace.WaitForViewsAsync(before, transfer.Revision, token);
            await using var stale = await FreshReads.OpenAsync(before.Source, state.Epoch, token);
            await stale.VerifyRefusalAsync(token);
            var nodeId = before.Source.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var held = network.Arm(
                nodeId,
                (groups.Source, before.Source.Term),
                (groups.Target, before.Target.Term),
                hosts.Length,
                () => (before.Source.Committer.ConfirmReadAsync(token), before.Target.Committer.ConfirmReadAsync(token)));
            await held.WaitForRepliesAsync(token);
            _ = await Assert.That(held.Confirmations.Source.IsCompleted || held.Confirmations.Target.IsCompleted).IsFalse();
            held.Isolate();

            var replaced = await CreateRace.FindAsync(hosts, groups, before.Source.App, token);
            _ = await Assert.That(replaced.Source.Term).IsGreaterThan(before.Source.Term);
            _ = await Assert.That(replaced.Target.Term).IsGreaterThan(before.Target.Term);
            await CreateRace.WaitForViewsAsync(replaced, transfer.Revision, token);
            await CreateRace.VerifyAsync(replaced, ("during-peer-delay", state.Epoch, state.Epoch), (null, null), state.Tag, token);

            var active = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var owner = active.Slots!.Find(state.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((claim.Target, state.Epoch + 1));
            await CreateRace.VerifyActivatedAsync(replaced, (state.Epoch, owner.Epoch, active.Revision), (state.Key, state.Tag), token);
            await OverwriteAsync(replaced.Target, state.Key, token);

            await using var current = await FreshReads.OpenAsync(replaced.Target, owner.Epoch, token);
            await current.VerifyValuesAsync(false, token);
            await FreshReads.ChangeAsync(replaced.Target, owner.Epoch, token);
            var acknowledged = Stopwatch.GetTimestamp();
            var reads = FreshReads.AfterAckAsync(stale, current, acknowledged, token);
            var fresh = DynamicMinorityNativeProbe.VerifyAsync(
                before.Source.Address, (groups.Source, state.Epoch, before.Source.Term), "default", [state.Key, "absent" + state.Tag], token);
            var confirmation = before.Source.Committer.ConfirmReadAsync(token);
            held.Release();
            await held.WaitForDeliveryAsync(token);
            await Task.WhenAll(fresh, reads);
            await FreshReads.VerifyRetiredAsync(held.Confirmations, confirmation, token);
            await CreateRace.VerifyAsync(before, ("after-peer-delay", state.Epoch, owner.Epoch), (null, null), state.Tag, token);
            await VerifyValueAsync(replaced.Target.Address, "active" + state.Tag, "target", token);
            await VerifyValueAsync(replaced.Target.Address, state.Key, "after-takeover", token);
        }

        private static async Task OverwriteAsync(Authority target, string key, CancellationToken token)
        {
            using var writer = CreateBinaryChannel(target.Address);
            var overwrite = CreateWrite(key);
            overwrite.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "after-takeover" } };
            _ = await new CacheWireClient(writer).SetEntryAsync(overwrite, cancellationToken: token);
            await VerifyValueAsync(target.Address, key, "after-takeover", token);
        }
    }

    private static partial class FullRestart
    {
        private const string Tag = "{seedless-handoff}";
        private const string Key = "preserved" + Tag;

        internal static async Task VerifyAsync(bool decided, CancellationToken token, bool replay = false)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-pending-handoff-restart");
            var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var (diskA, diskB, diskC) = (Path.Join(directory, "a"), Path.Join(directory, "b"), Path.Join(directory, "c"));
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                Paused paused;
                await using (var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, diskA, token))
                await using (var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, diskB, token))
                await using (var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, diskC, token))
                {
                    (ServerApplication App, Uri Address)[] hosts = [(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)];
                    paused = await PauseAsync(hosts, decided, token);
                    if (replay)
                        paused = await OverwriteAsync(hosts, paused, token);
                }

                File.Delete(path);
                await using var first = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), null, diskA, token);
                await using var second = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), null, diskB, token);
                await using var third = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), null, diskC, token);
                await FinishAsync([(first, nodes[0].Uri), (second, nodes[1].Uri), (third, nodes[2].Uri)], paused, token);
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
            }
        }

        private static async Task<Paused> PauseAsync((ServerApplication App, Uri Address)[] hosts, bool decided, CancellationToken token, string? additionalKey = null, TryAddEntryAsyncRequest? declined = null)
        {
            var slot = RedisHashSlot.GetSlot(Key);
            var state = hosts[0].App.Services.Require<CatalogHostState>();
            await WaitForInitialSlotsAsync(state, token);
            var start = state.Current!;
            var owner = start.Slots!.Find(slot);
            var target = Other(start.Groups!, owner.GroupId);
            var source = await FindLeaderAsync(hosts, owner.GroupId.ToString("N"), null, token);
            using (var channel = CreateBinaryChannel(source.Address))
            {
                var client = new CacheWireClient(channel);
                await VerifyWriteAsync(client, Key, token);
                if (additionalKey != null)
                {
                    var second = CreateWrite(additionalKey);
                    second.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "second-confirmed" } };
                    _ = await client.SetEntryAsync(second, cancellationToken: token);
                    if (declined != null)
                    {
                        // Exercise a committed refusal. Admission can answer an existing-key add with a fenced read alone.
                        // The wire writes may have crossed an election. The direct committer cannot follow a redirect.
                        source = await FindLeaderAsync(hosts, owner.GroupId.ToString("N"), null, token);
                        var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText(DeclinedValue), Version = 1 };
                        try
                        {
                            _ = await Assert.That(await source.Committer.CommitTryAddAsync(declined.OperationId, declined.CacheName, declined.Key, entry, token)).IsFalse();
                        }
                        catch (SquirixException error) when (error.Code == SquirixErrorCode.CommitOutcomeUnknown)
                        {
                            await ReportVotersAsync(hosts, source.Committer.GroupId, token);
                            throw;
                        }
                    }
                }
            }

            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var paused = await StartAsync(metadata, (slot, owner, target), source, token);
            if (decided)
                paused = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);

            await (Hosts: hosts, paused.Revision).WaitUntilAsync(
                static current => HasAppliedCatalog(current.Hosts, current.Revision),
                token);
            _ = await Assert.That(paused.Transfers[0].Batch!.Decision != null).IsEqualTo(decided);
            return new Paused(owner, paused.Transfers[0], paused.Revision, metadata.Term);
        }

        private static async Task ReportVotersAsync((ServerApplication App, Uri Address)[] hosts, string group, CancellationToken token)
        {
            using var diagnostic = new TimedCancellation(TimeSpan.FromSeconds(1), TimeProvider.System, token);
            foreach (var (app, address) in hosts)
            {
                try
                {
                    if (app.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var log))
                        Console.WriteLine($"Voter {address} {await log.GetStatusAsync(diagnostic.Token)}");
                    else
                        Console.WriteLine($"Voter {address} has no log for {group}.");
                }
                catch (Exception error) when (error is OperationCanceledException or InvalidOperationException or IOException)
                {
                    Console.WriteLine($"Voter {address} status unavailable for {group}: {error}");
                }
            }
        }

        private static async Task FinishAsync((ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var transfer = paused.Claim;
            var groups = (Source: transfer.Source.ToString("N"), Target: transfer.Target.ToString("N"));
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(30));
            _ = await Assert.That(metadata.Term).IsGreaterThan(paused.Term);
            await WaitForCatalogAsync(metadata, paused.Revision, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>().Current!;
            if (paused.Replay != null)
            {
                await ReplayAsync(hosts, paused, token);
                return;
            }

            _ = await Assert.That(catalog.Slots!.Find(transfer.Slot)).IsEqualTo(paused.Owner);
            _ = await Assert.That(catalog.Transfers[0]).IsEqualTo(transfer);
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, paused.Revision, token);
            await CreateRace.VerifyAsync(pair, ("seedless-before-activation", paused.Owner.Epoch, paused.Owner.Epoch), (null, null), Tag, token);
            if (transfer.Batch!.Decision == null)
                _ = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);

            var settled = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var final = settled.Slots!.Find(transfer.Slot);
            _ = await Assert.That((final.GroupId, final.Epoch)).IsEqualTo((transfer.Target, paused.Owner.Epoch + 1));
            var active = await FindLeaderAsync(hosts, groups.Target, null, token);
            await WaitForCatalogAsync(active, settled.Revision, token);
            await VerifyValueAsync(active.Address, Key, "catalog-ready", token);
        }

        private static async Task<Paused> OverwriteAsync((ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var claim = paused.Claim;
            var batch = claim.Batch!;
            var proof = batch.Decision!;
            var group = claim.Target.ToString("N");
            var target = await FindLeaderAsync(hosts, group, null, token);
            _ = await Assert.That(target.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
            var stage = await log!.ReadTargetStageAsync(claim.Slot, proof.Ready.Index, token);
            _ = await Assert.That(stage!.ChunkCount).IsEqualTo(1);
            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(log, stage, 0, token);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var settled = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            await WaitForCatalogAsync(target, settled.Revision, token);
            using var channel = CreateBinaryChannel(target.Address);
            var write = CreateWrite(Key);
            write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "newer-than-activation" } };
            _ = await new CacheWireClient(channel).SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(target.Address, Key, "newer-than-activation", token);
            var through = await CompactCommittedPrefixAsync(target, token);
            _ = await Assert.That(through).IsGreaterThan(proof.Ready.Index);
            return paused with { Revision = settled.Revision, Replay = new ReplayState(target.Address, through, bytes.ToArray()) };
        }

        private static async Task ReplayAsync((ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var replay = paused.Replay!;
            var claim = paused.Claim;
            var batch = claim.Batch!;
            var proof = batch.Decision!;
            var group = claim.Target.ToString("N");
            var (prior, _) = Array.Find(hosts, h => h.Address == replay.Endpoint);
            var registry = prior.Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
            var snapshot = (await log!.GetRetentionAsync(token)).SnapshotIndex;
            _ = await Assert.That(snapshot).IsGreaterThanOrEqualTo(replay.Through);
            var installed = await log.ReadTargetStageAsync(claim.Slot, snapshot, token);
            _ = await Assert.That(installed?.ActivationDecisionIndex).IsEqualTo(batch.DecisionIndex);
            _ = await Assert.That(installed?.Ready).IsEqualTo(proof.Ready);
            var restored = prior.Services.Require<OwnerCache>().Value;
            var local = await restored.GetEntryAsync(new CacheKey("default", Key), token);
            _ = await Assert.That(StoredValueProbe.Text(local?.Value)).IsEqualTo("newer-than-activation");
            var current = await FindLeaderAsync(hosts, group, null, token);
            await WaitForCatalogAsync(current, paused.Revision, token);
            var catalog = current.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(catalog.Slots!.Find(claim.Slot).GroupId).IsEqualTo(claim.Target);
            var intent = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper);
            var activation = new ReplicaTargetStageRecord(
                1,
                catalog.ClusterId,
                default,
                ReplicaTargetStageAction.Activate,
                intent,
                proof.Freeze,
                1,
                Digest: proof.ManifestDigest,
                ActivationDecisionIndex: batch.DecisionIndex,
                SealedAt: proof.Ready);
            var chunk = new ReplicaTargetStageRecord(1, catalog.ClusterId, default, ReplicaTargetStageAction.Chunk, intent, proof.Freeze, Payload: replay.Bytes);
            _ = await Assert.That(await current.Committer.CommitTargetStageAsync(activation, token)).IsNull();
            _ = await Assert.That(await current.Committer.CommitTargetStageAsync(chunk, token)).IsNull();
            await VerifyValueAsync(current.Address, Key, "newer-than-activation", token);
            var after = await restored.GetEntryAsync(new CacheKey("default", Key), token);
            _ = await Assert.That(StoredValueProbe.Text(after?.Value)).IsEqualTo("newer-than-activation");
        }

        private sealed record ReplayState(Uri Endpoint, ulong Through, byte[] Bytes);

        private sealed record Paused(CatalogSlotRange Owner, CatalogTransferClaim Claim, ulong Revision, ulong Term, ReplayState? Replay = null);
    }

    private static class MetadataOutage
    {
        internal static async Task VerifyAsync(CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-outage-frozen-range");
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                await using var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token, network.Bind("n1"));
                await using var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token, network.Bind("n2"));
                await using var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token, network.Bind("n3"));
                await VerifyElectionAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, token);
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
            }
        }

        private static async Task VerifyElectionAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            const string key = "acknowledged{metadata-outage-frozen}";
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
            var topology = catalog.Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(topology, "default", key, out var route)).IsTrue();
            var owner = route.Parent;
            var target = Other(topology.Groups!, owner.Owner);
            var separate = topology.Ranges!.Routes.First(range => range.Owner != owner.Owner && range.Owner != target);
            var stationaryKey = KeyInRange(in separate, "unrelated");
            var group = separate.Owner.ToString("N");
            var movers = (Source: owner.Owner.ToString("N"), Target: target.ToString("N"));
            var original = await FindLeaderAsync(hosts, group, null, token);
            await VerifyWriteAtAsync(original.Address, stationaryKey, token);
            var source = await FindLeaderAsync(hosts, movers.Source, null, token);
            await VerifyWriteAtAsync(source.Address, key, token);

            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var id = await CursorHandoff.ReserveRangeAsync(metadata, owner, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Sealed, token);
            var frozen = metadata.App.Services.Require<CatalogHostState>().Current!;
            await (Hosts: hosts, frozen.Revision).WaitUntilAsync(
                static state => HasAppliedCatalog(state.Hosts, state.Revision),
                token);
            network.Isolate();
            await hosts.WaitUntilAsync(static current => NoCatalogAuthority(current), token);
            await original.App.DisposeAsync();
            var elected = await FindLeaderAsync(hosts, group, original.App, token);
            _ = await Assert.That(elected.Term).IsGreaterThan(original.Term);
            await VerifyStationaryAsync(elected.Address, stationaryKey, token);
            var frozenPair = await CreateRace.FindAsync(hosts, movers, original.App, token);
            await CreateRace.WaitForViewsAsync(frozenPair, frozen.Revision, token);
            await CreateRace.VerifyAsync(frozenPair, ("metadata-outage", owner.Epoch, owner.Epoch), (null, null), KeyInRange(owner, "metadata-outage"), null, token);
            var stalled = elected.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(RangeHandoffProof.Find(stalled, id)?.Decision).IsEqualTo(0UL);

            network.Heal();
            var receiver = await ResumeAsync(hosts, original.App, id, frozen.Revision, key, token);
            await VerifyValueAsync(receiver.Address, key, "catalog-ready", token);
            await VerifyValueAsync(elected.Address, stationaryKey, "without-metadata", token);
        }

        private static async Task<Authority> ResumeAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ServerApplication stopped,
            RangeTransferIdentity id, ulong revision, string key, CancellationToken token)
        {
            var restored = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, stopped, token);
            await WaitForCatalogAsync(restored, revision, token);
            await CursorHandoff.AdvanceToAsync(restored, id, CursorHandoff.CursorCut.Released, token);
            var completed = restored.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(completed, "default", key, out var route)).IsTrue();
            _ = await Assert.That((route.Parent.Owner, route.Parent.Epoch)).IsEqualTo((id.Target, id.Parent.Epoch + 1));
            var receiver = await FindLeaderAsync(hosts, id.Target.ToString("N"), stopped, token);
            await WaitForCatalogAsync(receiver, completed.Revision, token);
            return receiver;
        }

        private static bool NoCatalogAuthority((ServerApplication App, Uri Address)[] hosts)
        {
            foreach (var (app, _) in hosts)
            {
                if (app.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) != null)
                    return false;
            }

            return true;
        }

        private static async Task VerifyWriteAtAsync(Uri address, string key, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(address);
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);
        }

        private static async Task VerifyStationaryAsync(Uri address, string key, CancellationToken token)
        {
            await VerifyValueAsync(address, key, "catalog-ready", token);
            using var channel = CreateBinaryChannel(address);
            var client = new CacheWireClient(channel);
            var write = CreateWrite(key);
            write.Entry = write.Entry.GetValueOrDefault() with { Value = new CacheValue { StringValue = "without-metadata" } };
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(address, key, "without-metadata", token);
        }
    }

    private static class LargeStage
    {
        internal static async Task<LargeReplicaImage> WriteAsync(
            (ServerApplication App, Uri Address)[] hosts, string group, string tag, ulong revision, CancellationToken token)
        {
            var leader = await ReadyLeaderAsync(token);
            var channel = CreateBinaryChannel(leader.Address);
            try
            {
                return await LargeReplicaImage.StoreAsync(AddAsync, tag, token);
            }
            finally
            {
                channel.Dispose();
            }

            async Task<Authority> ReadyLeaderAsync(CancellationToken stopping)
            {
                var current = await FindLeaderAsync(hosts, group, null, stopping);
                await WaitForCatalogAsync(current, revision, stopping);
                _ = await Assert.That(current.Committer.Applier.Owners!.GetOwner("large-snapshot", tag)).IsEqualTo(group);
                return current;
            }

            async Task<TryAddAsyncResponse> AddAsync(TryAddEntryAsyncRequest request, CancellationToken stopping)
            {
                var retries = 0;
                while (true)
                {
                    try
                    {
                        return await new CacheWireClient(channel).AddEntryIfAbsentAsync(request, cancellationToken: stopping);
                    }
                    catch (ServerCallException error) when (retries < 2 && IsNoLeader(error))
                    {
                        retries++;
                        var current = await ReadyLeaderAsync(stopping);
                        channel.Dispose();
                        channel = CreateBinaryChannel(current.Address);
                    }
                }
            }
        }

        internal static async Task<HandoffPeerReceipt> CommitFirstChunkAsync(
            Authority metadata, CatalogCheckpoint view, CancellationToken token)
        {
            var (peers, intent) = Stage(metadata, view);
            var inspect = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.InspectSource };
            var exported = ThrowHelper.Required(await peers.SendAsync(view.Groups!, inspect, token), "No source image exists for the frozen interval.");
            _ = await Assert.That(exported.Chunks).IsGreaterThan(1);
            _ = await Assert.That(exported.Freeze).IsNotNull();
            _ = await Assert.That(exported.Ready).IsNotNull();
            var read = new HandoffPeerRequest
            {
                Cluster = view.ClusterId,
                Intent = intent,
                Step = HandoffPeerStep.ReadChunk,
                Freeze = exported.Freeze,
                Ready = exported.Ready,
            };
            var first = ThrowHelper.Required(await peers.SendAsync(view.Groups!, read, token), "The source did not return its first staged chunk.");
            var stage = new HandoffPeerRequest
            {
                Cluster = view.ClusterId,
                Intent = intent,
                Step = HandoffPeerStep.StageChunk,
                Freeze = exported.Freeze,
                Bytes = first.Bytes,
            };
            var staged = ThrowHelper.Required(await peers.SendAsync(view.Groups!, stage, token), "The target did not durably stage the first chunk.");
            _ = await Assert.That(staged.Chunks).IsEqualTo(1);
            _ = await Assert.That(staged.Ready).IsNull();
            return staged;
        }

        internal static void ParkVolume(string directory, ClusterNode[] nodes, Uri stopped)
        {
            var index = Array.FindIndex(nodes, node => node.Uri == stopped);
            var folder = index >= 0 ? nodes[index].NodeId : throw new InvalidOperationException("The stopped target is absent from the test cluster.");

            Directory.Move(Path.Join(directory, folder), Path.Join(directory, "unavailable-target"));
        }

        internal static async Task ResumeAsync(
            Authority metadata, CatalogCheckpoint view, HandoffPeerReceipt expected, CancellationToken token)
        {
            await VerifyPrefixAsync(metadata, view, expected, token);
            try
            {
                _ = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);
            }
            catch (TimeoutException error)
            {
                var (peer, intent) = Stage(metadata, view);
                var source = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.InspectSource };
                var target = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.InspectTarget };
                using var diagnostic = new TimedCancellation(TimeSpan.FromSeconds(2), TimeProvider.System, token);
                var stages = await Task.WhenAll(
                    InspectForTimeoutAsync(peer, view.Groups!, source, diagnostic.Token),
                    InspectForTimeoutAsync(peer, view.Groups!, target, diagnostic.Token));
                token.ThrowIfCancellationRequested();
                throw new TimeoutException(
                    $"Slot {intent.Slot}, attempt {intent.AttemptIndex} did not resume after target disk loss. Source: {stages[0]}. Target: {stages[1]}.", error);
            }
        }

        internal static async Task<RecoveryTarget> PrepareRecoveryAsync(
            (ServerApplication App, Uri Address)[] hosts, Authority serving, (Authority Former, string Key, string Tag) fixture, bool loadAfter, LargeReplicaImage? staged, CancellationToken token)
        {
            var group = serving.Committer.GroupId;
            if (loadAfter)
            {
                var live = Array.FindAll(hosts, host => host.App != fixture.Former.App);
                var revision = serving.App.Services.Require<CatalogHostState>().Current!.Revision;
                staged = await WriteAsync(live, group, fixture.Tag, revision, token);
                serving = await FindLeaderAsync(live, group, null, token);
            }
            else if (staged != null)
            {
                await staged.VerifyAsync(serving.App, group, token);
            }

            var through = await CompactCommittedPrefixAsync(serving, token);
            return new RecoveryTarget(fixture.Former.Address, group, fixture.Key, through, staged);
        }

        private static async Task<string> InspectForTimeoutAsync(
            CatalogHandoffPeerClient peer, CatalogGroupDirectory groups, HandoffPeerRequest request, CancellationToken token)
        {
            try
            {
                var receipt = await peer.SendAsync(groups, request, token);
                return receipt == null
                    ? "no participant response"
                    : $"{receipt.Chunks} chunks, freeze {receipt.Freeze}, ready {receipt.Ready}";
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                return "participant probe timed out";
            }
            catch (ServerCallException error)
            {
                return $"participant returned {error.StatusCode}";
            }
        }

        private static async Task VerifyPrefixAsync(
            Authority metadata, CatalogCheckpoint view, HandoffPeerReceipt expected, CancellationToken token)
        {
            var (peers, intent) = Stage(metadata, view);
            var inspect = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.InspectTarget };
            HandoffPeerReceipt? prefix = null;
            await (Peers: peers, View: view, Request: inspect).WaitUntilValueAsync(
                async (state, stopping) =>
                {
                    prefix = await state.Peers.SendAsync(state.View.Groups!, state.Request, stopping);
                    return prefix != null;
                },
                token);
            _ = await Assert.That((prefix!.Chunks, prefix.Digest, prefix.Freeze, prefix.Ready))
                .IsEqualTo((expected.Chunks, expected.Digest, expected.Freeze, expected.Ready));
        }

        private static (CatalogHandoffPeerClient Peers, HandoffInterval Intent) Stage(Authority metadata, CatalogCheckpoint view)
        {
            var claim = view.Transfers[0];
            var batch = claim.Batch!;
            return (ConnectParticipants(metadata.App.Services), new HandoffInterval(
                claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper));
        }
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

        internal static Task VerifyAsync(
            (Authority Source, Authority Target) pair, (string Phase, ulong SourceEpoch, ulong TargetEpoch) route, (bool? Source, bool? Target) expected, string tag, CancellationToken token) =>
            VerifyAsync(pair, route, expected, route.Phase + tag, null, token);

        internal static async Task VerifyAsync(
            (Authority Source, Authority Target) pair, (string Phase, ulong SourceEpoch, ulong TargetEpoch) route, (bool? Source, bool? Target) expected, string key, ClientHistory? history, CancellationToken token)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = AddAsync(pair.Source, (key, route.SourceEpoch, "source"), gate.Task, history, token);
            var target = AddAsync(pair.Target, (key, route.TargetEpoch, "target"), gate.Task, history, token);
            gate.SetResult();
            var outcomes = await Task.WhenAll(source, target);
            _ = await Assert.That((outcomes[0], outcomes[1])).IsEqualTo(expected).Because(route.Phase);
            var result = $"Create race {route.Phase}: source {pair.Source.Term}/{route.SourceEpoch}={outcomes[0]?.ToString() ?? "refused"}, target {pair.Target.Term}/{route.TargetEpoch}={outcomes[1]?.ToString() ?? "refused"}";
            await Console.Out.WriteLineAsync(result.AsMemory(), token);
        }

        internal static async Task VerifyDuringExitAsync(
            (Authority Source, Authority Target) pair, (Authority Stopped, (ServerApplication App, Uri Address)[] Hosts, bool Both) exit, (ulong Epoch, string Tag) route, CancellationToken token)
        {
            var candidate = FindSurvivor(exit.Hosts, exit.Stopped.App);
            var source = pair.Source.App == exit.Stopped.App ? pair.Source with { Address = candidate } : pair.Source;
            var target = pair.Target.App == exit.Stopped.App ? pair.Target with { Address = candidate } : pair.Target;
            await using var left = exit.Both ? await RespRace.ConnectSurvivorAsync(exit.Hosts, exit.Stopped.App, false, token) : null;
            await using var right = exit.Both ? await RespRace.ConnectSurvivorAsync(exit.Hosts, exit.Stopped.App, true, token) : null;
            var stopped = exit.Stopped.App.DisposeAsync();
            try
            {
                await Task.WhenAll(
                    VerifyAsync((source, target), ("electing", route.Epoch, route.Epoch), (null, null), route.Tag, token),
                    exit.Both ? RespRace.VerifyElectionAsync(left!, right!, token) : Task.CompletedTask);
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

        private static async Task<bool?> AddAsync(Authority authority, (string Key, ulong Epoch, string Value) write, Task gate, ClientHistory? history, CancellationToken token)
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
                Hint = CursorWire.DirectHint(authority, CacheName, write.Key, write.Epoch),
                PayloadMessage = add,
            };

            await gate.WaitAsync(token);
            var call = history?.Begin(authority, write.Epoch, "Native", "ADD", write.Key);
            try
            {
                var response = await channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, TryAddAsyncResponse.Parser, null, token);
                call?.Complete(response.Added ? "ack" : "exists", write.Value);
                return response.Added;
            }
            catch (ServerCallException error) when (error.Message != ServerOpContract.CommitOutcomeUnknownDetail &&
                error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
            {
                call?.Complete("refused");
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
