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
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.ChaosTests.Support.CatalogTestHost;
using static Squirix.ChaosTests.Support.NodeIntegrationTestBase;

namespace Squirix.ChaosTests.Cluster.Replication.Handoff;

/// <summary>Coordinates elections, transfers and recovery across live catalog voters.</summary>
internal static partial class CatalogHandoffHost
{
    private static CatalogHandoffPeerClient ConnectParticipants(IServiceProvider services) => new(
        services.Require<CatalogHostState>().LocalNodeId,
        services.Require<IGroupLeaderTable>(),
        services.Require<IServerClientPool>(),
        services.Require<IRangeHandoffHandler>(),
        services.Require<TimeProvider>());

    private static Authority? FindAuthorizedLeader((ServerApplication App, Uri Address)[] hosts, string group, ServerApplication? removed)
    {
        foreach (var (app, address) in hosts)
        {
            if (app != removed && app.Services.Require<ReplicaGroupCommitters>().FindAuthorized(group) is { Tenure: { Authorized: true } tenure } elected)
                return new Authority(app, address, elected, tenure.Term);
        }

        return null;
    }

    private static async Task<Authority> FindLeaderAsync(
        (ServerApplication App, Uri Address)[] hosts,
        string group,
        ServerApplication? removed,
        CancellationToken token,
        TimeSpan? timeout = null)
    {
        using var timing = new StageTiming("leader-wait");
        Authority? found = null;
        try
        {
            await hosts.WaitUntilAsync(
                cluster =>
                {
                    found = FindAuthorizedLeader(cluster, group, removed);
                    return found != null;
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

    private static Guid Other(CatalogGroupDirectory groups, Guid source)
    {
        foreach (var placement in groups.Placements)
        {
            if (placement.Plan.GroupId != source)
                return placement.Plan.GroupId;
        }

        throw new InvalidOperationException("No destination group is ready.");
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
                catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable && string.Equals(
                                                            error.Message,
                                                            ServerOpContract.NoLeaderAuthorityDetail,
                                                            StringComparison.Ordinal))
                {
                    return false;
                }
            },
            token);
    }

    private static Task WaitForCatalogAsync(Authority leader, ulong revision, CancellationToken token) =>
        (Catalog: leader.App.Services.Require<CatalogHostState>(), Revision: revision).WaitUntilAsync(static state => state.Catalog.Current?.Revision >= state.Revision, token);

    private readonly record struct ScenarioOptions(
        bool LoseSource = false,
        bool LoseBoth = false,
        bool LargeAfter = false,
        bool LoseVolume = false,
        bool FunctionalTransfer = false)
    {
        internal bool UseFastElections(bool hasProbe) => (!hasProbe || FunctionalTransfer) && !LoseVolume && !LargeAfter;
    }

    internal sealed record Authority(ServerApplication App, Uri Address, ReplicaGroupCommitter Committer, ulong Term);

    private sealed record RecoveryTarget(Uri FormerTarget, string Group, string Key, ulong Through, LargeReplicaImage? Large);

    /// <summary>Restarts voters on their original volumes at controlled handoff boundaries.</summary>
    internal static partial class FullRestart
    {
        private const string Key = "preserved" + Tag;
        private const string Tag = "{seedless-handoff}";

        internal static async Task VerifyAsync(bool decided, CancellationToken token, bool replay = false)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-pending-handoff-restart");
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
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

        private static async Task FinishAsync((ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var id = paused.Id;
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(30));
            _ = await Assert.That(metadata.Term).IsGreaterThan(paused.Term);
            await WaitForCatalogAsync(metadata, paused.Revision, token);
            if (paused.Replay != null)
            {
                await ReplayAsync(hosts, paused, token);
                return;
            }

            var catalog = metadata.App.Services.Require<CatalogHostState>().Current!;
            await CompetingDecision.SameDecisionAsync(paused.Proof, catalog, id);
            var pair = await CreateRace.FindAsync(hosts, (id.Parent.Owner.ToString("N"), id.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, paused.Revision, token);
            _ = await Assert.That(await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, id.Target, id, token)).IsEqualTo(paused.Seal);
            await CreateRace.VerifyAsync(
                pair,
                ("seedless-before-activation", id.Parent.Epoch, id.Parent.Epoch),
                (null, null),
                KeyInRange(id.Parent, "seedless-before-activation"),
                null,
                token);
            var active = await TransferRunner.ResumeRangeAsync(hosts, null, id, paused.Revision, Key, token);
            await VerifyValueAsync(active.Address, Key, "catalog-ready", token);
            var through = await TransferRunner.CompactCommittedPrefixAsync(pair.Source, token);
            _ = await Assert.That(through).IsGreaterThan(paused.Seal.Freeze.Index);
        }

        private static async Task<Paused> OverwriteAsync((ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var id = paused.Id;
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var target = await TransferRunner.ResumeRangeAsync(hosts, null, id, paused.Revision, Key, token);
            var settled = metadata.App.Services.Require<CatalogHostState>().Current!;
            var proof = RangeHandoffProof.Find(settled, id)!;
            _ = await Assert.That(proof.Ready).IsEqualTo(paused.Seal.Position);
            _ = await Assert.That(proof.Decision).IsEqualTo(paused.Proof.Decision);
            using var channel = CreateBinaryChannel(target.Address);
            var write = CreateWrite(Key);
            write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "newer-than-activation" } };
            _ = await new CacheWireClient(channel).SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(target.Address, Key, "newer-than-activation", token);
            var through = await TransferRunner.CompactCommittedPrefixAsync(target, token);
            _ = await Assert.That(through).IsGreaterThan(paused.Seal.Position.Index);
            return paused with { Revision = settled.Revision, Replay = new ReplayState(target.Address, through) };
        }

        private static async Task<Paused> PauseAsync((ServerApplication App, Uri Address)[] hosts, bool decided, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var state = metadata.App.Services.Require<CatalogHostState>();
            await CatalogElectionDiagnostics.WaitForInitialRangesAsync(hosts, state, token);
            var initial = state.Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(initial, "default", Key, out var route)).IsTrue();
            var parent = route.Parent;
            var target = Other(initial.Groups!, parent.Owner);
            var pair = await CreateRace.FindAsync(hosts, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
            using (var channel = CreateBinaryChannel(pair.Source.Address))
                await VerifyWriteAsync(new CacheWireClient(channel), Key, token);

            var boundary = await TransferRunner.CompactCommittedPrefixAsync(pair.Source, token);
            var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Frozen, token);
            var freeze = await RangeHandoffDriver.ReadLocalAsync(pair.Source.Committer, parent.Owner, id, token);
            _ = await Assert.That(freeze?.Step).IsEqualTo(RangeTransferStep.Freeze);

            // v2 restores the frozen suffix above the last snapshot. It must not compact through the fence.
            var source = pair.Source.Committer;
            _ = await Assert.That(freeze!.Position.Index).IsGreaterThan(boundary);
            var frozenPrefix = await source.Applier.WaitForStablePrefixAsync(token, freeze.Position.Index);
            _ = await Assert.That(frozenPrefix.ForkReplay().Pins(freeze.Position.Index)).IsTrue();
            _ = await source.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(1, 1, 1), pair.Source.App.Services.Require<IJournalCoordinator>(), token);
            _ = await Assert.That(source.Registry.TryGetLog(source.GroupId, out var log)).IsTrue();
            _ = await Assert.That((await log!.GetRetentionAsync(token)).SnapshotIndex).IsEqualTo(boundary);
            RangeTransferRecord? chunk = null;
            var seal = await CompetingDecision.SealAsync(metadata, pair, id, token, record => chunk = record);
            var sealedChunk = await Assert.That(chunk).IsNotNull();
            if (decided)
                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Decided, token);

            var paused = state.Current!;
            await (Hosts: hosts, paused.Revision).WaitUntilAsync(static current => HasAppliedCatalog(current.Hosts, current.Revision), token);
            var proof = RangeHandoffProof.Find(paused, id)!;
            _ = await Assert.That(proof.Decision != 0).IsEqualTo(decided);
            _ = await Assert.That(proof.Aborted).IsFalse();
            return new Paused(id, proof, seal, sealedChunk, paused.Revision, metadata.Term);
        }

        private static async Task ReplayAsync((ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var replay = paused.Replay!;
            var id = paused.Id;
            var group = id.Target.ToString("N");
            var (prior, _) = Array.Find(hosts, h => h.Address == replay.Endpoint);
            var registry = prior.Services.Require<ReplicaGroupRegistry>();
            var appliers = prior.Services.Require<ReplicaGroupAppliers>();
            var restoredPrefix = await appliers.WaitForRestoredPrefixAsync(registry, group, replay.Through, token);
            _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
            var snapshot = (await log!.GetRetentionAsync(token)).SnapshotIndex;
            _ = await Assert.That(snapshot).IsGreaterThanOrEqualTo(replay.Through);

            // The snapshot belongs to this replica even if another voter now leads the group.
            var installed = restoredPrefix.ForkReplay().Latest(id.Attempt);
            _ = await Assert.That(installed?.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(installed!.Decision).IsEqualTo(new HandoffLogPosition(paused.Proof.Decision, paused.Proof.DecisionTerm));
            _ = await Assert.That(installed.Seal).IsEqualTo(paused.Seal.Position);
            var restored = prior.Services.Require<OwnerCache>().Value;
            var local = await restored.GetEntryAsync(new CacheKey("default", Key), token);
            _ = await Assert.That(StoredValueProbe.Text(local?.Value)).IsEqualTo("newer-than-activation");
            var current = await FindLeaderAsync(hosts, group, null, token);
            await WaitForCatalogAsync(current, paused.Revision, token);
            var catalog = current.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(catalog, "default", Key, out var route)).IsTrue();
            _ = await Assert.That(route.Parent.Owner).IsEqualTo(id.Target);
            var activation = new RangeTransferRecord(
                id,
                default,
                RangeTransferStep.Activate,
                paused.Seal.Freeze,
                paused.Seal.Sequence,
                paused.Seal.Digest,
                Seal: paused.Seal.Position,
                Decision: installed.Decision);
            foreach (var stale in new[] { activation, paused.Chunk })
            {
                var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                    current.Committer.CommitRangeTransferAsync(stale, token, current.Term),
                    TimeSpan.FromSeconds(30),
                    TimeProvider.System,
                    token);
                _ = await Assert.That(refusal.Message).IsEqualTo(ServerOpContract.SlotTransferInProgressDetail);
            }

            await VerifyValueAsync(current.Address, Key, "newer-than-activation", token);
            var after = await restored.GetEntryAsync(new CacheKey("default", Key), token);
            _ = await Assert.That(StoredValueProbe.Text(after?.Value)).IsEqualTo("newer-than-activation");
        }

        private static async Task ReportVotersAsync((ServerApplication App, Uri Address)[] hosts, string group, CancellationToken token)
        {
            using var diagnostic = new TimedCancellation(TimeSpan.FromSeconds(1), TimeProvider.System, token);
            foreach (var (app, address) in hosts)
            {
                try
                {
                    TestContext.GetRequiredCurrent().Output.WriteLine(
                        app.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var log)
                            ? $"Voter {address} {await log.GetStatusAsync(diagnostic.Token)}"
                            : $"Voter {address} has no log for {group}.");
                }
                catch (Exception error) when (error is OperationCanceledException or InvalidOperationException or IOException)
                {
                    TestContext.GetRequiredCurrent().Output.WriteLine($"Voter {address} status unavailable for {group}: {error}");
                }
            }
        }

        private sealed record Paused(
            RangeTransferIdentity Id,
            RangeDecision Proof,
            RangeTransferRecord Seal,
            RangeTransferRecord Chunk,
            ulong Revision,
            ulong Term,
            ReplayState? Replay = null);

        private sealed record ReplayState(Uri Endpoint, ulong Through);
    }

    private static class CreateRace
    {
        private const string CacheName = "default";

        internal static async Task<(Authority Source, Authority Target)> FindAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (string Source, string Target) groups,
            ServerApplication? removed,
            CancellationToken token)
        {
            var leaders = await Task.WhenAll(FindLeaderAsync(hosts, groups.Source, removed, token), FindLeaderAsync(hosts, groups.Target, removed, token));
            return (leaders[0], leaders[1]);
        }

        internal static async Task VerifyActivatedAsync(
            (Authority Source, Authority Target) pair,
            (ulong SourceEpoch, ulong TargetEpoch, ulong Revision) route,
            (string Prior, RangeRoute Range) keys,
            CancellationToken token)
        {
            await WaitForViewsAsync(pair, route.Revision, token);
            await VerifyAsync(pair, ("active", route.SourceEpoch, route.TargetEpoch), (null, true), in keys.Range, token);
            using var channel = CreateBinaryChannel(pair.Target.Address);
            var reader = new CacheWireClient(channel);
            var read = await reader.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = keys.Prior }, cancellationToken: token);
            _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
            await VerifyStoredAsync(reader, keys.Range, token);
        }

        internal static Task VerifyAsync(
            (Authority Source, Authority Target) pair,
            (string Phase, ulong SourceEpoch, ulong TargetEpoch) route,
            (bool? Source, bool? Target) expected,
            in RangeRoute range,
            CancellationToken token) => VerifyAsync(pair, route, expected, KeyInRange(in range, route.Phase), null, token);

        internal static async Task VerifyAsync(
            (Authority Source, Authority Target) pair,
            (string Phase, ulong SourceEpoch, ulong TargetEpoch) route,
            (bool? Source, bool? Target) expected,
            string key,
            ClientHistory? history,
            CancellationToken token)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = AddAsync(pair.Source, (key, route.SourceEpoch, "source"), gate.Task, history, token);
            var target = AddAsync(pair.Target, (key, route.TargetEpoch, "target"), gate.Task, history, token);
            gate.SetResult();
            var outcomes = await Task.WhenAll(source, target);
            _ = await Assert.That((outcomes[0], outcomes[1])).IsEqualTo(expected).Because(route.Phase);
            var result =
                $"Create race {route.Phase}: source {pair.Source.Term}/{route.SourceEpoch}={outcomes[0]?.ToString() ?? "refused"}, target {pair.Target.Term}/{route.TargetEpoch}={outcomes[1]?.ToString() ?? "refused"}";
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(result.AsMemory(), token);
        }

        internal static async Task VerifyDuringExitAsync(
            (Authority Source, Authority Target) pair,
            (Authority Stopped, (ServerApplication App, Uri Address)[] Hosts, bool Both) exit,
            (ulong Epoch, RangeRoute Range) route,
            CancellationToken token)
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
                    VerifyAsync((source, target), ("electing", route.Epoch, route.Epoch), (null, null), in route.Range, token),
                    exit.Both ? RespRace.VerifyElectionAsync(left!, right!, in route.Range, token) : Task.CompletedTask);
            }
            finally
            {
                await stopped;
            }
        }

        internal static Task WaitForViewsAsync((Authority Source, Authority Target) pair, ulong revision, CancellationToken token) => Task.WhenAll(
            WaitForCatalogAsync(pair.Source, revision, token),
            WaitForCatalogAsync(pair.Target, revision, token));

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
            catch (ServerCallException error) when (PublicBinaryChannel.IsExplicitRefusal(error))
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

        private static async Task VerifyStoredAsync(CacheWireClient client, RangeRoute range, CancellationToken token)
        {
            foreach (var (phase, value) in new (string Phase, string? Value)[]
                     {
                         ("before", "source"),
                         ("frozen-before", null),
                         ("electing", null),
                         ("frozen-after", null),
                         ("active", "target"),
                     })
            {
                var read = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = KeyInRange(in range, phase) }, cancellationToken: token);
                _ = await Assert.That((read.Found, read.Value?.StringValue)).IsEqualTo((value != null, value)).Because(phase);
            }
        }
    }

    private static class LargeStage
    {
        internal static async Task<RangeTransferRecord> CommitFirstChunkAsync(Authority metadata, RangeTransferIdentity id, CancellationToken token)
        {
            var peers = CompetingDecision.Peers(metadata);
            var frozen = await peers.ReadAsync(id.Parent.Owner, id, token);
            _ = await Assert.That(frozen?.Step).IsEqualTo(RangeTransferStep.Freeze);
            await using var stream = await peers.ExportAsync(frozen!, token);
            var bytes = new byte[HandoffFields.ImageChunkBytes];
            _ = await Assert.That(stream.Length).IsGreaterThan(long.CreateChecked(bytes.Length));
            await stream.ReadExactlyAsync(bytes, token);
            var digest = ReplicaTargetStageDigest.Hash(bytes);
            var proposed = new RangeTransferRecord(id, default, RangeTransferStep.Chunk, frozen!.Position, 0, digest, bytes);
            _ = await peers.AppendAsync(proposed, false, token);
            var staged = await peers.ReadAsync(id.Target, id, token);
            _ = await Assert.That(staged?.Step).IsEqualTo(RangeTransferStep.Chunk);
            _ = await Assert.That(staged!.Sequence).IsEqualTo(1);
            _ = await Assert.That(staged.Digest).IsEqualTo(ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, digest));
            _ = await Assert.That(staged.Freeze).IsEqualTo(frozen.Position);
            _ = await Assert.That(staged.Seal).IsNull();
            return staged;
        }

        internal static async Task<RecoveryTarget> PrepareRecoveryAsync(
            (ServerApplication App, Uri Address)[] hosts,
            Authority serving,
            (Authority Former, string Key, RangeRoute Range) fixture,
            bool loadAfter,
            LargeReplicaImage? staged,
            CancellationToken token)
        {
            var group = serving.Committer.GroupId;
            if (loadAfter)
            {
                var live = Array.FindAll(hosts, host => host.App != fixture.Former.App);
                var revision = serving.App.Services.Require<CatalogHostState>().Current!.Revision;
                staged = await WriteAsync(live, group, fixture.Range, revision, token);
                serving = await FindLeaderAsync(live, group, null, token);
            }
            else if (staged != null)
            {
                await staged.VerifyAsync(serving.App, group, token);
            }

            var through = await TransferRunner.CompactCommittedPrefixAsync(serving, token);
            return new RecoveryTarget(fixture.Former.Address, group, fixture.Key, through, staged);
        }

        internal static async Task VerifyPrefixAsync(Authority metadata, RangeTransferRecord expected, CancellationToken token)
        {
            var peers = CompetingDecision.Peers(metadata);
            var id = expected.Identity;
            RangeTransferRecord? prefix = null;
            await peers.WaitUntilValueAsync(
                async (client, stopping) =>
                {
                    prefix = await client.ReadAsync(id.Target, id, stopping);
                    return prefix != null;
                },
                token);
            _ = await Assert.That((prefix!.Step, prefix.Sequence, prefix.Digest, prefix.Freeze, prefix.Position, prefix.Seal))
                            .IsEqualTo((expected.Step, expected.Sequence, expected.Digest, expected.Freeze, expected.Position, expected.Seal));
        }

        internal static async Task<LargeReplicaImage> WriteAsync(
            (ServerApplication App, Uri Address)[] hosts,
            string group,
            RangeRoute range,
            ulong revision,
            CancellationToken token)
        {
            var leader = await ReadyLeaderAsync(token);
            var channel = CreateBinaryChannel(leader.Address);
            try
            {
                var image = await LargeReplicaImage.StoreAsync(AddAsync, "handoff", token, range);
                leader = await ReadyLeaderAsync(token);
                _ = await Assert.That(leader.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
                return await image.CaptureOutcomeAsync(leader.Committer.Applier, (await log!.GetStatusAsync(token)).CommitIndex, token);
            }
            finally
            {
                channel.Dispose();
            }

            async Task<Authority> ReadyLeaderAsync(CancellationToken stopping)
            {
                var current = await FindLeaderAsync(hosts, group, null, stopping);
                await WaitForCatalogAsync(current, revision, stopping);
                var state = current.App.Services.Require<CatalogHostState>().Current!;
                _ = await Assert.That(NativeRangeAuthority.TryResolve(state, "large-snapshot", KeyInRange(in range, "large"), out var route)).IsTrue();
                _ = await Assert.That(route.Parent).IsEqualTo(range);
                _ = await Assert.That(route.Placement.StorageId).IsEqualTo(group);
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
    }

    private static class LateReplies
    {
        internal static async Task VerifyAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority metadata,
            (RangeTransferIdentity Id, ulong Epoch, string Key, RangeRoute Range) state,
            CatalogCheckpoint transfer,
            CancellationToken token)
        {
            var claim = state.Id;
            var groups = (Source: claim.Parent.Owner.ToString("N"), Target: claim.Target.ToString("N"));
            var before = await TransferRunner.AlignLeadersAsync(hosts, groups, network, token);
            _ = await Assert.That(before.Source.Address).IsEqualTo(before.Target.Address);
            await CreateRace.WaitForViewsAsync(before, transfer.Revision, token);
            await using var stale = await FreshReads.OpenAsync(before.Source, state.Epoch, state.Range, token);
            await stale.VerifyRefusalAsync(token);
            var probes = Array.ConvertAll(
                [state.Key, KeyInRange(in state.Range, "absent")],
                key => (Key: key, Hint: CursorWire.DirectHint(before.Source, "default", key, state.Epoch)));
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
            await CreateRace.VerifyAsync(replaced, ("during-peer-delay", state.Epoch, state.Epoch), (null, null), in state.Range, token);

            await CursorHandoff.AdvanceToAsync(metadata, claim, CursorHandoff.CursorCut.Released, token);
            var active = metadata.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(active, "default", state.Key, out var resolved)).IsTrue();
            var owner = resolved.Parent;
            _ = await Assert.That((owner.Owner, owner.Epoch)).IsEqualTo((claim.Target, state.Epoch + 1));
            await CreateRace.VerifyActivatedAsync(replaced, (state.Epoch, owner.Epoch, active.Revision), (state.Key, state.Range), token);
            await OverwriteAsync(replaced.Target, state.Key, token);

            await using var current = await FreshReads.OpenAsync(replaced.Target, owner.Epoch, state.Range, token);
            await current.VerifyValuesAsync(false, token);
            await FreshReads.ChangeAsync(replaced.Target, owner.Epoch, state.Range, token);
            var acknowledged = Stopwatch.GetTimestamp();
            var reads = FreshReads.AfterAckAsync(stale, current, acknowledged, token);
            var fresh = Task.WhenAll(Array.ConvertAll(probes, probe => DynamicMinorityNativeProbe.VerifyAsync(before.Source.Address, probe.Hint, "default", probe.Key, token)));
            var confirmation = before.Source.Committer.ConfirmReadAsync(token);
            held.Release();
            await held.WaitForDeliveryAsync(token);
            await Task.WhenAll(fresh, reads);
            await FreshReads.VerifyRetiredAsync(held.Confirmations, confirmation, token);
            await CreateRace.VerifyAsync(before, ("after-peer-delay", state.Epoch, owner.Epoch), (null, null), in state.Range, token);
            await VerifyValueAsync(replaced.Target.Address, KeyInRange(in state.Range, "active"), "target", token);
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

        private static bool NoCatalogAuthority((ServerApplication App, Uri Address)[] hosts)
        {
            foreach (var (app, _) in hosts)
            {
                if (app.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) != null)
                    return false;
            }

            return true;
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
            await (Hosts: hosts, frozen.Revision).WaitUntilAsync(static state => HasAppliedCatalog(state.Hosts, state.Revision), token);
            network.Isolate();
            await hosts.WaitUntilAsync(static current => NoCatalogAuthority(current), token);
            await original.App.DisposeAsync();
            var elected = await FindLeaderAsync(hosts, group, original.App, token);
            _ = await Assert.That(elected.Term).IsGreaterThan(original.Term);
            await VerifyStationaryAsync(elected.Address, stationaryKey, token);
            var frozenPair = await CreateRace.FindAsync(hosts, movers, original.App, token);
            await CreateRace.WaitForViewsAsync(frozenPair, frozen.Revision, token);
            await CreateRace.VerifyAsync(frozenPair, ("metadata-outage", owner.Epoch, owner.Epoch), (null, null), KeyInRange(in owner, "metadata-outage"), null, token);
            var stalled = elected.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(RangeHandoffProof.Find(stalled, id)?.Decision).IsEqualTo(0UL);

            network.Heal();
            var receiver = await TransferRunner.ResumeRangeAsync(hosts, original.App, id, frozen.Revision, key, token);
            await VerifyValueAsync(receiver.Address, key, "catalog-ready", token);
            await VerifyValueAsync(elected.Address, stationaryKey, "without-metadata", token);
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

        private static async Task VerifyWriteAtAsync(Uri address, string key, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(address);
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);
        }
    }

    private static class TransferRunner
    {
        internal static async Task<(Authority Source, Authority Target)> AlignLeadersAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (string Source, string Target) groups,
            ReplicaNetworkFaults network,
            CancellationToken token)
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
                await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                    $"Prepared common authority at {current.Target.Address} in target term {current.Target.Term}.".AsMemory(),
                    token);
                return current;
            }
            finally
            {
                network.RestoreCandidates();
            }
        }

        internal static async Task<ulong> CompactCommittedPrefixAsync(Authority authority, CancellationToken token)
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

        internal static ClusterNode[] CreateNodes(int replicas)
        {
            var nodes = new ClusterNode[replicas];
            for (var i = 0; i < nodes.Length; i++)
                nodes[i] = new ClusterNode($"n{i + 1}", GetNextHttpUri());
            return nodes;
        }

        internal static CatalogNodeIdentity[] CreateVoters(ServerPeer[] peers, int replicas)
        {
            var voters = new CatalogNodeIdentity[replicas];
            for (var i = 0; i < voters.Length; i++)
                voters[i] = Voter(peers[i], i + 1);
            return voters;
        }

        internal static async Task<Authority> ResumeRangeAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ServerApplication? stopped,
            RangeTransferIdentity id,
            ulong revision,
            string key,
            CancellationToken token)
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

        internal static async Task RunHandoffAsync(
            ScenarioOptions scenario,
            CancellationToken token,
            ReplicaNetworkFaults? network = null,
            int replicas = 3,
            CursorSchedule cursor = CursorSchedule.None,
            (RestartPoint Point, (int Prefix, ConcurrentQueue<string> Ballots)? Apply) interruption = default,
            Func<(ServerApplication App, Uri Address)[], CursorHosts, CancellationToken, Task>? probe = null)
        {
            var (restart, apply) = interruption;
            var nodes = CreateNodes(replicas);
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = scenario.LoseVolume ? TempDirectory.CreateShortPath() : new TempDirectory("catalog-handoff-election");
            var voters = CreateVoters(peers, replicas);
            var manifest = CreateManifest(voters, replicas);
            var hosts = new (ServerApplication App, Uri Address)[replicas];
            var path = Path.Join(directory, "genesis.json");
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var cursorHandoff = cursor != CursorSchedule.None;
                var setup = network ?? (scenario.LoseBoth || cursorHandoff ? new ReplicaNetworkFaults() : null);
                var control = new CursorHosts(
                    (owned, nodes, peers),
                    (path, directory),
                    (hosts, voters, setup, probe != null || cursorHandoff || scenario.LoseBoth || restart == RestartPoint.SealingLeader))
                {
                    UseFastElections = restart == RestartPoint.None && apply == null && scenario.UseFastElections(probe != null),
                };
                var handoff = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (restart == RestartPoint.SealingLeader || apply != null)
                    FullRestart.DelayWorkers(control, handoff.Task, apply?.Ballots);
                await control.StartAllAsync(token);
                using var timing = new StageTiming("scenario");
                if (probe != null)
                {
                    await probe(hosts, control, token);
                    return;
                }

                if (restart != RestartPoint.None || cursorHandoff || apply != null)
                {
                    await (restart switch
                    {
                        RestartPoint.SealingLeader => FullRestart.LoseSealingLeaderAsync(hosts, setup!, (directory, nodes, handoff), token),
                        RestartPoint.Activated or RestartPoint.Published => FullRestart.RangeRestart.ActivatedAsync(hosts, control, restart, token),
                        RestartPoint.None when apply is { } stage => FullRestart.InterruptVoterAsync(hosts, control, handoff, stage.Prefix, token),
                        RestartPoint.None => CursorHandoff.RunAsync(hosts, (setup!, control), cursor, token),
                        _ => throw new ArgumentOutOfRangeException(nameof(interruption)),
                    });
                    return;
                }

                var rebuild = await ExerciseAsync(
                    hosts,
                    (scenario.LoseSource, scenario.LoseBoth, scenario.LargeAfter,
                        scenario.LoseVolume ? address => HandoffVolume.LoseVolumeAsync(directory, nodes, address, token) : null),
                    (LateReplies: network, Setup: setup),
                    token);
                if (rebuild is { } target)
                    await CheckFreshTargetAsync(target, owned, (nodes, peers, replicas), path, directory, token);
            }
            finally
            {
                await DisposeHostsAsync(hosts, nodes, manifest);
            }
        }

        internal static async Task StopHostsAsync((ServerApplication App, Uri Address)[] hosts)
        {
            var stops = new Task[hosts.Length];
            for (var index = 0; index < hosts.Length; index++)
                stops[index] = StopAsync(index);
            await Task.WhenAll(stops);
            return;

            async Task StopAsync(int index)
            {
                var app = hosts[index].App;
                if (app != null)
                {
                    await app.DisposeAsync();
                    hosts[index] = default;
                }
            }
        }

        internal static async Task WaitForSurvivingPrefixesAsync(
            (ServerApplication App, Uri Address)[] hosts,
            Authority stopped,
            (string Source, string Target) groups,
            CancellationToken token)
        {
            foreach (var (app, _) in hosts)
            {
                if (app == stopped.App)
                    continue;

                await Task.WhenAll(
                    CatalogPrefixBarrier.WaitForSharedPrefixAsync(stopped.App.Services, app.Services, groups.Source, token),
                    CatalogPrefixBarrier.WaitForSharedPrefixAsync(stopped.App.Services, app.Services, groups.Target, token));
            }

            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"Stopping the verified common hosted authority at {stopped.Address}.".AsMemory(), token);
        }

        private static async Task CheckFreshTargetAsync(
            RecoveryTarget target,
            ClusterIdentity identity,
            (ClusterNode[] Nodes, ServerPeer[] Peers, int Replicas) cluster,
            string path,
            TempDirectory directory,
            CancellationToken token)
        {
            var former = Array.Find(cluster.Nodes, node => node.Uri == target.FormerTarget);
            var voter = (former, cluster.Peers, cluster.Replicas);
            await using var blank = await VoterHost.StartDataVoterAsync(identity, voter, path, Path.Join(directory, "fresh-target"), token);
            await VerifyRebuiltTargetAsync(blank, target, token);
        }

        private static GenesisManifest CreateManifest(CatalogNodeIdentity[] voters, int replicas) => RangeHostingManifest.Create(
            Guid.NewGuid(),
            [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)],
            replicas,
            [.. voters.AsSpan(GenesisManifest.MetadataVoters)]);

        private static async Task DisposeHostsAsync((ServerApplication App, Uri Address)[] hosts, ClusterNode[] nodes, GenesisManifest manifest)
        {
            using var timing = new StageTiming("cleanup");
            await StopHostsAsync(hosts);
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Members);
        }

        private static async Task<RecoveryTarget?> ExerciseAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (bool LoseSource, bool LoseBoth, bool LargeAfter, Func<Uri, Task>? LoseVolume) loss,
            (ReplicaNetworkFaults? LateReplies, ReplicaNetworkFaults? Setup) network,
            CancellationToken token)
        {
            const string key = "survives-handoff-election";
            var initial = hosts[0].App.Services.Require<CatalogHostState>();
            await CatalogElectionDiagnostics.WaitForInitialRangesAsync(hosts, initial, token);
            var view = initial.Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(view, "default", key, out var route)).IsTrue();
            var original = route.Parent;
            var target = Other(view.Groups!, original.Owner);
            var groups = (Source: original.Owner.ToString("N"), Target: target.ToString("N"));
            var staged = loss.LoseVolume != null ? await LargeStage.WriteAsync(hosts, groups.Source, original, view.Revision, token) : null;
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            using (var channel = CreateBinaryChannel(metadata.Address))
                await VerifyWriteAsync(new CacheWireClient(channel), key, token);

            var before = await CreateRace.FindAsync(hosts, groups, null, token);
            var race = loss.LoseBoth && network.LateReplies == null ? RespRace.VerifyAsync(hosts, before, null, RespRace.Before, original, token) : Task.FromResult(string.Empty);
            await Task.WhenAll(
                CreateRace.VerifyAsync(before, ("before", original.Epoch, original.Epoch), (true, null), in original, token),
                race,
                network.LateReplies != null ? FreshReads.SeedAsync(before.Source, original.Epoch, in original, token) : Task.CompletedTask);

            var beforeDecision = loss.LoseSource || loss.LoseVolume != null;
            var (id, pendingPrefix) = await FreezeForElectionAsync(metadata, before.Source, original, target, beforeDecision, staged != null, token);
            var transfer = metadata.App.Services.Require<CatalogHostState>().Current!;

            var outage = (transfer.Revision, original.Epoch, Range: original);
            if (network.LateReplies != null)
            {
                await LateReplies.VerifyAsync(hosts, network.LateReplies, metadata, (id, original.Epoch, key, original), transfer, token);
                return null;
            }

            var stopped = await ObserveElectionAsync(hosts, groups, (loss.LoseSource, loss.LoseBoth, network.Setup), outage, token);
            if (loss.LoseVolume != null)
                await loss.LoseVolume(stopped.Address);
            var survivingMetadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, stopped.App, token);
            await WaitForCatalogAsync(survivingMetadata, transfer.Revision, token);

            if (pendingPrefix != null)
                await LargeStage.VerifyPrefixAsync(survivingMetadata, pendingPrefix, token);
            await CursorHandoff.AdvanceToAsync(survivingMetadata, id, CursorHandoff.CursorCut.Released, token);
            var finished = survivingMetadata.App.Services.Require<CatalogHostState>().Current!;
            var active = await VerifyActiveRouteAsync(finished, key, target, original.Epoch);
            var activePair = await CreateRace.FindAsync(hosts, groups, stopped.App, token);
            await CreateRace.VerifyActivatedAsync(activePair, (original.Epoch, active.Epoch, finished.Revision), (key, original), token);
            if (loss.LoseBoth)
                _ = await RespRace.VerifyAsync(hosts, activePair, stopped.App, RespRace.Active, original, token, await race);

            if (staged != null)
            {
                var index = await PublicationIndexAsync(activePair.Target, target, id, token);
                staged = staged.Transferred(in active, index);
            }

            return loss.LoseSource || loss.LoseBoth
                ? null
                : await LargeStage.PrepareRecoveryAsync(hosts, activePair.Target, (stopped, key, active), loss.LargeAfter, staged, token);
        }

        private static async Task<(RangeTransferIdentity Id, RangeTransferRecord? Prefix)> FreezeForElectionAsync(
            Authority metadata,
            Authority leader,
            RangeRoute original,
            Guid target,
            bool beforeDecision,
            bool staged,
            CancellationToken token)
        {
            var boundary = beforeDecision ? await CompactCommittedPrefixAsync(leader, token) : 0;
            var id = await CursorHandoff.ReserveRangeAsync(metadata, original, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Frozen, token);
            if (beforeDecision)
            {
                var source = leader.Committer;
                var freeze = await RangeHandoffDriver.ReadLocalAsync(source, original.Owner, id, token);
                _ = await Assert.That(freeze!.Position.Index).IsGreaterThan(boundary);
                var frozenPrefix = await source.Applier.WaitForStablePrefixAsync(token, freeze.Position.Index);
                _ = await Assert.That(frozenPrefix.ForkReplay().Pins(freeze.Position.Index)).IsTrue();
                _ = await source.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(1, 1, 1), leader.App.Services.Require<IJournalCoordinator>(), token);
                _ = await Assert.That(source.Registry.TryGetLog(source.GroupId, out var log)).IsTrue();
                _ = await Assert.That((await log!.GetRetentionAsync(token)).SnapshotIndex).IsEqualTo(boundary);
            }

            var pendingPrefix = staged ? await LargeStage.CommitFirstChunkAsync(metadata, id, token) : null;
            if (!beforeDecision)
                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Decided, token);
            return (id, pendingPrefix);
        }

        private static async Task<Authority> ObserveElectionAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (string Source, string Target) groups,
            (bool LoseSource, bool LoseBoth, ReplicaNetworkFaults? Setup) loss,
            (ulong Revision, ulong Epoch, RangeRoute Range) outage,
            CancellationToken token)
        {
            using var timing = new StageTiming("failover");
            var preparing = loss.LoseBoth ? await AlignLeadersAsync(hosts, groups, loss.Setup!, token) : await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(preparing, outage.Revision, token);
            await CreateRace.VerifyAsync(preparing, ("frozen-before", outage.Epoch, outage.Epoch), (null, null), in outage.Range, token);
            var stopped = loss.LoseSource ? preparing.Source : preparing.Target;
            if (loss.LoseBoth)
            {
                _ = await RespRace.VerifyAsync(hosts, preparing, null, RespRace.FrozenBefore, outage.Range, token);
                await WaitForSurvivingPrefixesAsync(hosts, stopped, groups, token);
            }

            await CreateRace.VerifyDuringExitAsync(preparing, (stopped, hosts, loss.LoseBoth), (outage.Epoch, outage.Range), token);
            var elected = await CreateRace.FindAsync(hosts, groups, stopped.App, token);
            var changed = loss.LoseSource ? elected.Source : elected.Target;
            _ = await Assert.That(changed.Term).IsGreaterThan(stopped.Term);
            if (loss.LoseBoth)
                _ = await Assert.That(elected.Source.Term).IsGreaterThan(preparing.Source.Term);

            await CreateRace.WaitForViewsAsync(elected, outage.Revision, token);
            await CreateRace.VerifyAsync(elected, ("frozen-after", outage.Epoch, outage.Epoch), (null, null), in outage.Range, token);
            if (loss.LoseBoth)
                _ = await RespRace.VerifyAsync(hosts, elected, stopped.App, RespRace.FrozenAfter, outage.Range, token);

            return stopped;
        }

        private static async Task<ulong> PublicationIndexAsync(Authority leader, Guid target, RangeTransferIdentity id, CancellationToken token)
        {
            var publication = await RangeHandoffDriver.ReadLocalAsync(leader.Committer, target, id, token);
            _ = await Assert.That(publication!.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(publication.Sequence).IsGreaterThan(1);
            return publication.Position.Index;
        }

        private static async Task<RangeRoute> VerifyActiveRouteAsync(CatalogCheckpoint finished, string key, Guid target, ulong epoch)
        {
            _ = await Assert.That(NativeRangeAuthority.TryResolve(finished, "default", key, out var result)).IsTrue();
            var active = result.Parent;
            _ = await Assert.That(active.Owner).IsEqualTo(target);
            _ = await Assert.That(active.Epoch).IsGreaterThan(epoch);
            return active;
        }

        private static async Task VerifyRebuiltTargetAsync(ServerApplication blank, RecoveryTarget target, CancellationToken token)
        {
            var registry = blank.Services.Require<ReplicaGroupRegistry>();
            var local = blank.Services.Require<OwnerCache>().Value;
            try
            {
                await (Registry: registry, Target: target, Local: local).WaitUntilValueAsync(
                    static async (state, stopping) => state.Registry.TryGetLog(state.Target.Group, out var log) &&
                                                      (await log.GetRetentionAsync(stopping)).SnapshotIndex >= state.Target.Through &&
                                                      (await log.GetStatusAsync(stopping)).MemberState == GroupMemberState.Complete && string.Equals(
                                                          StoredValueProbe.Text((await state.Local.GetEntryAsync(new CacheKey("default", state.Target.Key), stopping))?.Value),
                                                          "catalog-ready",
                                                          StringComparison.Ordinal),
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
    }

    private static class WindowRefusal
    {
        internal static async Task VerifyAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(15), TimeProvider.System, token);
            var current = catalog.Current!;
            await (Hosts: hosts, current.Revision).WaitUntilAsync(static state => HasAppliedCatalog(state.Hosts, state.Revision), token);
            var range = current.Ranges!.Routes[0];
            var key = KeyInRange(in range, "window");
            var group = range.Owner.ToString("N");
            var leader = await FindLeaderAsync(hosts, group, null, token);
            _ = await Assert.That(leader.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
            var follower = hosts[0].App == leader.App ? hosts[1].Address : hosts[0].Address;
            foreach (var address in new[] { leader.Address, follower })
            {
                using var channel = CreateBinaryChannel(address);
                var client = new CacheWireClient(channel);
                var request = CreateWrite(key);
                request.OperationId = Guid.CreateVersion7(leader.Committer.Clock.GetUtcNow().AddMinutes(-5)).ToString("N");
                var pending = client.SetEntryAsync(request, cancellationToken: token);
                var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterNativeRedirect.WindowRefused));
                _ = await Assert.That(log!.Idempotency.Lookup(request.CacheName, request.OperationId, [], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
                var read = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = request.CacheName, Key = key }, cancellationToken: token);
                _ = await Assert.That(read.Found).IsFalse();
            }

            using var writer = CreateBinaryChannel(leader.Address);
            _ = await new CacheWireClient(writer).SetEntryAsync(CreateWrite(key), cancellationToken: token);
            await VerifyValueAsync(leader.Address, key, "catalog-ready", token);
        }
    }

    private sealed class StageTiming : IDisposable
    {
        private readonly string _stage;
        private readonly long _start = Stopwatch.GetTimestamp();

        internal StageTiming(string stage)
        {
            _stage = stage;
        }

        public void Dispose()
        {
            var elapsed = Stopwatch.GetElapsedTime(_start);
            if (!string.Equals(_stage, "leader-wait", StringComparison.Ordinal) || elapsed.TotalMilliseconds >= 50)
                TestContext.GetRequiredCurrent().Output.WriteLine($"handoff stage={_stage} ms={elapsed.Ticks / TimeSpan.TicksPerMillisecond}");
        }
    }
}
