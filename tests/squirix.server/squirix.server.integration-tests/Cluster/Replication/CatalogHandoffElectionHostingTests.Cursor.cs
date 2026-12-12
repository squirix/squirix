using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Retains the first batch and both acknowledged tails across separate source and target elections.</summary>
    /// <param name="replicas">The number of voting replicas in each data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(200_000)]
    public Task CursorSurvivesBothLeaderExits(int replicas, CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: replicas, cursor: CursorSchedule.AfterPublication);

    private static partial class CursorHandoff
    {
        private const string Prefix = "a{cursor-elections}";
        private const string NativeTail = "x{cursor-elections}";
        private const string RespTail = "y{cursor-elections}";
        private const string Missing = "z{cursor-elections}";
        private const string PrefixValue = "durable-prefix";
        private const string NativeBefore = "native-before-freeze";
        private const string RespBefore = "resp-before-freeze";
        private const string NativeAfter = "native-after-move";
        private const string RespAfter = "resp-after-move";
        private static readonly HandoffBoundary Boundary = HandoffBoundary.FromKey(CursorWire.Cache, "m{cursor-elections}"u8);

        internal static async Task RunAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (ReplicaNetworkFaults Faults, CursorHosts Nodes) control,
            CursorSchedule cursor,
            CancellationToken token,
            Guid? selectedTarget = null)
        {
            var initial = hosts[0].App.Services.Require<CatalogHostState>();
            await initial.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(35), TimeProvider.System, token);
            var view = initial.Current!;
            var slot = RedisHashSlot.GetSlot(Prefix);
            var region = view.Slots!.Find(slot);
            var groups = (Source: region.GroupId.ToString("N"), Target: (selectedTarget ?? Other(view.Groups!, region.GroupId)).ToString("N"));
            var pair = cursor == CursorSchedule.AfterPublication
                ? await CreateRace.FindAsync(hosts, groups, null, token)
                : await SeparateAsync(hosts, groups, control.Faults, token);
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var prefix = await FinishPrefixAsync(metadata, pair, (slot, region, Guid.ParseExact(groups.Target, "N")), token);

            var tail = await BeginAsync(metadata, prefix.Claim, null, token);
            await CreateRace.WaitForViewsAsync(pair, tail.View.Revision, token);
            await CursorWire.WriteAsync(pair.Source, region.Epoch, (NativeTail, NativeBefore, RespTail, RespBefore), null, token);
            var barrier = await CursorWire.SendPeerAsync(metadata, tail, HandoffPeerStep.Freeze, token);
            _ = await Assert.That(barrier.Position).IsNotNull();

            if (cursor != CursorSchedule.AfterPublication)
            {
                if (cursor != CursorSchedule.RestartFrozen)
                    await VerifyBoundariesAsync(metadata, pair, (prefix, tail, barrier.Position.GetValueOrDefault()), token);
                if (cursor is CursorSchedule.RestartFrozen or CursorSchedule.RestartDecided)
                    await RestartCursorAsync((hosts, control.Nodes), metadata, pair, tail, token);
                else
                    await ReplaceBeforePublicationAsync((hosts, control.Nodes.RestartAsync), pair, metadata, tail, cursor == CursorSchedule.TargetFirst, token);
                return;
            }

            await pair.Source.App.DisposeAsync();
            var electedSource = await FindLeaderAsync(hosts, groups.Source, pair.Source.App, token);
            _ = await Assert.That(electedSource.Term).IsGreaterThan(pair.Source.Term);
            var newMetadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, pair.Source.App, token);
            await WaitForCatalogAsync(newMetadata, tail.View.Revision, token);
            VerifyCursor(newMetadata, tail);
            await control.Nodes.RestartAsync(pair.Source.Address, token);

            var separated = await SeparateAsync(hosts, groups, control.Faults, token);
            await CreateRace.WaitForViewsAsync(separated, tail.View.Revision, token);
            await VerifyBoundariesAsync(newMetadata, separated, (prefix, tail, barrier.Position.GetValueOrDefault()), token);
            var settled = await CompleteBatchAsync(newMetadata, tail.Intent.AttemptIndex, token);
            var active = settled.Slots!.Find(slot);
            _ = await Assert.That((active.GroupId, active.Epoch)).IsEqualTo((tail.Intent.Target, region.Epoch + 1));
            await VerifyTargetExitAsync(hosts, groups, (active.Epoch, region.Epoch, settled.Revision), token);
        }

        private static async Task<PrefixState> FinishPrefixAsync(
            Authority metadata,
            (Authority Source, Authority Target) pair,
            (int Slot, CatalogSlotRange Owner, Guid Target) placement,
            CancellationToken token)
        {
            await CursorWire.WriteNativeAsync(pair.Source, placement.Owner.Epoch, Prefix, PrefixValue, token);
            var cluster = metadata.App.Services.Require<CatalogHostState>().Current!.ClusterId;
            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, placement.Slot, 0, 0, placement.Owner.GroupId, placement.Target, placement.Owner.Epoch);
            var started = await metadata.Committer.CommitCatalogAsync(Command(cluster, claim), token);
            var prefix = await BeginAsync(metadata, started.Transfers[0], Boundary, token);
            var decided = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);
            var proof = decided.Transfers[0].Batch!;
            var view = await CompleteBatchAsync(metadata, proof.AttemptIndex, token);
            var claimAfterPrefix = view.Transfers[0];
            _ = await Assert.That(claimAfterPrefix.ClaimIndex).IsEqualTo(prefix.Intent.ClaimIndex);
            _ = await Assert.That(claimAfterPrefix.Cursor).IsEqualTo(Boundary);
            _ = await Assert.That(claimAfterPrefix.CursorIndex).IsGreaterThan(proof.DecisionIndex);
            _ = await Assert.That(view.Slots!.Find(placement.Slot)).IsEqualTo(placement.Owner);
            await WaitForCatalogAsync(pair.Target, view.Revision, token);
            await CursorWire.ReadPrefixAsync(pair.Target, placement.Owner.Epoch, Prefix, PrefixValue, true, token);
            return new PrefixState(claimAfterPrefix, prefix, proof);
        }

        private static async Task<CatalogCheckpoint> CompleteBatchAsync(Authority metadata, ulong attempt, CancellationToken token)
        {
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var peers = ConnectParticipants(metadata.App.Services);
            await (catalog, metadata, peers, attempt).WaitUntilValueAsync(
                static async (stage, stopping) =>
                {
                    var written = stage.catalog.Current!;
                    if (written.Transfers.IsEmpty)
                        return true;

                    var held = written.Transfers[0];
                    if (held.Batch is not { } batch || batch.AttemptIndex != stage.attempt)
                        return true;

                    try
                    {
                        _ = await new CatalogHandoffBatch(written.ClusterId, stage.metadata.Committer, written.Groups!, held, batch, stage.peers).AdvanceAsync(stopping);
                    }
                    catch (Exception error) when (IsPendingApply(error))
                    {
                        // Each participant transition is idempotent and can still be waiting for its local apply.
                    }

                    return false;
                },
                TimeSpan.FromSeconds(30),
                token);
            return catalog.Current!;
        }

        private static bool IsPendingApply(Exception error) =>
            (error is ServerCallException { StatusCode: FrameStatus.ResourceExhausted } or SquirixException { Code: SquirixErrorCode.TooManyRequests }) &&
            string.Equals(error.Message, "Server is overloaded (replica_apply_pending).", StringComparison.Ordinal);

        private static async Task<PendingBatch> BeginAsync(
            Authority metadata, CatalogTransferClaim claim, HandoffBoundary? upper, CancellationToken token)
        {
            var cluster = metadata.App.Services.Require<CatalogHostState>().Current!.ClusterId;
            var next = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, claim.Slot, claim.ClaimIndex, 0, Upper: upper, CursorIndex: claim.CursorIndex);
            var pending = await metadata.Committer.CommitCatalogAsync(Command(cluster, next), token);
            var chosen = pending.Transfers[0];
            _ = await Assert.That(chosen.Batch!.AttemptIndex).IsGreaterThan(claim.CursorIndex);
            return new PendingBatch(pending, new HandoffInterval(chosen.Slot, chosen.Source, chosen.Target, chosen.Epoch, chosen.ClaimIndex, chosen.Batch.AttemptIndex, chosen.Cursor, upper));
        }

        private static void VerifyCursor(Authority successor, PendingBatch pending)
        {
            var restored = successor.App.Services.Require<CatalogHostState>().Current!.Transfers[0];
            if (restored.Cursor != pending.Intent.Lower || restored.CursorIndex != pending.View.Transfers[0].CursorIndex ||
                restored.Batch?.AttemptIndex != pending.Intent.AttemptIndex)
                throw new InvalidOperationException("The elected coordinator lost the durable cursor or resumed another attempt.");
        }

        private static async Task<(Authority Source, Authority Target)> SeparateAsync(
            (ServerApplication App, Uri Address)[] hosts, (string Source, string Target) groups, ReplicaNetworkFaults faults, CancellationToken token)
        {
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            if (pair.Source.App != pair.Target.App)
                return pair;

            var node = pair.Target.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var cut = faults.HoldAppend(node, groups.Target, RpcOperationIdentity.New());
            cut.Isolate();
            var target = await FindLeaderAsync(hosts, groups.Target, pair.Source.App, token);
            cut.Heal();
            return (pair.Source, target);
        }

        private static async Task VerifyBoundariesAsync(
            Authority metadata,
            (Authority Source, Authority Target) pair,
            (PrefixState Prefix, PendingBatch Tail, HandoffLogPosition Freeze) transfer,
            CancellationToken token)
        {
            var (prefix, tail, freeze) = transfer;
            var exported = await CursorWire.SendPeerAsync(metadata, tail, HandoffPeerStep.Capture, token, freeze);
            var bytes = await CursorWire.SendPeerAsync(metadata, tail, HandoffPeerStep.ReadChunk, token, source: exported);
            _ = await Assert.That(exported.Chunks).IsEqualTo(1);
            _ = await CursorWire.SendPeerAsync(metadata, tail, HandoffPeerStep.StageChunk, token, freeze, bytes: bytes.Bytes);
            var sealedTarget = await CursorWire.SendPeerAsync(metadata, tail, HandoffPeerStep.SealTarget, token, source: exported);
            _ = await Assert.That(sealedTarget.Ready).IsNotNull();
            var view = metadata.App.Services.Require<CatalogHostState>();
            _ = await Assert.That(view.Current!.Transfers[0].Batch!.DecisionIndex).IsEqualTo(0UL);
            await CursorWire.VerifyFencedAsync(pair, tail.Intent.Epoch, [NativeTail, RespTail, Missing], null, token);
            _ = await Assert.That(await CursorWire.ReplayActivationAsync(metadata, pair.Target, prefix, prefix.Proof.DecisionIndex, token)).IsNull();
            await CursorWire.ReadPrefixAsync(pair.Target, tail.Intent.Epoch, Prefix, PrefixValue, true, token);

            var proof = new CatalogTransferDecision(freeze, sealedTarget.Ready.GetValueOrDefault(), sealedTarget.Digest!);
            var decide = new CatalogTransferCommand(CatalogTransferAction.Decide, tail.Intent.Slot, tail.Intent.ClaimIndex, tail.Intent.AttemptIndex, Decision: proof);

            // A future revision hint cannot authorize the old prefix, even when the next decision arrives.
            var targetView = pair.Target.App.Services.Require<CatalogHostState>();
            var delayed = CursorWire.ReplayActivationAsync(metadata, pair.Target, prefix, view.Current.Revision + 1, token);
            _ = await Assert.That(targetView.PublishedRevision.PendingTargets).IsEqualTo(1);
            var chosen = await metadata.Committer.CommitCatalogAsync(Command(tail.View.ClusterId, decide), token);
            _ = await Assert.That(await delayed).IsNull();
            _ = await Assert.That(targetView.PublishedRevision.PendingTargets).IsEqualTo(0);
            _ = await Assert.That(chosen.Transfers[0].Batch!.Decision).IsEqualTo(proof);
            await CreateRace.WaitForViewsAsync(pair, chosen.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, tail.Intent.Epoch, [NativeTail, RespTail, Missing], null, token);
            await CursorWire.ReadPrefixAsync(pair.Target, tail.Intent.Epoch, Prefix, PrefixValue, true, token);
        }

        private static async Task VerifyTargetExitAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (string Source, string Target) groups,
            (ulong New, ulong Old, ulong Revision) epoch,
            CancellationToken token)
        {
            var current = await FindLeaderAsync(hosts, groups.Target, null, token);
            await WaitForCatalogAsync(current, epoch.Revision, token);
            await CursorWire.ReadAsync(current, epoch.New, (NativeTail, NativeBefore, RespTail, RespBefore), null, token);
            await CursorWire.WriteAsync(current, epoch.New, (NativeTail, NativeAfter, RespTail, RespAfter), null, token);
            await current.App.DisposeAsync();
            var successor = await FindLeaderAsync(hosts, groups.Target, current.App, token);
            _ = await Assert.That(successor.Term).IsGreaterThan(current.Term);
            await WaitForCatalogAsync(successor, epoch.Revision, token);
            await CursorWire.ReadAsync(successor, epoch.New, (NativeTail, NativeAfter, RespTail, RespAfter), null, token);
            await CursorWire.ReadPrefixAsync(successor, epoch.New, Prefix, PrefixValue, false, token);

            var (former, _) = Array.Find(hosts, entry => entry.App != current.App && entry.App != successor.App);
            var source = await FindLeaderAsync(hosts, groups.Source, current.App, token);
            await CursorWire.VerifyRefusedAsync(source, epoch.Old, [NativeTail, RespTail, Missing], false, null, token);
            await CursorWire.VerifyRespRefusedAsync(source.App == successor.App ? former : source.App, [NativeTail, RespTail, Missing], false, default, token);
        }

        internal sealed record PendingBatch(CatalogCheckpoint View, HandoffInterval Intent);

        internal sealed record PrefixState(CatalogTransferClaim Claim, PendingBatch Pending, CatalogTransferBatch Proof);
    }

    private sealed class CursorHosts
    {
        private readonly (ClusterIdentity Identity, ClusterNode[] Nodes, ServerPeer[] Peers) _network;
        private readonly (string Manifest, string Directory) _paths;
        private readonly ((ServerApplication App, Uri Address)[] Hosts, CatalogNodeIdentity[] Voters, ReplicaNetworkFaults? Faults, bool UseResp) _settings;

        private Action<TestServiceCollection> _schedule = ManualWorker.Suppress<CatalogHandoffWorker>;
        private int? _diagnosticSlot;

        internal CursorHosts(
            (ClusterIdentity Identity, ClusterNode[] Nodes, ServerPeer[] Peers) network,
            (string Manifest, string Directory) paths,
            ((ServerApplication App, Uri Address)[] Hosts, CatalogNodeIdentity[] Voters, ReplicaNetworkFaults? Faults, bool UseResp) settings)
        {
            _network = network;
            _paths = paths;
            _settings = settings;
        }

        internal TimeProvider? Clock { get; set; }

        internal void EnableWorker(int slot, Action<TestServiceCollection> configure)
        {
            _diagnosticSlot = slot;
            _schedule = configure;
        }

        internal async Task StartAllAsync(CancellationToken token)
        {
            for (var index = 0; index < _network.Nodes.Length; index++)
                await OpenNodeAsync(index, token);
        }

        internal Task RestartAsync(Uri endpoint, CancellationToken token) =>
            OpenNodeAsync(Array.FindIndex(_network.Nodes, node => node.Uri == endpoint), token);

        internal async Task RestartWithoutGenesisAsync(CancellationToken token)
        {
            for (var index = 0; index < _settings.Hosts.Length; index++)
            {
                await _settings.Hosts[index].App.DisposeAsync();
                _settings.Hosts[index] = default;
            }

            File.Delete(_paths.Manifest);
            for (var index = 0; index < _network.Nodes.Length; index++)
                await OpenNodeAsync(index, token, true);
        }

        private async Task OpenNodeAsync(int slot, CancellationToken token, bool recovering = false)
        {
            var node = _network.Nodes[slot];
            var disk = Path.Join(_paths.Directory, node.NodeId);
            var resp = _settings.UseResp ? _settings.Voters[slot].RespAddress : null;
            var app = await VoterHost.StartDataVoterAsync(
                _network.Identity,
                (node, _network.Peers, _network.Nodes.Length),
                recovering ? null : _paths.Manifest,
                disk,
                token,
                configuration: (resp, null, Clock, _settings.Faults?.Bind(node.NodeId, _schedule) ?? _schedule, _diagnosticSlot));
            _settings.Hosts[slot] = (app, node.Uri);
        }
    }
}
