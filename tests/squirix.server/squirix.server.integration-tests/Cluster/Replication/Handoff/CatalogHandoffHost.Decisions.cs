using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static partial class CompetingDecision
    {
        private const string Key = "data" + Tag;
        private const string Tag = "{catalog-decision-race}";

        internal static RangeHandoffDriver.Peers Peers(Authority metadata)
        {
            var services = metadata.App.Services;
            return ConnectParticipants(services).RangePeers(services.Require<CatalogHostState>(), services.Require<ReplicaGroupCommitters>(), null);
        }

        internal static async Task SameDecisionAsync(RangeDecision expected, CatalogCheckpoint actual, RangeTransferIdentity id)
        {
            var proof = Proof(actual, id);
            _ = await Assert.That(proof.Change.SameAs(expected.Change)).IsTrue();
            _ = await Assert.That(proof with { Change = expected.Change }).IsEqualTo(expected);
            _ = await Assert.That(actual.Ranges!.Routes.AsSpan().Contains(id.Parent)).IsTrue();
            foreach (var other in actual.Ranges.Metadata.Decisions)
            {
                if (other.Released == 0 && other.Change.Parents[0].Id == id.Parent.Id)
                    _ = await Assert.That(other.Change.Attempt).IsEqualTo(id.Attempt);
            }
        }

        internal static async Task<RangeTransferRecord> SealAsync(
            Authority metadata,
            (Authority Source, Authority Target) pair,
            RangeTransferIdentity id,
            CancellationToken token,
            Action<RangeTransferRecord>? capture = null)
        {
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Sealed, token);
            var frozen = await RangeHandoffDriver.ReadLocalAsync(pair.Source.Committer, id.Parent.Owner, id, token);
            var seal = await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, id.Target, id, token);
            _ = await Assert.That(frozen?.Step).IsEqualTo(RangeTransferStep.Freeze);
            _ = await Assert.That(seal?.Step).IsEqualTo(RangeTransferStep.Seal);
            _ = await Assert.That(seal!.Freeze).IsEqualTo(frozen!.Position);
            _ = await Assert.That(seal.Sequence).IsEqualTo(1);
            await using var stream = await Peers(metadata).ExportAsync(frozen, token);
            var exported = await RangeTransferChunks.SendAsync(
                frozen,
                stream,
                stream.Length,
                (sequence, bytes, digest, _) =>
                {
                    capture?.Invoke(new RangeTransferRecord(id, default, RangeTransferStep.Chunk, frozen.Position, sequence, digest, bytes.ToArray()));
                    return ValueTask.CompletedTask;
                },
                token);
            _ = await Assert.That((seal.Sequence, seal.Digest)).IsEqualTo((exported.Count, exported.Digest));
            return seal;
        }

        internal static async Task VerifyAsync(bool abortFirst, DecisionFault fault, CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-competing-decisions");
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var (diskA, diskB, diskC) = (Path.Join(directory, "a"), Path.Join(directory, "b"), Path.Join(directory, "c"));
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                DecisionState expected;
                await using (var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, diskA, token, network.Bind("n1")))
                await using (var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, diskB, token, network.Bind("n2")))
                await using (var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, diskC, token, network.Bind("n3")))
                    expected = await RaceAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, abortFirst, fault, token);

                network.Heal();
                File.Delete(path);
                await using var first = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), null, diskA, token, network.Bind("n1"));
                await using var second = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), null, diskB, token, network.Bind("n2"));
                await using var third = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), null, diskC, token, network.Bind("n3"));
                await VerifyAfterRestartAsync([(first, nodes[0].Uri), (second, nodes[1].Uri), (third, nodes[2].Uri)], expected, network, token);
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
            }
        }

        private static CatalogLogCommand Command(CatalogCheckpoint view, RangeCatalogCommand command) => new(
            CatalogLogCommand.RangeVersion,
            view.ClusterId,
            0,
            0,
            CatalogOperation.Range,
            null,
            null,
            null,
            Range: command);

        private static async Task<CatalogCheckpoint> DeliverAsync(Task<ReplicaGroupCommitter> route, CatalogLogCommand command, CancellationToken token)
        {
            var next = await route.WaitAsync(token);
            return await next.CommitCatalogAsync(command, token);
        }

        private static RangeDecision Proof(CatalogCheckpoint view, RangeTransferIdentity id) => RangeHandoffProof.Find(view, id) ??
                                                                                                ThrowHelper.Throw<RangeDecision>(
                                                                                                    new InvalidDataException("Missing exact range reservation."));

        private static async Task<DecisionState> RaceAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            bool abortFirst,
            DecisionFault fault,
            CancellationToken token)
        {
            var (metadata, first, id, rival) = await ReserveContestedAsync(hosts, network, token);
            var parent = id.Parent;
            var target = id.Target;
            var pending = View(metadata);
            await (hosts, pending.Revision).WaitUntilAsync(static state => HasAppliedCatalog(state.hosts, state.Revision), token);
            var pair = await CreateRace.FindAsync(hosts, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            var seal = await SealAsync(metadata, pair, id, token);
            var commit = Command(pending, new RangeCatalogCommand(RangeCatalogAction.Commit, pending.Revision, first.Change, seal.Freeze, seal.Position, seal.Digest));
            var abort = Command(pending, new RangeCatalogCommand(RangeCatalogAction.Abort, pending.Revision, first.Change));
            var lost = abortFirst ? commit : abort;
            var winning = abortFirst ? abort : commit;
            var released = new TaskCompletionSource<ReplicaGroupCommitter>(TaskCreationOptions.RunContinuationsAsynchronously);
            var delayed = DeliverAsync(released.Task, lost, token);
            try
            {
                var next = fault == DecisionFault.Partition
                    ? await ReplaceMetadataAsync(hosts, network, metadata, pending.Revision, token)
                    : await StoppedLeader.ReplaceAsync(hosts, (metadata, pair.Source, pair.Target), fault, (pending, seal), token);
                var current = View(next);
                var challenged = await next.Committer.CommitCatalogAsync(Command(current, rival with { ExpectedRevision = current.Revision }), token);
                await SameDecisionAsync(first, challenged, id);
                var result = await next.Committer.CommitCatalogAsync(
                    winning with
                    {
                        Range = winning.Range! with { ExpectedRevision = challenged.Revision },
                    },
                    token);
                released.SetResult(next.Committer);
                var afterRace = await delayed;
                var winner = Proof(result, id);
                _ = await Assert.That(winner.Decision).IsGreaterThan(winner.Reservation);
                _ = await Assert.That(winner.Decision).IsEqualTo(result.Revision);
                _ = await Assert.That(winner.Aborted).IsEqualTo(abortFirst);
                if (abortFirst)
                    _ = await Assert.That(winner.Ready == null && winner.Barrier == null && winner.Digest == null).IsTrue();
                else
                    _ = await Assert.That((winner.Barrier, winner.Ready, winner.Digest)).IsEqualTo((seal.Freeze, seal.Position, seal.Digest));
                _ = await Assert.That(afterRace.Revision).IsGreaterThan(result.Revision);
                await SameDecisionAsync(winner, afterRace, id);
                return new DecisionState(afterRace, next.Term, lost, rival, seal);
            }
            finally
            {
                _ = released.TrySetCanceled(token);
                Task pendingDelivery = delayed;
                await pendingDelivery.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private static async Task<Authority> ReplaceMetadataAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority former,
            ulong revision,
            CancellationToken token)
        {
            var live = Array.FindAll(hosts, host => host.App != former.App);
            var left = live[0].App.Services.Require<CatalogHostState>().LocalNodeId;
            var right = live[1].App.Services.Require<CatalogHostState>().LocalNodeId;
            _ = network.Connect(left, right);
            var next = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, former.App, token);
            _ = await Assert.That(next.Term).IsGreaterThan(former.Term);
            await WaitForCatalogAsync(next, revision, token);
            return next;
        }

        private static async Task<(Authority Metadata, RangeDecision First, RangeTransferIdentity Id, RangeCatalogCommand Rival)> ReserveContestedAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await metadata.App.Services.Require<CatalogHostState>().WaitUntilAsync(static current => current.Current?.Ranges is { Revision: > 0 }, token);
            var initial = View(metadata);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(initial, "default", Key, out var route)).IsTrue();
            var parent = route.Parent;
            var target = Other(initial.Groups!, parent.Owner);
            var alternative = Array.Find([.. initial.Groups!.Placements], group => group.Plan.GroupId != parent.Owner && group.Plan.GroupId != target && group.Proof != null)!
                                   .Plan.GroupId;
            var competing = new RangeChange(
                Guid.NewGuid(),
                Guid.NewGuid(),
                RangeDecisionLedger.Configuration(initial, parent.Owner),
                RangeDecisionLedger.Configuration(initial, alternative),
                [parent],
                [parent with { Id = Guid.NewGuid(), Owner = alternative, Epoch = parent.Epoch + 1 }]);
            var rival = new RangeCatalogCommand(RangeCatalogAction.Reserve, initial.Revision, competing);
            var pair = await CreateRace.FindAsync(hosts, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
            using (var channel = CreateBinaryChannel(pair.Source.Address))
                await VerifyWriteAsync(new CacheWireClient(channel), Key, token);
            await CreateRace.VerifyAsync(pair, ("before", parent.Epoch, parent.Epoch), (true, null), KeyInRange(in parent, "before"), null, token);

            var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            var reserved = View(metadata);
            var first = Proof(reserved, id);
            _ = await Assert.That(first.Change.Successors[0].Owner).IsEqualTo(target);
            try
            {
                metadata = await ReplaceMetadataAsync(hosts, network, metadata, reserved.Revision, token);
                var challenged = await metadata.Committer.CommitCatalogAsync(Command(initial, rival), token);
                await SameDecisionAsync(first, challenged, id);
            }
            finally
            {
                network.Heal();
            }

            return (metadata, first, id, rival);
        }

        private static async Task VerifyAfterRestartAsync(
            (ServerApplication App, Uri Address)[] hosts,
            DecisionState expected,
            ReplicaNetworkFaults network,
            CancellationToken token)
        {
            var id = expected.Seal.Identity;
            var prior = Proof(expected.Checkpoint, id);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            _ = await Assert.That(metadata.Term).IsGreaterThan(expected.Term);
            await WaitForCatalogAsync(metadata, expected.Checkpoint.Revision, token);
            var repeated = await metadata.Committer.CommitCatalogAsync(expected.Losing, token);
            await SameDecisionAsync(prior, repeated, id);
            var fresh = await metadata.Committer.CommitCatalogAsync(Command(repeated, expected.Losing.Range! with { ExpectedRevision = repeated.Revision }), token);
            await SameDecisionAsync(prior, fresh, id);
            var view = await metadata.Committer.CommitCatalogAsync(Command(fresh, expected.Rival with { ExpectedRevision = fresh.Revision }), token);
            await SameDecisionAsync(prior, view, id);
            var pair = await CreateRace.FindAsync(hosts, (id.Parent.Owner.ToString("N"), id.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            var rival = RangeHandoffProof.Identity(view.ClusterId, expected.Rival.Change!);
            var wrong = await FindLeaderAsync(hosts, rival.Target.ToString("N"), null, token);
            await WaitForCatalogAsync(wrong, view.Revision, token);
            await RejectAsync(metadata, pair.Source, new RangeTransferRecord(rival, default, RangeTransferStep.Freeze, default, 0, ReplicaTargetStageDigest.Empty), token);
            await RejectAsync(
                metadata,
                wrong,
                expected.Seal with
                {
                    Identity = rival,
                    Step = RangeTransferStep.Activate,
                    Position = default,
                    Decision = new HandoffLogPosition(prior.Decision, prior.DecisionTerm),
                },
                token);
            await VerifyDefaultFenceAsync(pair, id, token);
            if (prior.Aborted)
            {
                await VerifyAbortAsync(metadata, hosts, pair, network, expected, token);
                return;
            }

            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Released, token);
            var result = View(metadata);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(result, "default", Key, out var owner)).IsTrue();
            _ = await Assert.That((owner.Parent.Owner, owner.Parent.Epoch)).IsEqualTo((id.Target, id.Parent.Epoch + 1));
            await CreateRace.WaitForViewsAsync(pair, result.Revision, token);
            var active = KeyInRange(id.Parent, "active");
            await CreateRace.VerifyAsync(pair, ("active", id.Parent.Epoch, owner.Parent.Epoch), (null, true), active, null, token);
            await VerifyValueAsync(pair.Target.Address, Key, "catalog-ready", token);
            await VerifyValueAsync(pair.Target.Address, KeyInRange(id.Parent, "before"), "source", token);
            await VerifyValueAsync(pair.Target.Address, active, "target", token);
        }

        private static CatalogCheckpoint View(Authority metadata) => metadata.App.Services.Require<CatalogHostState>().Current!;

        private sealed record DecisionState(CatalogCheckpoint Checkpoint, ulong Term, CatalogLogCommand Losing, RangeCatalogCommand Rival, RangeTransferRecord Seal);
    }
}
