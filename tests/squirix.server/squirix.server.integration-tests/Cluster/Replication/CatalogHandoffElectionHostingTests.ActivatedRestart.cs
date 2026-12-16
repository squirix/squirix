using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Restarts every voter after target activation but before the catalog publishes the new owner.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartBeforeActivationPublication(CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: 5, restart: RestartPoint.Activated);

    /// <summary>Recovers an acknowledged target write when every voter restarts before source retirement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartWithPublishedCleanup(CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: 5, restart: RestartPoint.Published);

    private static partial class FullRestart
    {
        internal static async Task ActivatedAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (ClusterIdentity Identity, ClusterNode[] Nodes, ServerPeer[] Peers) network,
            (string Manifest, string Directory) storage,
            RestartPoint restart,
            CancellationToken token)
        {
            var paused = await PauseAsync(hosts, true, token);
            var pending = await ActivateOnlyAsync(hosts, paused, token);
            Action<TestServiceCollection>? recoveryProbe = null;
            if (restart == RestartPoint.Activated)
            {
                var claim = paused.Claim;
                await TracePhysicalValuesAsync(hosts, $"before-restart slot={claim.Slot} source={claim.Source:N} target={claim.Target:N}", token);
                recoveryProbe = services => HandoffRecoveryProbe.Attach(services, claim.Slot);
            }
            else if (restart == RestartPoint.Published)
            {
                pending = await PublishAndWriteAsync(hosts, paused.Claim, pending, token);
            }

            for (var index = 0; index < hosts.Length; index++)
            {
                await hosts[index].App.DisposeAsync();
                hosts[index] = default;
            }

            File.Delete(storage.Manifest);
            for (var index = 0; index < hosts.Length; index++)
            {
                var node = network.Nodes[index];
                var app = await VoterHost.StartDataVoterAsync(
                    network.Identity,
                    (node, network.Peers, hosts.Length),
                    null,
                    Path.Join(storage.Directory, node.NodeId),
                    token,
                    configuration: (null, null, null, recoveryProbe, paused.Claim.Slot));
                hosts[index] = (app, node.Uri);
            }

            await VerifyPublicationAsync(hosts, paused, pending, token, recoveryProbe != null);
        }

        internal static async Task VerifyIdentityAsync(
            (ServerApplication App, Uri Address)[] hosts, CatalogCheckpoint before, CatalogCheckpoint settled, CatalogTransferClaim claim, CancellationToken token)
        {
            _ = await Assert.That(settled.ClusterId).IsEqualTo(before.ClusterId);
            foreach (var group in new[] { claim.Source, claim.Target })
            {
                var prior = before.Groups!.FindPlacement(group)!;
                var active = settled.Groups!.FindPlacement(group)!;
                _ = await Assert.That(active.Proof).IsEqualTo(prior.Proof);
                _ = await Assert.That(active.EffectiveVoters.AsSpan().SequenceEqual(prior.EffectiveVoters.AsSpan())).IsTrue();
            }

            foreach (var (app, _) in hosts)
            {
                var state = app.Services.Require<CatalogHostState>();
                await (state, settled.Revision).WaitUntilAsync(static view => view.state.Current?.Revision >= view.Revision, token);
                var identity = state.Genesis!;
                _ = await Assert.That(identity.Manifest.ClusterId).IsEqualTo(before.ClusterId);
                _ = await Assert.That(identity.LocalIncarnation).IsEqualTo(before.Membership!.FindNode(state.LocalNodeId)!.Incarnation);
            }
        }

        private static async Task<PendingPublication> ActivateOnlyAsync(
            (ServerApplication App, Uri Address)[] hosts, Paused paused, CancellationToken token)
        {
            var claim = paused.Claim;
            var batch = claim.Batch!;
            var decision = batch.Decision!;
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var state = metadata.App.Services.Require<CatalogHostState>();
            var before = state.Current!;
            var pair = await CreateRace.FindAsync(hosts, (claim.Source.ToString("N"), claim.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, paused.Revision, token);
            var group = pair.Target.Committer.GroupId;
            _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
            var stage = (await log!.ReadTargetStageAsync(claim.Slot, decision.Ready.Index, token))!;
            var request = new HandoffPeerRequest
            {
                Cluster = before.ClusterId,
                Intent = stage.Intent,
                Step = HandoffPeerStep.Activate,
                Freeze = decision.Freeze,
                Ready = decision.Ready,
                Digest = decision.ManifestDigest,
                Sequence = stage.ChunkCount,
                Decision = batch.DecisionIndex,
            };
            HandoffPeerReceipt? receipt = null;
            await ConnectParticipants(metadata.App.Services).WaitUntilValueAsync(
                async (peer, stopping) =>
                {
                    receipt = await peer.SendAsync(before.Groups!, request, stopping);
                    return receipt?.Position != null;
                },
                TimeSpan.FromSeconds(20),
                token);
            var activation = receipt!.Position!.Value;
            _ = await Assert.That(activation.Follows(decision.Ready)).IsTrue();
            _ = await Assert.That(activation.Term).IsEqualTo(pair.Target.Term);
            _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(pair.Source.Committer.GroupId, out var sourceLog)).IsTrue();
            var localSource = await sourceLog!.GetStatusAsync(token);
            _ = await Assert.That(localSource.LastAppliedIndex).IsGreaterThanOrEqualTo(decision.Freeze.Index);
            _ = await Assert.That(state.Current!.Slots!.Find(claim.Slot)).IsEqualTo(paused.Owner);
            _ = await Assert.That(CatalogTransferLedger.Find(state.Current.Transfers, claim.Slot)).IsEqualTo(claim);
            await VerifyUnpublishedAsync(pair, claim.Epoch, token);
            return new PendingPublication(before, activation);
        }

        private static async Task VerifyUnpublishedAsync((Authority Source, Authority Target) pair, ulong epoch, CancellationToken token)
        {
            await CreateRace.VerifyAsync(pair, ("activated-unpublished", epoch, epoch), (null, null), Tag, token);
            await CreateRace.VerifyAsync(pair, ("future-hint", epoch, epoch + 1), (null, null), Tag, token);
            foreach (var endpoint in new[] { pair.Source, pair.Target })
            {
                var route = (endpoint.Committer.GroupId, epoch, endpoint.Term);
                await DynamicMinorityNativeProbe.VerifyAsync(endpoint.Address, route, "default", [Key, "absent" + Tag], token);
            }
        }

        private static async Task<PendingPublication> PublishAndWriteAsync(
            (ServerApplication App, Uri Address)[] hosts, CatalogTransferClaim claim, PendingPublication pending, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var command = new CatalogTransferCommand(CatalogTransferAction.PublishActivation, claim.Slot, claim.ClaimIndex, claim.Batch!.AttemptIndex, Observation: pending.Applied);
            _ = await Assert.That(await metadata.Committer.CommitTransferAsync(pending.Before.ClusterId, command, token)).IsTrue();
            var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
            var target = await FindLeaderAsync(hosts, claim.Target.ToString("N"), null, token);
            await WaitForCatalogAsync(target, revision, token);
            using var channel = CreateBinaryChannel(target.Address);
            var hint = new ClusterDirectHint(target.Committer.GroupId, claim.Epoch, target.Term, true);
            var write = CreateWrite(Key);
            const string updated = "published-before-restart";
            write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = updated } };
            _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, write, SetAsyncResponse.Parser, token);
            return pending with { Expected = updated };
        }

        private static async Task VerifyPublicationAsync(
            (ServerApplication App, Uri Address)[] hosts, Paused paused, PendingPublication pending, CancellationToken token, bool traceRecovery = false)
        {
            var claim = paused.Claim;
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
            _ = await Assert.That(metadata.Term).IsGreaterThan(paused.Term);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await (catalog, claim).WaitUntilAsync(
                static state => state.catalog.Current is { Slots: { } map } view && map.Find(state.claim.Slot).GroupId == state.claim.Target &&
                                CatalogTransferLedger.Find(view.Transfers, state.claim.Slot) == null,
                TimeSpan.FromSeconds(35),
                TimeProvider.System,
                token);
            var settled = catalog.Current!;
            var owner = settled.Slots!.Find(claim.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((claim.Target, claim.Epoch + 1));
            await VerifyIdentityAsync(hosts, pending.Before, settled, claim, token);
            var pair = await CreateRace.FindAsync(hosts, (claim.Source.ToString("N"), claim.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, settled.Revision, token);
            _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(claim.Target.ToString("N"), out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            var restored = (await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token))!;
            _ = await Assert.That((restored.LastPosition, restored.ActivationDecisionIndex)).IsEqualTo((pending.Applied, claim.Batch!.DecisionIndex));
            _ = await Assert.That(restored.Ready).IsEqualTo(claim.Batch.Decision!.Ready);
            if (traceRecovery)
            {
                var target = pair.Target.App.Services.Require<CatalogHostState>().LocalNodeId;
                await TracePhysicalValuesAsync(hosts, $"before-client-read revision={settled.Revision} target-leader={target}", token);
            }

            await VerifyValueAsync(pair.Target.Address, Key, pending.Expected, token);
            await CreateRace.VerifyAsync(pair, ("activated-unpublished", claim.Epoch, owner.Epoch), (null, true), Tag, token);
        }

        private static async Task TracePhysicalValuesAsync((ServerApplication App, Uri Address)[] hosts, string phase, CancellationToken token)
        {
            foreach (var (app, _) in hosts)
            {
                var node = app.Services.Require<CatalogHostState>().LocalNodeId;
                var entry = DescribePhysicalValue(app.Services.Require<ILocalCacheRawReader<StoredValue>>(), token);
                await TraceRecoveryAsync($"{phase} node={node} entry={entry}", token);
            }
        }

        private static string DescribePhysicalValue(ILocalCacheRawReader<StoredValue> cache, CancellationToken token) =>
            cache.GetEntryRaw(new CacheKey("default", Key), token)?.ReplicaOrigin is { } origin
                ? $"{origin.Group:N}/{origin.Index}"
                : "missing";

        private static Task TraceRecoveryAsync(string message, CancellationToken token) =>
            Console.Out.WriteLineAsync($"HandoffRestartProbe {message}".AsMemory(), token);

        private sealed record HandoffRecoveryProbe(
            IHandoffPeerHandler Inner, ILocalCacheRawReader<StoredValue> Cache, string Node, int Slot) : IHandoffPeerHandler
        {
            public async Task<HandoffPeerReceipt?> ExecuteAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken)
            {
                if (request.Intent.Slot != Slot || request.Step is not (HandoffPeerStep.Activate or HandoffPeerStep.Retire or HandoffPeerStep.Release))
                    return await Inner.ExecuteAsync(peer, request, cancellationToken);

                var before = DescribePhysicalValue(Cache, cancellationToken);
                var receipt = await Inner.ExecuteAsync(peer, request, cancellationToken);
                if (receipt?.Position is { } position)
                {
                    var after = DescribePhysicalValue(Cache, cancellationToken);
                    await TraceRecoveryAsync(
                        $"{request.Step} node={Node} slot={Slot} attempt={request.Intent.AttemptIndex} term={position.Term} index={position.Index} before={before} after={after}",
                        cancellationToken);
                }

                return receipt;
            }

            internal static void Attach(TestServiceCollection services, int slot)
            {
                var index = services.FindIndex(static entry => entry.ServiceType == typeof(IHandoffPeerHandler));
                var registration = services[index];
                var factory = registration.ImplementationFactory!;
                services[index] = registration with
                {
                    ImplementationFactory = provider => factory(provider) is IHandoffPeerHandler inner
                        ? new HandoffRecoveryProbe(
                            inner, provider.Require<ILocalCacheRawReader<StoredValue>>(), provider.Require<CatalogHostState>().LocalNodeId, slot)
                        : throw new InvalidOperationException("Missing handoff participant."),
                };
            }
        }

        private sealed record PendingPublication(CatalogCheckpoint Before, HandoffLogPosition Applied, string Expected = "catalog-ready");
    }
}
