using System;
using System.Collections.Concurrent;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private enum RestartPoint
    {
        None = 0,
        Activated = 1,
        SealingLeader = 2,
        Published = 3,
    }

    /// <summary>Activates from surviving target WALs after the sealing volume disappears and the source loses quorum.</summary>
    /// <param name="replicas">Data group size.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public Task DecidedTargetSurvivesSealingVolumeLoss(int replicas, CancellationToken token) =>
        RunHandoffAsync(default, token, new ReplicaNetworkFaults(), replicas, restart: RestartPoint.SealingLeader);

    private static partial class FullRestart
    {
        internal static void DelayWorkers(CursorHosts hosts, Task resume, ConcurrentQueue<string>? ballots) =>
            hosts.EnableWorker(RedisHashSlot.GetSlot(Key), services =>
            {
                if (ballots != null)
                    new ElectionRoundCounter { ObserveBallot = ballots.Enqueue }.Register(services);

                for (var index = 0; index < services.Count; index++)
                {
                    var registration = services[index];
                    if (registration.ServiceType == typeof(INodeService) && registration.ImplementationFactory is { } factory)
                    {
                        services[index] = registration with
                        {
                            ImplementationFactory = new WorkerFactory(factory, resume).Create,
                        };
                    }
                }
            });

        internal static async Task LoseSealingLeaderAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, (string Directory, ClusterNode[] Nodes, TaskCompletionSource Resume) setup, CancellationToken token)
        {
            var paused = await PauseAsync(hosts, true, token);
            var claim = paused.Claim;
            var group = claim.Target.ToString("N");
            var control = await SeedControlAsync(hosts, claim, token);
            var original = await FindLeaderAsync(hosts, group, null, token);
            _ = await Assert.That(original.Term).IsEqualTo(claim.Batch!.Decision!.Ready.Term);
            var baseline = await ReadSealedAsync(original, claim, token);
            await original.App.DisposeAsync();
            LargeStage.ParkVolume(setup.Directory, setup.Nodes, original.Address);
            DamageParkedJournal(Path.Join(setup.Directory, "unavailable-target"), group);
            var live = Array.FindAll(hosts, host => host.App != original.App);
            _ = await Assert.That(live.Length).IsEqualTo(hosts.Length - 1);
            var target = await FindLeaderAsync(live, group, null, token, TimeSpan.FromSeconds(25));
            _ = await Assert.That(target.Term).IsGreaterThan(original.Term);
            var metadata = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(25));
            var source = await FindLeaderAsync(live, claim.Source.ToString("N"), null, token);
            var survivors = Array.ConvertAll(live, static host => host.App.Services.Require<CatalogHostState>().LocalNodeId);
            foreach (var leader in new[] { metadata, target, source })
                await VerifySurvivorsAsync(leader, survivors, paused.Revision, token);
            var restored = await ReadSealedAsync(target, claim, token);
            _ = await Assert.That(restored.Bytes.Span.SequenceEqual(baseline.Bytes.Span)).IsTrue();
            _ = await Assert.That(restored.Receipt.OperationId).IsEqualTo(baseline.Receipt.OperationId);
            var sourceGroup = source.Committer.GroupId;
            network.IsolateDataGroup(sourceGroup);
            PublishedOwner publication;
            try
            {
                var voters = Array.ConvertAll(live, static host => host.App.Services.Require<ReplicaGroupCommitters>());
                await (voters, sourceGroup).WaitUntilAsync(
                    static state => Array.TrueForAll(state.voters, voter => voter.FindAuthorized(state.sourceGroup) == null),
                    TimeSpan.FromSeconds(15),
                    TimeProvider.System,
                    token);
                var applied = await ActivateWithoutSourceAsync(metadata, target, claim, restored, setup.Resume, token);
                publication = await PublishedOwner.WriteAsync(metadata, target, claim, applied, token);
                await publication.VerifyWithoutSourceAsync(target, claim, baseline, token);
                foreach (var voter in voters)
                    _ = await Assert.That(voter.FindAuthorized(sourceGroup)).IsNull();
            }
            finally
            {
                network.RestoreDataVoters();
            }

            var recovered = await FindLeaderAsync(live, sourceGroup, null, token, TimeSpan.FromSeconds(25));
            await publication.VerifyRecoveryAsync(metadata, target, recovered, claim, baseline, token);
            await VerifyControlAsync(live, control, claim, token);
        }

        private static void DamageParkedJournal(string volume, string group)
        {
            Span<byte> header = stackalloc byte[1];
            var damaged = false;
            for (var slot = 0; slot < 2; slot++)
            {
                var path = GroupStoragePaths.GetLogSlotPath(volume, group, slot);
                if (!File.Exists(path))
                    continue;

                using var journal = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
                if (RandomAccess.Read(journal, header, 0) != 1)
                    continue;

                header[0] ^= 0xff;
                RandomAccess.Write(journal, header, 0);
                damaged = true;
            }

            if (!damaged)
                throw new InvalidDataException("No sealed journal was found on the stopped test voter.");
        }

        private static async Task VerifySurvivorsAsync(Authority leader, string[] survivors, ulong revision, CancellationToken token)
        {
            await WaitForCatalogAsync(leader, revision, token);
            await leader.Committer.ConfirmReadAsync(token);
            _ = await Assert.That(leader.Committer.Registry.TryGetLog(leader.Committer.GroupId, out var log)).IsTrue();
            var voting = (await log!.GetStatusAsync(token)).VotingConfiguration!;
            ulong mask = 0;
            foreach (var survivor in survivors)
            {
                if (voting.CanVote(survivor))
                    mask |= 1UL << voting.Members.IndexOf(survivor);
            }

            _ = await Assert.That(voting.Voting.HasQuorum(mask)).IsTrue();
        }

        private static async Task<SealedEvidence> ReadSealedAsync(Authority target, CatalogTransferClaim claim, CancellationToken token)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            var stage = (await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token))!;
            var decision = claim.Batch!.Decision!;
            _ = await Assert.That(claim.Names(stage.Intent)).IsTrue();
            _ = await Assert.That(stage.IsTerminal).IsFalse();
            _ = await Assert.That(stage.ChunkCount).IsEqualTo(1);
            _ = await Assert.That(stage.Ready).IsEqualTo(decision.Ready);
            _ = await Assert.That(stage.SourceFreeze).IsEqualTo(decision.Freeze);
            _ = await Assert.That(stage.Digest).IsEqualTo(decision.ManifestDigest);
            var digestOnly = new ReplicaHandoffImageReader(log, stage with { ChunkIndexes = [] });
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(digestOnly.ValidateAsync(token), TimeSpan.FromSeconds(3), TimeProvider.System, token);
            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(log, stage, 0, token);
            var reader = new ReplicaHandoffImageReader(log, stage);
            while (await reader.ReadAsync(token) is { } item)
            {
                if (item.Outcome is { } outcome && string.Equals(Encoding.UTF8.GetString(outcome.RoutingKey.Span), Key, StringComparison.Ordinal))
                    return new SealedEvidence(stage, bytes.ToArray(), outcome);
            }

            throw new InvalidDataException("The sealed target image is missing the acknowledged write receipt.");
        }

        private static async Task<HandoffLogPosition> ActivateWithoutSourceAsync(
            Authority metadata, Authority target, CatalogTransferClaim claim, SealedEvidence evidence, TaskCompletionSource resume, CancellationToken token)
        {
            await Task.WhenAll(metadata.Committer.ConfirmReadAsync(token), target.Committer.ConfirmReadAsync(token));
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var route = (target.Committer.GroupId, claim.Epoch, target.Term);
            await DynamicMinorityNativeProbe.VerifyAsync(target.Address, route, "default", [Key], token);
            var batch = claim.Batch!;
            var proof = batch.Decision!;
            var current = catalog.Current!;
            resume.SetResult();
            await (catalog, claim.Slot).WaitUntilAsync(
                static state => state.catalog.Current is { } view && CatalogTransferLedger.Find(view.Transfers, state.Slot)?.Batch?.PublishedActivation != null,
                TimeSpan.FromSeconds(15),
                TimeProvider.System,
                token);
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            var stage = await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token);
            _ = await Assert.That(stage?.ActivationDecisionIndex).IsEqualTo(batch.DecisionIndex);
            var applied = stage!.LastPosition;
            _ = await Assert.That(status.LastAppliedIndex).IsGreaterThanOrEqualTo(applied.Index);
            _ = await Assert.That(applied.Follows(proof.Ready)).IsTrue();
            var published = catalog.Current!;
            var pending = published.Transfers[0].Batch!;
            _ = await Assert.That(pending.PublishedActivation).IsEqualTo(applied);
            _ = await Assert.That(pending.PublicationIndex).IsGreaterThan(batch.DecisionIndex);
            _ = await Assert.That(published.Slots!.Find(claim.Slot)).IsEqualTo(current.Slots!.Find(claim.Slot));
            await WaitForCatalogAsync(target, published.Revision, token);
            await VerifyReceiptAsync(target, evidence, applied, token);
            return applied;
        }

        private static async Task VerifyReceiptAsync(Authority target, SealedEvidence evidence, HandoffLogPosition applied, CancellationToken token)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var expected = evidence.Receipt;
            var lookup = log!.Idempotency.Lookup(expected.OperationScope, expected.OperationId, expected.OperationFingerprint.Span, out var receipt);
            _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That((receipt.LogIndex, receipt.Term)).IsEqualTo((applied.Index, applied.Term));
            _ = await Assert.That(receipt.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
            var status = await log.GetStatusAsync(token);
            var stage = await log.ReadTargetStageAsync(evidence.Stage.Intent.Slot, status.CommitIndex, token);
            _ = await Assert.That(stage?.LastPosition).IsEqualTo(applied);
        }

        private sealed record PublishedOwner(HandoffLogPosition Applied, SetEntryAsyncRequest Write, ulong Revision)
        {
            private const string Updated = "ack-without-source";

            internal static async Task<PublishedOwner> WriteAsync(
                Authority metadata, Authority target, CatalogTransferClaim claim, HandoffLogPosition applied, CancellationToken token)
            {
                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                var hint = new ClusterDirectHint(target.Committer.GroupId, claim.Epoch, target.Term, true);
                using var channel = CreateBinaryChannel(target.Address);
                var get = new GetValueAsyncRequest { CacheName = "default", Key = Key };
                var before = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
                _ = await Assert.That((before.Found, before.Value?.StringValue)).IsEqualTo((true, "catalog-ready"));
                var write = CreateWrite(Key);
                write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = Updated } };
                _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, write, SetAsyncResponse.Parser, token);
                var after = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
                _ = await Assert.That((after.Found, after.Value?.StringValue)).IsEqualTo((true, Updated));
                await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(target.App), token);
                _ = await Assert.That(await redis.SendAsync(token, "ASKING")).IsEqualTo("+OK");
                _ = await Assert.That(await redis.SendAsync(token, "SET", "redis" + Tag, Updated)).IsEqualTo("+OK");
                _ = await Assert.That(await redis.SendAsync(token, "ASKING")).IsEqualTo("+OK");
                _ = await Assert.That(await redis.SendAsync(token, "GET", "redis" + Tag)).IsEqualTo(Updated);
                return new PublishedOwner(applied, write, revision);
            }

            internal async Task VerifyWithoutSourceAsync(Authority target, CatalogTransferClaim claim, SealedEvidence evidence, CancellationToken token)
            {
                await target.Committer.ConfirmReadAsync(token);
                await VerifyReceiptAsync(target, evidence, Applied, token);
                using var channel = CreateBinaryChannel(target.Address);
                var hint = new ClusterDirectHint(target.Committer.GroupId, claim.Epoch, target.Term, true);
                var retry = CreateWrite(Key);
                retry.OperationId = evidence.Receipt.OperationId;
                _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, retry, SetAsyncResponse.Parser, token);
                var get = new GetValueAsyncRequest { CacheName = "default", Key = Key };
                var after = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
                _ = await Assert.That((after.Found, after.Value?.StringValue)).IsEqualTo((true, Updated));
                var state = target.App.Services.Require<CatalogHostState>().Current!;
                _ = await Assert.That(CatalogTransferLedger.Find(state.Transfers, claim.Slot)?.Batch?.PublishedActivation).IsEqualTo(Applied);
            }

            internal async Task VerifyRecoveryAsync(
                Authority metadata, Authority target, Authority source, CatalogTransferClaim claim, SealedEvidence evidence, CancellationToken token)
            {
                var stale = (source.Committer.GroupId, claim.Epoch, source.Term);
                await WaitForCatalogAsync(source, Revision, token);
                await source.Committer.ConfirmReadAsync(token);
                await DynamicMinorityNativeProbe.VerifyAsync(source.Address, stale, "default", [Key], token);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                await (catalog, claim.Slot).WaitUntilAsync(
                    static state => state.catalog.Current is { } view && CatalogTransferLedger.Find(view.Transfers, state.Slot) == null,
                    TimeSpan.FromSeconds(15),
                    TimeProvider.System,
                    token);
                var settled = catalog.Current!;
                var current = settled.Slots!.Find(claim.Slot);
                _ = await Assert.That((current.GroupId, current.Epoch)).IsEqualTo((claim.Target, claim.Epoch + 1));
                await Task.WhenAll(WaitForCatalogAsync(target, settled.Revision, token), WaitForCatalogAsync(source, settled.Revision, token));
                await DynamicMinorityNativeProbe.VerifyAsync(source.Address, stale, "default", [Key], token);
                await VerifyValueAsync(target.Address, Key, Updated, token);
                _ = await Assert.That(await CompactCommittedPrefixAsync(target, token)).IsGreaterThan(Applied.Index);
                await VerifyReceiptAsync(target, evidence, Applied, token);
                using var channel = CreateBinaryChannel(target.Address);
                var client = new CacheWireClient(channel);
                var retry = CreateWrite(Key);
                retry.OperationId = evidence.Receipt.OperationId;
                _ = await client.SetEntryAsync(retry, cancellationToken: token);
                await VerifyValueAsync(target.Address, Key, Updated, token);
                const string final = "after-cleanup";
                var overwrite = CreateWrite(Key);
                overwrite.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = final } };
                _ = await client.SetEntryAsync(overwrite, cancellationToken: token);
                await VerifyValueAsync(target.Address, Key, final, token);
                _ = await client.SetEntryAsync(Write, cancellationToken: token);
                await VerifyValueAsync(target.Address, Key, final, token);
                await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(target.App), token);
                _ = await Assert.That(await redis.SendAsync(token, "GET", "redis" + Tag)).IsEqualTo(Updated);
            }
        }

        private sealed class DelayedHandoff : NodeWorkerBase
        {
            private readonly CatalogHandoffWorker _worker;
            private readonly Task _resume;

            internal DelayedHandoff(CatalogHandoffWorker worker, Task resume)
            {
                _worker = worker;
                _resume = resume;
            }

            protected override async Task ExecuteAsync(CancellationToken stoppingToken)
            {
                await _resume.WaitAsync(stoppingToken);
                await _worker.StartAsync(stoppingToken);
                await _worker.ExecuteTask!;
            }

            protected override void Dispose(bool disposing)
            {
                base.Dispose(disposing);
                if (disposing)
                    _worker.Dispose();
            }
        }

        private sealed record WorkerFactory(Func<IServiceProvider, object?> Factory, Task Resume)
        {
            internal object? Create(IServiceProvider provider)
            {
                var service = Factory(provider);
                if (service is CatalogHandoffWorker worker)
                    return new DelayedHandoff(worker, Resume);

                return service;
            }
        }

        private sealed record SealedEvidence(ReplicaTargetStageState Stage, ReadOnlyMemory<byte> Bytes, GroupIdempotencyRecord Receipt);
    }
}
