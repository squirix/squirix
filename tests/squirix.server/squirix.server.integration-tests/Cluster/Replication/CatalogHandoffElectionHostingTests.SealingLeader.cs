using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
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
            hosts.EnableWorker(services =>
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
            var claim = await DecideImageAsync(hosts, null, token);
            var view = hosts[0].App.Services.Require<CatalogHostState>().Current!;
            var decision = RangeHandoffProof.Find(view, claim)!;
            var group = claim.Target.ToString("N");
            var control = await SeedControlAsync(hosts, claim, token);
            var original = await FindLeaderAsync(hosts, group, null, token);
            _ = await Assert.That(original.Term).IsEqualTo(decision.Ready!.Value.Term);
            var baseline = await ReadSealedAsync(original, claim, token);
            await original.App.DisposeAsync();
            LargeStage.ParkVolume(setup.Directory, setup.Nodes, original.Address);
            DamageParkedJournal(RangeVolume.Preflight(Path.Join(setup.Directory, "unavailable-target"), claim.Cluster), group);
            var live = Array.FindAll(hosts, host => host.App != original.App);
            _ = await Assert.That(live.Length).IsEqualTo(hosts.Length - 1);
            var target = await FindLeaderAsync(live, group, null, token, TimeSpan.FromSeconds(25));
            _ = await Assert.That(target.Term).IsGreaterThan(original.Term);
            var metadata = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(25));
            var source = await FindLeaderAsync(live, claim.Parent.Owner.ToString("N"), null, token);
            var survivors = Array.ConvertAll(live, static host => host.App.Services.Require<CatalogHostState>().LocalNodeId);
            foreach (var leader in new[] { metadata, target, source })
                await VerifySurvivorsAsync(leader, survivors, view.Revision, token);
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

        private static async Task<SealedEvidence> ReadSealedAsync(Authority target, RangeTransferIdentity claim, CancellationToken token, string key = Key)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var state = target.App.Services.Require<CatalogHostState>().Current!;
            var decision = RangeHandoffProof.Find(state, claim)!;
            var stage = await RangeHandoffDriver.ReadLocalAsync(target.Committer, claim.Target, claim, token);
            _ = await Assert.That(stage?.Step).IsEqualTo(RangeTransferStep.Seal);
            _ = await Assert.That(stage!.Identity).IsEqualTo(claim);
            _ = await Assert.That(stage.Sequence).IsEqualTo(1);
            _ = await Assert.That(stage.Position).IsEqualTo(decision.Ready!.Value);
            _ = await Assert.That(stage.Freeze).IsEqualTo(decision.Barrier!.Value);
            _ = await Assert.That(stage.Digest).IsEqualTo(decision.Digest);
            var prefix = target.Committer.Applier.RangePrefix!.ForkReplay();
            _ = await Assert.That(prefix.TryGetReceiptPin(claim.Attempt, out var index, out _)).IsTrue();
            var entries = await log!.GetCommittedEntriesAsync(index - 1, 1, token);
            _ = await Assert.That(entries.Count).IsEqualTo(1);
            var chunk = RangeTransferRecord.Decode(entries[0].Payload.Span);
            _ = await Assert.That(chunk.Identity).IsEqualTo(claim);
            _ = await Assert.That(chunk.Step).IsEqualTo(RangeTransferStep.Chunk);
            _ = await Assert.That(chunk.Position).IsEqualTo(new HandoffLogPosition(index, entries[0].Term));
            var bytes = chunk.Chunk.ToArray();
            var manifest = new RangeTransferManifest(claim, stage.Freeze, bytes.Length, stage.Sequence, stage.Digest);
            using var empty = new MemoryStream();
            _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest, empty, token)).IsFalse();
            using var pinned = new MemoryStream(bytes, false);
            _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest, pinned, token)).IsTrue();
            _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(bytes, out _, out int offset, out int size)).IsTrue();
            _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes.AsSpan(offset, size), out _, out var receipts)).IsTrue();
            int keys = CountEntries(bytes, offset + size);
            foreach (var receipt in receipts)
            {
                if (Encoding.UTF8.GetString(receipt.RoutingKey.Span) == key)
                    return new SealedEvidence(stage, bytes, receipt, receipts, keys);
            }

            throw new InvalidDataException("The sealed target image is missing the acknowledged write receipt.");
        }

        private static int CountEntries(byte[] bytes, int offset)
        {
            int keys = 0;
            while (offset < bytes.Length)
            {
                var length = ReplicaHandoffImageCodec.CheckedLength(BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offset)));
                offset += sizeof(int);
                if (length == bytes.Length - offset)
                    return keys; // The final frame contains namespace grants.
                if (ReplicaHandoffImageCodec.Decode(bytes.AsMemory(offset, length)).Entry == null)
                    throw new InvalidDataException("Unexpected image item in sealed range.");
                keys++;
                offset += length;
            }

            throw new InvalidDataException("Missing range trailer.");
        }

        private static Task RefuseTargetAsync(Authority target, RangeTransferIdentity claim, string key, CancellationToken token)
        {
            var hint = new ClusterDirectHint(target.Committer.GroupId, claim.Parent.Epoch, target.Term, true)
            {
                Range = new NativeRangeStamp(claim.Cluster, claim.Parent.Id, claim.TargetConfiguration, claim.Attempt, RangePartitioner.Hash(key)),
            };
            return DynamicMinorityNativeProbe.VerifyAsync(target.Address, hint, "default", [key], token);
        }

        private static async Task<HandoffLogPosition> ActivateWithoutSourceAsync(
            Authority metadata, Authority target, RangeTransferIdentity claim, SealedEvidence evidence, TaskCompletionSource resume, CancellationToken token)
        {
            await Task.WhenAll(metadata.Committer.ConfirmReadAsync(token), target.Committer.ConfirmReadAsync(token));
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await RefuseTargetAsync(target, claim, Key, token);
            var prior = RangeHandoffProof.Find(catalog.Current, claim)!;
            resume.SetResult();
            await (catalog, claim).WaitUntilAsync(
                static state => RangeHandoffProof.Find(state.catalog.Current, state.claim) is { Published: > 0, Released: 0, Aborted: false },
                TimeSpan.FromSeconds(15),
                TimeProvider.System,
                token);
            var published = catalog.Current!;
            var pending = RangeHandoffProof.Find(published, claim)!;
            _ = await Assert.That(pending.Decision).IsEqualTo(prior.Decision);
            _ = await Assert.That(pending.Published).IsGreaterThan(prior.Decision);
            _ = await Assert.That(pending.Applied!.Value.Follows(prior.Ready!.Value)).IsTrue();
            var applied = pending.Applied.Value;
            await WaitForCatalogAsync(target, published.Revision, token);
            await (target, claim).WaitUntilAsync(
                static state => state.target.Committer.Applier.RangePrefix?.ForkReplay().Latest(state.claim.Attempt)?.Step == RangeTransferStep.Publish,
                TimeSpan.FromSeconds(15), TimeProvider.System, token);
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            _ = await Assert.That(status.LastAppliedIndex).IsGreaterThanOrEqualTo(applied.Index);
            _ = await Assert.That(TargetHint(target, claim).Epoch).IsEqualTo(claim.Parent.Epoch + 1);
            await VerifyReceiptAsync(target, evidence, applied, token);
            return applied;
        }

        private static async Task VerifyReceiptAsync(Authority target, SealedEvidence evidence, HandoffLogPosition applied, CancellationToken token)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var claim = evidence.Stage.Identity;
            await VerifyReceiptsAsync(target, claim, [evidence.Receipt], applied, token);
            var current = target.App.Services.Require<CatalogHostState>().Current!;
            var decision = RangeHandoffProof.Find(current, claim)!;
            _ = await Assert.That(decision.Applied).IsEqualTo(applied);
            _ = await Assert.That(decision.Ready).IsEqualTo(evidence.Stage.Position);
            var published = target.Committer.Applier.RangePrefix!.ForkReplay().Latest(claim.Attempt);
            _ = await Assert.That(published?.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(published!.Decision).IsEqualTo(new HandoffLogPosition(decision.Decision, decision.DecisionTerm));
        }

        private static ClusterDirectHint TargetHint(Authority target, RangeTransferIdentity claim)
        {
            var state = target.App.Services.Require<CatalogHostState>().Current!;
            if (!NativeRangeAuthority.TryResolve(state, "default", Key, out var route) ||
                route.Parent.Owner != claim.Target || route.Attempt != Guid.Empty)
                throw new InvalidDataException("The range is not published on the target.");
            return route.Hint(state.ClusterId, target.Term);
        }

        private sealed record PublishedOwner(HandoffLogPosition Applied, SetEntryAsyncRequest Write, ulong Revision)
        {
            private const string Updated = "ack-without-source";

            internal static async Task<PublishedOwner> WriteAsync(
                Authority metadata, Authority target, RangeTransferIdentity claim, HandoffLogPosition applied, CancellationToken token)
            {
                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                var hint = TargetHint(target, claim);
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
                _ = await Assert.That(await redis.SendAsync(token, "SET", KeyInRange(claim.Parent, "redis"), Updated)).IsEqualTo("+OK");
                _ = await Assert.That(await redis.SendAsync(token, "GET", KeyInRange(claim.Parent, "redis"))).IsEqualTo(Updated);
                return new PublishedOwner(applied, write, revision);
            }

            internal async Task VerifyWithoutSourceAsync(Authority target, RangeTransferIdentity claim, SealedEvidence evidence, CancellationToken token)
            {
                await target.Committer.ConfirmReadAsync(token);
                await VerifyReceiptAsync(target, evidence, Applied, token);
                using var channel = CreateBinaryChannel(target.Address);
                var hint = TargetHint(target, claim);
                var retry = CreateWrite(Key);
                retry.OperationId = evidence.Receipt.OperationId;
                _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, retry, SetAsyncResponse.Parser, token);
                var get = new GetValueAsyncRequest { CacheName = "default", Key = Key };
                var after = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
                _ = await Assert.That((after.Found, after.Value?.StringValue)).IsEqualTo((true, Updated));
                var state = target.App.Services.Require<CatalogHostState>().Current!;
                _ = await Assert.That(RangeHandoffProof.Find(state, claim)?.Applied).IsEqualTo(Applied);
            }

            internal async Task VerifyRecoveryAsync(
                Authority metadata, Authority target, Authority source, RangeTransferIdentity claim, SealedEvidence evidence, CancellationToken token)
            {
                var stale = new ClusterDirectHint(source.Committer.GroupId, claim.Parent.Epoch, source.Term)
                {
                    Range = new NativeRangeStamp(claim.Cluster, claim.Parent.Id, claim.SourceConfiguration, Guid.Empty, RangePartitioner.Hash(Key)),
                };
                await WaitForCatalogAsync(source, Revision, token);
                await source.Committer.ConfirmReadAsync(token);
                await DynamicMinorityNativeProbe.VerifyAsync(source.Address, stale, "default", [Key], token);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                await (catalog, claim).WaitUntilAsync(
                    static state => RangeHandoffProof.Find(state.catalog.Current, state.claim) is { Released: > 0, Aborted: false },
                    TimeSpan.FromSeconds(15),
                    TimeProvider.System,
                    token);
                var settled = catalog.Current!;
                var current = RangeHandoffProof.Find(settled, claim)!.Change.Successors[0];
                _ = await Assert.That((current.Owner, current.Epoch)).IsEqualTo((claim.Target, claim.Parent.Epoch + 1));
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
                _ = await Assert.That(await redis.SendAsync(token, "GET", KeyInRange(claim.Parent, "redis"))).IsEqualTo(Updated);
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

        private sealed record SealedEvidence(RangeTransferRecord Stage, ReadOnlyMemory<byte> Bytes, GroupIdempotencyRecord Receipt, GroupIdempotencyRecord[] Receipts, int Keys);
    }
}
