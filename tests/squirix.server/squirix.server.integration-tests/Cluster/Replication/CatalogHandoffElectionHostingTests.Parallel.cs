using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private enum ParallelSchedule
    {
        Slots = 0,
        Groups = 1,
        Proofs = 2,
        Worker = 3,
        CompareRetry = 4,
        Collection = 5,
        Overlap = 6,
        RevokedRead = 7,
        DelayedPublish = 8,
    }

    /// <summary>Finishes one slot while another is fenced, replacing catalog, source and target leaders before cold recovery.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="reverse">Whether the second selected slot is held instead of the first.</param>
    /// <param name="targetFirst">Whether to replace the target leader before the source leader.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3, false, false)]
    [Arguments(3, false, true)]
    [Arguments(3, true, false)]
    [Arguments(3, true, true)]
    [Arguments(5, false, false)]
    [Arguments(5, false, true)]
    [Arguments(5, true, false)]
    [Arguments(5, true, true)]
    [Timeout(300_000)]
    public Task ParallelSlotsSurviveLeaderChanges(int replicas, bool reverse, bool targetFirst, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, reverse, targetFirst, ParallelSchedule.Slots, token);

    private sealed partial class ParallelSlots
    {
        private readonly string? _evidence;
        private readonly bool _targetFirst;
        private ClientHistory? _history;

        private ParallelSlots(int replicas, bool reverse, bool targetFirst, ParallelSchedule schedule)
        {
            _targetFirst = targetFirst;
            var directory = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS");
            if (string.IsNullOrWhiteSpace(directory))
                return;
            _ = Directory.CreateDirectory(directory);
            var order = targetFirst ? "target" : "source";
            var direction = reverse ? "reverse" : "forward";
            var file = schedule switch
            {
                ParallelSchedule.DelayedPublish => $"delayed-publish-rf{replicas}-{direction}.jsonl",
                ParallelSchedule.RevokedRead => $"revoked-read-rf{replicas}.jsonl",
                ParallelSchedule.Overlap => $"overlap-rf{replicas}.jsonl",
                ParallelSchedule.Collection => $"collection-rf{replicas}.jsonl",
                ParallelSchedule.CompareRetry => $"compare-retry-rf{replicas}.jsonl",
                ParallelSchedule.Worker => $"parallel-worker-rf{replicas}.jsonl",
                ParallelSchedule.Groups => $"parallel-groups-rf{replicas}.jsonl",
                ParallelSchedule.Proofs => $"parallel-proofs-rf{replicas}.jsonl",
                ParallelSchedule.Slots => $"parallel-slots-rf{replicas}-{direction}-{order}.jsonl",
                _ => throw new ArgumentOutOfRangeException(nameof(schedule)),
            };
            _evidence = Path.Join(directory, file);
        }

        internal static async Task VerifyAsync(int replicas, bool reverse, bool targetFirst, ParallelSchedule schedule, CancellationToken token)
        {
            var nodes = new ClusterNode[replicas];
            for (var i = 0; i < replicas; i++)
                nodes[i] = new ClusterNode($"n{i + 1}", GetNextHttpUri());
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("parallel-slot-elections");
            var voters = new CatalogNodeIdentity[replicas];
            for (var i = 0; i < replicas; i++)
                voters[i] = Voter(peers[i], i + 1);
            var manifest = new GenesisManifest(1, Guid.NewGuid(), [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)])
            {
                DataMembers = [.. voters.AsSpan(GenesisManifest.MetadataVoters)],
            };
            var path = Path.Join(directory, "genesis.json");
            var hosts = new (ServerApplication App, Uri Address)[replicas];
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var control = new CursorHosts((owned, nodes, peers), (path, directory), (hosts, voters, new ReplicaNetworkFaults(), true));
                await control.StartAllAsync(token);
                var scenario = new ParallelSlots(replicas, reverse, targetFirst, schedule);
                if (scenario._evidence != null)
                    await File.WriteAllTextAsync(scenario._evidence, string.Empty, token);
                if (schedule == ParallelSchedule.RevokedRead)
                    await RevokedRead.RunAsync(scenario, hosts, control, token);
                else if (schedule == ParallelSchedule.Overlap)
                    await Overlap.RunAsync(scenario, hosts, control, token);
                else if (schedule == ParallelSchedule.Groups)
                    await new GroupMoves(scenario).RunAsync(hosts, control, token);
                else
                    await scenario.RunAsync(hosts, control, reverse, schedule, token);
            }
            finally
            {
                foreach (var (app, _) in hosts)
                {
                    if (app != null)
                        await app.DisposeAsync();
                }

                foreach (var node in nodes)
                    ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
                foreach (var voter in voters)
                    ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
            }
        }

        private static async Task<CursorHandoff.PendingBatch> BeginAsync(
            Authority metadata, (int Slot, CatalogTransferRange Range) reservation, CatalogSlotRange owner, Guid target, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            var (slot, range) = reservation;
            var cluster = metadata.App.Services.Require<CatalogHostState>().Current!.ClusterId;
            var claimed = metadata.App.Services.Require<CatalogHostState>().Current!;
            var claim = CatalogTransferLedger.Find(claimed.Transfers, slot);
            if (claim == null)
            {
                claimed = await metadata.Committer.CommitCatalogAsync(Command(cluster, new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, target, owner.Epoch, Range: range)), token);
                claim = CatalogTransferLedger.Find(claimed.Transfers, slot)!;
                _ = await Assert.That(model.Reserve(range.Start, range.End, owner.GroupId, target, owner.Epoch, claim.ClaimIndex)).IsTrue();
                _ = await Assert.That(model.Accepts(Project(claimed, keys))).IsTrue();
            }

            var begun = await metadata.Committer.CommitCatalogAsync(Command(cluster, new CatalogTransferCommand(CatalogTransferAction.BeginBatch, slot, claim.ClaimIndex, 0)), token);
            var batch = CatalogTransferLedger.Find(begun.Transfers, slot)!.Batch!;
            _ = await Assert.That(model.Begin(slot, claim.ClaimIndex, 0, batch.AttemptIndex)).IsTrue();
            _ = await Assert.That(model.Accepts(Project(begun, keys))).IsTrue();
            return new CursorHandoff.PendingBatch(begun, new HandoffInterval(slot, owner.GroupId, target, owner.Epoch, claim.ClaimIndex, batch.AttemptIndex, null, null));
        }

        private static async Task VerifyFinalAsync((ServerApplication App, Uri Address)[] hosts, (string Source, string Target) groups, Keys[] keys, ulong epoch, CancellationToken token)
        {
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await VerifyActiveAsync(pair, keys[0], epoch, "target-ack", token);
            await VerifyActiveAsync(pair, keys[1], epoch, "target-ack", token);
            await CursorWire.ReadAsync(pair.Source, epoch, Values(keys[2], "control-ack"), keys[2].History, token);
        }

        private static async Task VerifyActiveAsync((Authority Source, Authority Target) pair, Keys key, ulong epoch, string phase, CancellationToken token)
        {
            var mirror = pair.Target.App.Services.Require<CatalogHostState>();
            await (mirror, key.Slot, Epoch: epoch + 1, Target: Guid.ParseExact(pair.Target.Committer.GroupId, "N")).WaitUntilAsync(
                static state => state.mirror.Current?.Slots?.Find(state.Slot) is { } owner && owner.GroupId == state.Target && owner.Epoch == state.Epoch,
                TimeSpan.FromSeconds(25),
                TimeProvider.System,
                token);
            var revision = mirror.Current!.Revision;
            await CreateRace.WaitForViewsAsync(pair, revision, token);
            await CursorWire.ReadAsync(pair.Target, epoch + 1, Values(key, phase), key.History, token);
            await CursorWire.VerifyRefusedAsync(pair.Source, epoch, ProbeKeys(key), false, key.History, token);
            await CreateRace.VerifyAsync(pair, ("parallel-active-" + Guid.NewGuid().ToString("N"), epoch, epoch + 1), (null, true), key.Native[6..], key.History, token);
        }

        private static SlotRangeObservation[] Project(CatalogCheckpoint view, Keys[] keys)
        {
            var result = new SlotRangeObservation[keys.Length];
            for (var i = 0; i < keys.Length; i++)
            {
                var slot = keys[i].Slot;
                var owner = view.Slots!.Find(slot);
                var claim = CatalogTransferLedger.Find(view.Transfers, slot);
                result[i] = new SlotRangeObservation(slot, owner.GroupId, owner.Epoch, claim?.ClaimIndex ?? 0, claim?.CursorIndex ?? 0, claim?.Batch?.AttemptIndex ?? 0, claim?.Batch?.Decision != null);
            }

            return result;
        }

        private static async Task CheckProjectionAsync(CatalogCheckpoint initial, Keys[] keys, SlotRangeTrace model)
        {
            var invalid = Project(initial, keys);
            invalid[2] = invalid[2] with { Epoch = invalid[2].Epoch + 1 };
            _ = await Assert.That(model.Accepts(invalid)).IsFalse();
        }

        private static Keys[] Select(CatalogCheckpoint view, bool targetControl = false)
        {
            var candidates = new Keys?[16_384];
            for (var i = 0; i < 200_000; i++)
            {
                var tag = $"{{parallel-slot-{i}}}";
                var slot = RedisHashSlot.GetSlot(tag);
                candidates[slot] ??= new Keys(slot, "native" + tag, "resp" + tag, "missing" + tag);
            }

            for (var slot = 0; slot < candidates.Length - 2; slot++)
            {
                if (candidates[slot] is not { } first || candidates[slot + 1] is not { } second)
                    continue;
                var source = view.Slots!.Find(slot).GroupId;
                if (source != view.Slots.Find(slot + 1).GroupId)
                    continue;
                var controlOwner = targetControl ? Other(view.Groups!, source) : source;
                for (var control = slot + 2; control < candidates.Length; control++)
                {
                    if (candidates[control] is { } stationary && view.Slots.Find(control).GroupId == controlOwner)
                        return [first, second, stationary];
                }
            }

            throw new InvalidOperationException("Could not select adjacent moving slots and a stationary control.");
        }

        private static (string Native, string NativeValue, string Resp, string RespValue) Values(Keys keys, string phase) =>
            (keys.Native, phase + "-" + keys.Native, keys.Resp, phase + "-" + keys.Resp);

        private static string[] ProbeKeys(Keys key) => [key.Native, key.Resp, key.Missing];

        private async Task RunAsync((ServerApplication App, Uri Address)[] hosts, CursorHosts control, bool reverse, ParallelSchedule schedule, CancellationToken token)
        {
            var state = hosts[0].App.Services.Require<CatalogHostState>();
            await state.WaitUntilAsync(static value => value.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var initial = state.Current!;
            var keys = Select(initial, schedule == ParallelSchedule.DelayedPublish);
            var heldKey = keys[reverse ? 1 : 0];
            var movingKey = keys[reverse ? 0 : 1];

            var owner = initial.Slots!.Find(heldKey.Slot);
            var target = Other(initial.Groups!, owner.GroupId);
            var groups = (Source: owner.GroupId.ToString("N"), Target: target.ToString("N"));
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
            var model = Keys.Bind(this, initial, keys);
            foreach (var key in keys)
            {
                var region = initial.Slots.Find(key.Slot);
                await CursorWire.WriteAsync(region.GroupId == target ? pair.Target : pair.Source, region.Epoch, Values(key, "before"), key.History, token);
            }

            var compare = schedule == ParallelSchedule.CompareRetry
                ? await CompareRetry.LoseReplyAsync(pair.Source.Address, "cas" + movingKey.Native[6..], token)
                : null;
            var creates = schedule == ParallelSchedule.Collection
                ? await Collection.SeedAsync(pair.Source, movingKey.Native[6..], token)
                : null;
            await CheckProjectionAsync(initial, keys, model);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var range = new CatalogTransferRange(keys[0].Slot, keys[1].Slot + 1);
            var first = await BeginAsync(metadata, (keys[0].Slot, range), owner, target, model, keys, token);
            var second = await BeginAsync(metadata, (keys[1].Slot, range), owner, target, model, keys, token);
            var held = reverse ? second : first;
            var moving = reverse ? first : second;

            await CursorWire.FreezeBothAsync(metadata, held, moving, model, token);
            await CreateRace.WaitForViewsAsync(pair, second.View.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, owner.Epoch, ProbeKeys(heldKey), heldKey.History, token);
            await CursorWire.VerifyFencedAsync(pair, owner.Epoch, ProbeKeys(movingKey), movingKey.History, token);
            await CreateRace.VerifyAsync(pair, ("parallel-frozen", owner.Epoch, owner.Epoch), (null, null), heldKey.Native[6..], heldKey.History, token);
            await CreateRace.VerifyAsync(pair, ("parallel-frozen", owner.Epoch, owner.Epoch), (null, null), movingKey.Native[6..], movingKey.History, token);
            await EvidenceAsync(metadata, "both-frozen", keys, model, token);

            await (schedule switch
            {
                ParallelSchedule.Collection => Collection.RunAsync((hosts, control), metadata, (held, moving), keys, model, (this, creates!), token),
                ParallelSchedule.CompareRetry => CompareRetry.RunAsync((hosts, control), metadata, (held, moving), keys, model, (this, compare!), token),
                ParallelSchedule.Worker => new WorkerRecovery(this, first.Intent.Slot).RunAsync((hosts, control), metadata, first, second, keys, model, token),
                ParallelSchedule.Proofs => new MixedProofs(this).RunAsync((hosts, control), metadata, first, second, keys, model, token),
                ParallelSchedule.DelayedPublish => DelayedPublish.RunAsync((hosts, control), metadata, (held, moving), keys, model, this, token),
                ParallelSchedule.Slots => ContinueAsync((hosts, control), metadata, held, moving, keys, model, token),
                _ => throw new ArgumentOutOfRangeException(nameof(schedule)),
            });
        }

        private async Task ContinueAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, Authority metadata, CursorHandoff.PendingBatch held, CursorHandoff.PendingBatch moving, Keys[] keys, SlotRangeTrace model, CancellationToken token)
        {
            var (hosts, control) = cluster;
            var owner = held.View.Slots!.Find(held.Intent.Slot);
            var target = held.Intent.Target;
            var groups = (Source: owner.GroupId.ToString("N"), Target: target.ToString("N"));
            var heldKey = keys[0].Slot == held.Intent.Slot ? keys[0] : keys[1];
            var movingKey = keys[0].Slot == moving.Intent.Slot ? keys[0] : keys[1];
            var stationary = keys[2];
            await FinishAsync(metadata, moving, model, keys, token);
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await VerifyActiveAsync(pair, movingKey, owner.Epoch, "before", token);
            await CursorWire.WriteAsync(pair.Target, owner.Epoch + 1, Values(movingKey, "target-ack"), movingKey.History, token);
            await CursorWire.ReadAsync(pair.Target, owner.Epoch + 1, Values(movingKey, "target-ack"), movingKey.History, token);
            await CursorWire.WriteAsync(pair.Source, owner.Epoch, Values(stationary, "control-ack"), stationary.History, token);
            await CursorWire.VerifyFencedAsync(pair, owner.Epoch, ProbeKeys(heldKey), heldKey.History, token);
            await EvidenceAsync(metadata, "second-complete-first-held", keys, model, token);

            metadata = await ReplaceAsync(hosts, control, metadata, token);
            await EvidenceAsync(metadata, "catalog-successor-first-still-held", keys, model, token);
            await RecoveredRange.RejectStaleMapAsync(metadata, hosts, held, moving, heldKey, token);
            await EvidenceAsync(metadata, "rejected-duplicate-activation-and-overlap", keys, model, token);
            _ = await ReplaceDataLeaderAsync(cluster, groups, held, keys, model, _targetFirst, token);
            metadata = await ReplaceDataLeaderAsync(cluster, groups, held, keys, model, !_targetFirst, token);

            // A stale duplicate reservation cannot replace the recovered attempt.
            var before = metadata.App.Services.Require<CatalogHostState>().Current!;
            var conflict = new CatalogTransferCommand(CatalogTransferAction.Claim, heldKey.Slot, 0, 0, owner.GroupId, target, owner.Epoch);
            var refused = await metadata.Committer.CommitCatalogAsync(Command(before.ClusterId, conflict), token);
            _ = await Assert.That(CatalogTransferLedger.Find(refused.Transfers, heldKey.Slot)).IsEqualTo(CatalogTransferLedger.Find(before.Transfers, heldKey.Slot));
            _ = await Assert.That(model.Accepts(Project(refused, keys))).IsTrue();

            await FinishAsync(metadata, held, model, keys, token);
            pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await VerifyActiveAsync(pair, heldKey, owner.Epoch, "before", token);
            await CursorWire.WriteAsync(pair.Target, owner.Epoch + 1, Values(heldKey, "target-ack"), heldKey.History, token);
            _ = await ReplaceAsync(hosts, control, pair.Target, token);
            metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await EvidenceAsync(metadata, "target-successor", keys, model, token);
            await VerifyFinalAsync(hosts, groups, keys, owner.Epoch, token);

            await ColdRestartAsync(cluster, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, groups, keys, model, owner.Epoch, token);
        }

        private async Task<Authority> ReplaceDataLeaderAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, (string Source, string Target) groups, CursorHandoff.PendingBatch held, Keys[] keys, SlotRangeTrace model, bool replaceTarget, CancellationToken token)
        {
            var (hosts, control) = cluster;
            var heldIndex = keys[0].Slot == held.Intent.Slot ? 0 : 1;
            var heldKey = keys[heldIndex];
            var movingKey = keys[1 - heldIndex];
            var epoch = held.View.Slots!.Find(held.Intent.Slot).Epoch;
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            _ = await ReplaceAsync(hosts, control, replaceTarget ? pair.Target : pair.Source, token);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, epoch, ProbeKeys(heldKey), heldKey.History, token);
            var phase = replaceTarget ? "target-successor-held" : "source-successor-held";
            await CreateRace.VerifyAsync(pair, (phase, epoch, epoch), (null, null), heldKey.Native[6..], heldKey.History, token);
            await VerifyActiveAsync(pair, movingKey, epoch, "target-ack", token);
            await CursorWire.ReadAsync(pair.Source, epoch, Values(keys[2], "control-ack"), keys[2].History, token);
            await EvidenceAsync(metadata, phase, keys, model, token);
            return metadata;
        }

        private async Task ColdRestartAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, ulong revision, (string Source, string Target) groups, Keys[] keys, SlotRangeTrace model, ulong epoch, CancellationToken token)
        {
            foreach (var (app, _) in cluster.Hosts)
                await app.DisposeAsync();
            await cluster.Control.StartAllAsync(token);
            var metadata = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
            await WaitForCatalogAsync(metadata, revision, token);
            await EvidenceAsync(metadata, "cold-restart", keys, model, token);
            await VerifyFinalAsync(cluster.Hosts, groups, keys, epoch, token);
            await EvidenceAsync(metadata, "verified-cold-restart", keys, model, token);
        }

        private async Task FinishAsync(Authority metadata, CursorHandoff.PendingBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            await DecideAsync(metadata, pending, model, keys, token);
            await PublishAsync(metadata, pending, model, keys, token);
        }

        private async Task DecideAsync(Authority metadata, CursorHandoff.PendingBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            var intent = pending.Intent;
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var peers = ConnectParticipants(metadata.App.Services);
            await (catalog, peers, metadata, intent).WaitUntilValueAsync(
                static async (stage, stopping) =>
                {
                    var view = stage.catalog.Current!;
                    var claim = CatalogTransferLedger.Find(view.Transfers, stage.intent.Slot)!;
                    if (claim.Batch!.Decision != null)
                        return true;
                    _ = await new CatalogHandoffBatch(view.ClusterId, stage.metadata.Committer, view.Groups!, claim, claim.Batch, stage.peers).AdvanceAsync(stopping);
                    return false;
                },
                TimeSpan.FromSeconds(60),
                token);
            _ = await Assert.That(model.Decide(intent.Slot, intent.ClaimIndex, intent.AttemptIndex)).IsTrue();
            await EvidenceAsync(metadata, "decision", keys, model, token);
        }

        private async Task PublishAsync(Authority metadata, CursorHandoff.PendingBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            var intent = pending.Intent;
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var peers = ConnectParticipants(metadata.App.Services);
            await (catalog, peers, metadata, intent).WaitUntilValueAsync(
                static async (stage, stopping) =>
                {
                    var view = stage.catalog.Current!;
                    var claim = CatalogTransferLedger.Find(view.Transfers, stage.intent.Slot);
                    if (claim == null)
                        return true;
                    _ = await new CatalogHandoffBatch(view.ClusterId, stage.metadata.Committer, view.Groups!, claim, claim.Batch!, stage.peers).AdvanceAsync(stopping);
                    return false;
                },
                TimeSpan.FromSeconds(60),
                token);
            _ = await Assert.That(model.Publish(intent.Slot, intent.ClaimIndex, intent.AttemptIndex, catalog.Current!.Revision, true)).IsTrue();
            await EvidenceAsync(metadata, "published", keys, model, token);
        }

        private async Task<Authority> ReplaceAsync(
            (ServerApplication App, Uri Address)[] hosts, CursorHosts control, Authority victim, CancellationToken token)
        {
            var revision = victim.App.Services.Require<CatalogHostState>().Current!.Revision;
            await victim.App.DisposeAsync();
            var next = await FindLeaderAsync(hosts, victim.Committer.GroupId, victim.App, token, TimeSpan.FromSeconds(35));
            _ = await Assert.That(next.Term).IsGreaterThan(victim.Term);
            await WaitForCatalogAsync(next, revision, token);
            await Console.Out.WriteLineAsync($"parallel-election group={victim.Committer.GroupId} victim={victim.Address} oldTerm={victim.Term} successor={next.Address} newTerm={next.Term}".AsMemory(), token);
            await PersistElectionAsync(victim, next, token);
            await control.RestartAsync(victim.Address, token);
            return next;
        }

        private async Task EvidenceAsync(Authority metadata, string phase, Keys[] keys, SlotRangeTrace model, CancellationToken token)
        {
            var view = metadata.App.Services.Require<CatalogHostState>().Current!;
            var projection = Project(view, keys);
            _ = await Assert.That(model.Accepts(projection)).IsTrue().Because(phase);
            await using var bytes = new MemoryStream();
            await using (var writer = new Utf8JsonWriter(bytes))
            {
                writer.WriteStartObject();
                writer.WriteString("phase", phase);
                writer.WriteBoolean("modelAccepted", true);
                writer.WriteNumber("revision", view.Revision);
                writer.WriteNumber("catalogTerm", metadata.Term);
                keys[0].Drain(writer);
                writer.WriteStartArray("slots");
                foreach (var slot in projection)
                {
                    writer.WriteStartObject();
                    writer.WriteNumber("slot", slot.Slot);
                    writer.WriteString("owner", slot.Owner);
                    writer.WriteNumber("epoch", slot.Epoch);
                    writer.WriteNumber("claim", slot.Claim);
                    writer.WriteNumber("cursor", slot.Cursor);
                    writer.WriteNumber("attempt", slot.Attempt);
                    writer.WriteBoolean("decided", slot.Decided);
                    var claim = CatalogTransferLedger.Find(view.Transfers, slot.Slot);
                    if (claim != null)
                        writer.WriteString("target", claim.Target);
                    if (claim?.Batch?.Decision is { } proof)
                    {
                        writer.WriteString("freeze", proof.Freeze.ToString());
                        writer.WriteString("ready", proof.Ready.ToString());
                        writer.WriteString("digest", proof.ManifestDigest);
                    }

                    writer.WriteEndObject();
                }

                writer.WriteEndArray();
                writer.WriteEndObject();
            }

            var encoded = bytes.ToArray();
            await Console.Out.WriteLineAsync(Encoding.UTF8.GetString(encoded).AsMemory(), token);
            await AppendAsync(encoded, token);
            var logs = metadata.App.Services.Require<ReplicaGroupRegistry>();
            foreach (var placement in view.Groups!.Placements)
            {
                var group = placement.Plan.GroupId.ToString("N");
                _ = await Assert.That(logs.TryGetLog(group, out var log)).IsTrue();
                var status = await log!.GetStatusAsync(token);
                await Console.Out.WriteLineAsync($"parallel-prefix phase={phase} revision={view.Revision} catalogTerm={metadata.Term} group={group} term={status.CurrentTerm} configuration={status.ConfigurationGeneration} commit={status.CommitIndex} applied={status.LastAppliedIndex}".AsMemory(), token);
            }
        }

        private async Task PersistElectionAsync(Authority victim, Authority successor, CancellationToken token)
        {
            await using var bytes = new MemoryStream();
            await using (var writer = new Utf8JsonWriter(bytes))
            {
                writer.WriteStartObject();
                writer.WriteString("phase", "election");
                _history?.Drain(writer);
                writer.WriteString("group", victim.Committer.GroupId);
                writer.WriteString("victim", victim.Address.ToString());
                writer.WriteNumber("oldTerm", victim.Term);
                writer.WriteString("successor", successor.Address.ToString());
                writer.WriteNumber("newTerm", successor.Term);
                writer.WriteEndObject();
            }

            await AppendAsync(bytes.ToArray(), token);
        }

        private async Task AppendAsync(byte[] encoded, CancellationToken token)
        {
            if (_evidence == null)
                return;
            await File.AppendAllTextAsync(_evidence, Encoding.UTF8.GetString(encoded) + "\n", token);
        }

        private sealed record Keys(int Slot, string Native, string Resp, string Missing)
        {
            internal ClientHistory? History { get; private set; }

            internal static SlotRangeTrace Bind(ParallelSlots scenario, CatalogCheckpoint view, Keys[] keys)
            {
                var model = new SlotRangeTrace(Project(view, keys));
                var history = new ClientHistory(model);
                scenario._history = history;
                foreach (var key in keys)
                    key.History = history;
                return model;
            }

            internal void Drain(Utf8JsonWriter writer)
            {
                if (History == null)
                    throw new InvalidOperationException("Missing client history.");
                History.Drain(writer);
            }
        }
    }
}
