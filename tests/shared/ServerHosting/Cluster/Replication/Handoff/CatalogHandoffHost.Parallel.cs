using System;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Diagnostics;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal enum ParallelSchedule
    {
        /// <summary>Move two ranges between the same groups.</summary>
        Slots = 0,

        /// <summary>Exercise independent replica groups.</summary>
        Groups = 1,

        /// <summary>Check transfer proofs across an election.</summary>
        Proofs = 2,

        /// <summary>Let background workers drive the transfers.</summary>
        Worker = 3,

        /// <summary>Retry conditional mutations across the handoff.</summary>
        CompareRetry = 4,

        /// <summary>Exercise receipt collection during transfer.</summary>
        Collection = 5,

        /// <summary>Exercise overlapping transfer reservations.</summary>
        Overlap = 6,

        /// <summary>Hold a source lookup until its authority is revoked.</summary>
        RevokedRead = 7,

        /// <summary>Delay publication while the other range advances.</summary>
        DelayedPublish = 8,

        /// <summary>Interrupt an appended write before replication.</summary>
        AppendCut = 9,

        /// <summary>Interrupt a committed write before local application.</summary>
        CommitCut = 10,

        /// <summary>Interrupt an applied write before delivery.</summary>
        ReplyCut = 11,
    }

    /// <summary>Controls two concurrent transfers and verifies their committed histories after elections.</summary>
    internal sealed partial class ParallelSlots
    {
        private readonly string? _evidence;
        private readonly (ServerApplication App, Uri Address)[] _hosts;
        private readonly Qualification? _qualification;
        private readonly bool _targetFirst;
        private ClientHistory? _history;

        private ParallelSlots(int replicas, bool reverse, bool targetFirst, ParallelSchedule schedule, Qualification? qualification, (ServerApplication App, Uri Address)[] hosts)
        {
            _hosts = hosts;
            _qualification = qualification;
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
            _evidence = Path.Join(directory, qualification?.File ?? file);
        }

        internal static Task VerifyAsync(int replicas, bool reverse, bool targetFirst, ParallelSchedule schedule, CancellationToken token) =>
            Runner.RunClusterAsync(replicas, reverse, targetFirst, schedule, null, token);

        private static async Task<CatalogCheckpoint> PrepareAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var state = metadata.App.Services.Require<CatalogHostState>();
            await state.WaitUntilAsync(static value => value.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var current = state.Current!;
            var routes = current.Ranges!.Routes;

            // Founders own distinct ranges. Establish two adjacent parents on the same source via real transfers.
            for (var i = 0; i < 2; i++)
            {
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, current.Revision, token);
                var id = await CursorHandoff.ReserveRangeAsync(metadata, routes[i], routes[2].Owner, Guid.NewGuid(), null, null, token);
                metadata = await CursorHandoff.ReleaseSetupAsync(hosts, metadata, id, token);
                current = metadata.App.Services.Require<CatalogHostState>().Current!;
            }

            var prepared = current.Ranges!.Routes;
            _ = await Assert.That(prepared[0].Owner).IsEqualTo(prepared[1].Owner);
            _ = await Assert.That(prepared[0].Epoch).IsEqualTo(prepared[1].Epoch);
            _ = await Assert.That(prepared[0].End).IsEqualTo(prepared[1].Start);
            _ = await Assert.That(prepared[2]).IsEqualTo(routes[2]);
            return current;
        }

        private static string[] ProbeKeys(Keys key) => [key.Native, key.Resp, key.Missing];

        private static Keys[] Select(CatalogCheckpoint view, bool targetControl = false)
        {
            var routes = view.Ranges!.Routes;
            var control = targetControl ? 3 : 2;
            return [Keys.For(0, routes[0]), Keys.For(1, routes[1]), Keys.For(control, routes[control])];
        }

        private static (string Native, string NativeValue, string Resp, string RespValue) Values(Keys keys, string phase) =>
            (keys.Native, phase + "-" + keys.Native, keys.Resp, phase + "-" + keys.Resp);

        private static async Task VerifyActiveAsync((Authority Source, Authority Target) pair, Keys key, ulong epoch, string phase, CancellationToken token)
        {
            var mirror = pair.Target.App.Services.Require<CatalogHostState>();
            await (mirror, key.Slot, Epoch: epoch + 1, Target: Guid.ParseExact(pair.Target.Committer.GroupId, "N")).WaitUntilAsync(
                static state => state.mirror.Current?.Ranges?.Routes[state.Slot] is { } owner && owner.Owner == state.Target && owner.Epoch == state.Epoch,
                TimeSpan.FromSeconds(25),
                TimeProvider.System,
                token);
            var revision = mirror.Current!.Revision;
            await CreateRace.WaitForViewsAsync(pair, revision, token);
            await CursorWire.ReadAsync(pair.Target, epoch + 1, Values(key, phase), key.History, token);
            await CursorWire.VerifyRefusedAsync(pair.Source, epoch, ProbeKeys(key), false, key.History, token);
            await CreateRace.VerifyAsync(
                pair,
                ("parallel-active-" + Guid.NewGuid().ToString("N"), epoch, epoch + 1),
                (null, true),
                key.Generate("add-" + Guid.NewGuid().ToString("N")),
                key.History,
                token);
        }

        private static async Task VerifyFinalAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (string Source, string Target) groups,
            Keys[] keys,
            ulong epoch,
            CancellationToken token)
        {
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await VerifyActiveAsync(pair, keys[0], epoch, "target-ack", token);
            await VerifyActiveAsync(pair, keys[1], epoch, "target-ack", token);

            // Restarting the target leader can also elect a new source leader. The moved keys
            // only prove that the target serves reads. Fence the source before the control GET
            // captures its range prefix, since the wire read pins it before confirming ReadIndex.
            await pair.Source.Committer.ConfirmReadAsync(token);
            var prefix = pair.Source.Committer.Applier.ServingRangePrefix;
            _ = await Assert.That(prefix?.Image.Applied.Term).IsEqualTo(pair.Source.Term);
            await CursorWire.ReadAsync(pair.Source, keys[2].Route.Epoch, Values(keys[2], "control-ack"), keys[2].History, token);
        }

        private static void WriteSlots(Utf8JsonWriter writer, SlotRangeObservation[] projection, Keys[] keys, CatalogCheckpoint view)
        {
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
                var key = Keys.BySlot(keys, slot.Slot);
                var route = view.Ranges!.Routes[slot.Slot];
                writer.WriteString("rangeId", route.Id);
                writer.WriteNumber("start", route.Start);
                writer.WriteString("end", route.End.ToString(CultureInfo.InvariantCulture));
                var claim = Batch.Active(view, key.Route);
                if (claim != null)
                {
                    writer.WriteString("target", claim.Change.Successors[0].Owner);
                    writer.WriteString("attemptId", claim.Change.Attempt);
                }

                if (claim is { Decision: > 0 } proof)
                {
                    writer.WriteString("freeze", proof.Barrier.ToString());
                    writer.WriteString("ready", proof.Ready.ToString());
                    writer.WriteString("digest", proof.Digest);
                }

                writer.WriteEndObject();
            }

            writer.WriteEndArray();
        }

        private static Task WaitForRestoredLogsAsync(Authority metadata, ulong revision, CancellationToken token)
        {
            // Catalog recovery precedes opening the local logs inspected by EvidenceAsync.
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var logs = services.Require<ReplicaGroupRegistry>();
            return (catalog, logs, revision).WaitUntilAsync(Ready, token);

            static bool Ready((CatalogHostState Catalog, ReplicaGroupRegistry Logs, ulong Revision) state)
            {
                if (state.Catalog.Current is not { Groups: { } groups } view || view.Revision < state.Revision)
                    return false;

                foreach (var placement in groups.Placements)
                {
                    if (!state.Logs.TryGetLog(placement.StorageId, out _))
                        return false;
                }

                return true;
            }
        }

        private Task AppendAsync(MemoryStream bytes, CancellationToken token)
        {
            bytes.Write("\n"u8);
            var data = bytes.GetBuffer().AsMemory(0, Convert.ToInt32(bytes.Length));
            if (_evidence != null)
                return File.AppendAllBytesAsync(_evidence, data, token);

            var trace = FailureTrace<ReadOnlyMemory<byte>>.For(TestContext.GetRequiredCurrent(), static line => Encoding.UTF8.GetString(line.Span));
            trace.Record(data);
            return Task.CompletedTask;
        }

        private async Task ColdRestartAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
            ulong revision,
            (string Source, string Target) groups,
            Keys[] keys,
            SlotRangeTrace model,
            ulong epoch,
            CancellationToken token)
        {
            foreach (var (app, _) in cluster.Hosts)
                await app.DisposeAsync();
            await cluster.Control.StartAllAsync(token);
            var metadata = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
            await WaitForRestoredLogsAsync(metadata, revision, token);
            await EvidenceAsync(metadata, "cold-restart", keys, model, token);
            await VerifyFinalAsync(cluster.Hosts, groups, keys, epoch, token);
            await EvidenceAsync(metadata, "verified-cold-restart", keys, model, token);
        }

        private async Task ContinueAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
            Authority metadata,
            ParallelBatch held,
            ParallelBatch moving,
            Keys[] keys,
            SlotRangeTrace model,
            CancellationToken token)
        {
            var (hosts, control) = cluster;
            var owner = held.Intent.Parent;
            var target = held.Intent.Target;
            var groups = (Source: owner.Owner.ToString("N"), Target: target.ToString("N"));
            var heldKey = keys[0].Slot == held.Slot ? keys[0] : keys[1];
            var movingKey = keys[0].Slot == moving.Slot ? keys[0] : keys[1];
            var stationary = keys[2];
            await FinishAsync(metadata, moving, model, keys, token);
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await VerifyActiveAsync(pair, movingKey, owner.Epoch, "before", token);
            await CursorWire.WriteAsync(pair.Target, owner.Epoch + 1, Values(movingKey, "target-ack"), movingKey.History, token);
            await CursorWire.ReadAsync(pair.Target, owner.Epoch + 1, Values(movingKey, "target-ack"), movingKey.History, token);
            await CursorWire.WriteAsync(pair.Source, stationary.Route.Epoch, Values(stationary, "control-ack"), stationary.History, token);
            await CursorWire.VerifyFencedAsync(pair, owner.Epoch, ProbeKeys(heldKey), heldKey.History, token);
            await EvidenceAsync(metadata, "second-complete-first-held", keys, model, token);

            if (_qualification != null)
                metadata = await new HeldElection(this).QualifyHeldAsync(hosts, metadata, pair, held, keys, model, token);

            metadata = await ReplaceAsync(hosts, control, metadata, token);
            await EvidenceAsync(metadata, "catalog-successor-first-still-held", keys, model, token);
            await RecoveredRange.RejectStaleMapAsync(metadata, hosts, held, moving, heldKey, token);
            await EvidenceAsync(metadata, "rejected-duplicate-activation-and-overlap", keys, model, token);
            _ = await ReplaceDataLeaderAsync(cluster, groups, held, keys, model, _targetFirst, token);
            metadata = await ReplaceDataLeaderAsync(cluster, groups, held, keys, model, !_targetFirst, token);

            // A stale duplicate reservation cannot replace the recovered attempt.
            var before = metadata.App.Services.Require<CatalogHostState>().Current!;
            var conflict = Batch.Proposal(before, heldKey.Route, target);
            var refused = await metadata.Committer.CommitCatalogAsync(Batch.Reserve(before, conflict), token);
            await Batch.VerifyReservationAsync(before, refused, heldKey.Route);
            _ = await Assert.That(RangeHandoffProof.Find(refused, RangeHandoffProof.Identity(before.ClusterId, conflict))).IsNull();
            _ = await Assert.That(model.Accepts(Batch.Project(refused, keys))).IsTrue();

            await FinishAsync(metadata, held, model, keys, token);
            pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await VerifyActiveAsync(pair, heldKey, owner.Epoch, "before", token);
            if (_qualification != null)
                await HeldElection.VerifyCheckpointAsync(pair.Target, held, token);
            await CursorWire.WriteAsync(pair.Target, owner.Epoch + 1, Values(heldKey, "target-ack"), heldKey.History, token);
            _ = await ReplaceAsync(hosts, control, pair.Target, token);
            metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await EvidenceAsync(metadata, "target-successor", keys, model, token);
            await VerifyFinalAsync(hosts, groups, keys, owner.Epoch, token);

            await ColdRestartAsync(cluster, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, groups, keys, model, owner.Epoch, token);
        }

        private async Task DecideAsync(Authority metadata, ParallelBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            metadata = (await Batch.AdvanceCoreAsync(metadata, pending, CursorHandoff.CursorCut.Decided, _hosts, token)).Leader;
            _ = await Assert.That(model.Decide(pending.Slot, pending.ClaimIndex, pending.AttemptIndex)).IsTrue();
            await EvidenceAsync(metadata, "decision", keys, model, token);
        }

        private async Task EvidenceAsync(Authority metadata, string phase, Keys[] keys, SlotRangeTrace model, CancellationToken token)
        {
            var view = metadata.App.Services.Require<CatalogHostState>().Current!;
            var projection = Batch.Project(view, keys);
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
                WriteSlots(writer, projection, keys, view);
                writer.WriteEndObject();
            }

            await AppendAsync(bytes, token);
            var logs = metadata.App.Services.Require<ReplicaGroupRegistry>();
            foreach (var placement in view.Groups!.Placements)
                _ = await Assert.That(logs.TryGetLog(placement.StorageId, out _)).IsTrue();
        }

        private async Task FinishAsync(Authority metadata, ParallelBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            await DecideAsync(metadata, pending, model, keys, token);
            await PublishAsync(metadata, pending, model, keys, token);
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

            await AppendAsync(bytes, token);
        }

        private async Task PublishAsync(Authority metadata, ParallelBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
        {
            metadata = (await Batch.AdvanceCoreAsync(metadata, pending, CursorHandoff.CursorCut.Released, _hosts, token)).Leader;
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            _ = await Assert.That(model.Publish(pending.Slot, pending.ClaimIndex, pending.AttemptIndex, catalog.Current!.Revision, true)).IsTrue();
            await EvidenceAsync(metadata, "published", keys, model, token);
        }

        private async Task<Authority> ReplaceAsync((ServerApplication App, Uri Address)[] hosts, CursorHosts control, Authority victim, CancellationToken token)
        {
            var revision = victim.App.Services.Require<CatalogHostState>().Current!.Revision;
            await victim.App.DisposeAsync();
            var next = await FindLeaderAsync(hosts, victim.Committer.GroupId, victim.App, token, TimeSpan.FromSeconds(35));
            _ = await Assert.That(next.Term).IsGreaterThan(victim.Term);
            await WaitForCatalogAsync(next, revision, token);
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                $"parallel-election group={victim.Committer.GroupId} victim={victim.Address} oldTerm={victim.Term} successor={next.Address} newTerm={next.Term}".AsMemory(),
                token);
            await PersistElectionAsync(victim, next, token);
            await control.RestartAsync(victim.Address, token);
            return next;
        }

        private async Task<Authority> ReplaceDataLeaderAsync(
            ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
            (string Source, string Target) groups,
            ParallelBatch held,
            Keys[] keys,
            SlotRangeTrace model,
            bool replaceTarget,
            CancellationToken token)
        {
            var (hosts, control) = cluster;
            var heldIndex = keys[0].Slot == held.Slot ? 0 : 1;
            var heldKey = keys[heldIndex];
            var movingKey = keys[1 - heldIndex];
            var epoch = held.Intent.Parent.Epoch;
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            _ = await ReplaceAsync(hosts, control, replaceTarget ? pair.Target : pair.Source, token);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, epoch, ProbeKeys(heldKey), heldKey.History, token);
            var phase = replaceTarget ? "target-successor-held" : "source-successor-held";
            await CreateRace.VerifyAsync(pair, (phase, epoch, epoch), (null, null), heldKey.Generate("add-" + Guid.NewGuid().ToString("N")), heldKey.History, token);
            await VerifyActiveAsync(pair, movingKey, epoch, "target-ack", token);
            await CursorWire.ReadAsync(pair.Source, keys[2].Route.Epoch, Values(keys[2], "control-ack"), keys[2].History, token);

            // Catalog recovery can precede local log opening. Keep the client probes above independent of log readiness.
            await WaitForRestoredLogsAsync(metadata, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, token);
            await EvidenceAsync(metadata, phase, keys, model, token);
            return metadata;
        }

        private async Task RunAsync((ServerApplication App, Uri Address)[] hosts, CursorHosts control, bool reverse, ParallelSchedule schedule, CancellationToken token)
        {
            var initial = await PrepareAsync(hosts, token);
            if (_qualification != null)
            {
                var path = _evidence ?? Path.Join(control.StorageDirectory, _qualification.File);
                initial = await QualificationGeometry.PrepareAsync(hosts, initial, _qualification.Merged, path + ".geometry.json", token);
            }

            var keys = Select(initial, schedule == ParallelSchedule.DelayedPublish);
            var heldKey = keys[reverse ? 1 : 0];
            var movingKey = keys[reverse ? 0 : 1];

            var owner = heldKey.Route;
            var target = initial.Ranges!.Routes[3].Owner;
            var groups = (Source: owner.Owner.ToString("N"), Target: target.ToString("N"));
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
            var model = Keys.Bind(this, initial, keys);
            if (schedule == ParallelSchedule.Collection)
                await Collection.SeedPriorAsync(pair.Source, movingKey, token);
            foreach (var key in keys)
            {
                var region = key.Route;
                await CursorWire.WriteAsync(region.Owner == target ? pair.Target : pair.Source, region.Epoch, Values(key, "before"), key.History, token);
            }

            var compare = schedule == ParallelSchedule.CompareRetry
                ? await CompareRetry.LoseReplyAsync(pair.Source.Address, movingKey.Generate("cas"), new VersionHistory(), token)
                : null;
            var creates = schedule == ParallelSchedule.Collection
                ? await Collection.SeedAsync(pair.Source, movingKey, token)
                : null;
            await Batch.CheckProjectionAsync(initial, keys, model);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var first = await Batch.BeginAsync(metadata, keys[0], target, model, keys, token);
            var second = await Batch.BeginAsync(metadata, keys[1], target, model, keys, token);
            var held = reverse ? second : first;
            var moving = reverse ? first : second;

            await Batch.FreezeBothAsync(metadata, held, moving, model, token);
            await CreateRace.WaitForViewsAsync(pair, second.View.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, owner.Epoch, ProbeKeys(heldKey), heldKey.History, token);
            await CursorWire.VerifyFencedAsync(pair, owner.Epoch, ProbeKeys(movingKey), movingKey.History, token);
            await CreateRace.VerifyAsync(pair, ("parallel-frozen", owner.Epoch, owner.Epoch), (null, null), heldKey.Generate("add-" + Guid.NewGuid().ToString("N")), heldKey.History, token);
            await CreateRace.VerifyAsync(pair, ("parallel-frozen", owner.Epoch, owner.Epoch), (null, null), movingKey.Generate("add-" + Guid.NewGuid().ToString("N")), movingKey.History, token);
            await EvidenceAsync(metadata, "both-frozen", keys, model, token);

            await (schedule switch
            {
                ParallelSchedule.Collection => Collection.RunAsync((hosts, control), metadata, (held, moving), keys, model, (this, creates!), token),
                ParallelSchedule.CompareRetry => CompareRetry.RunAsync((hosts, control), metadata, (held, moving), keys, model, (this, compare!), token),
                ParallelSchedule.Worker => new WorkerRecovery(this, first.Intent.Attempt).RunAsync((hosts, control), metadata, first, second, keys, model, token),
                ParallelSchedule.Proofs => new MixedProofs(this).RunAsync((hosts, control), metadata, first, second, keys, model, token),
                ParallelSchedule.DelayedPublish => DelayedPublish.RunAsync((hosts, control), metadata, (held, moving), keys, model, this, token),
                ParallelSchedule.Slots => ContinueAsync((hosts, control), metadata, held, moving, keys, model, token),
                _ => throw new ArgumentOutOfRangeException(nameof(schedule)),
            });
        }

        private sealed record Keys(int Slot, string Native, string Resp, string Missing, RangeRoute Route)
        {
            internal ClientHistory? History { get; private set; }

            internal static SlotRangeTrace Bind(ParallelSlots scenario, CatalogCheckpoint view, Keys[] keys)
            {
                var model = new SlotRangeTrace(Batch.Project(view, keys));
                var history = new ClientHistory(
                    model,
                    name =>
                    {
                        var hash = RangePartitioner.Hash(name);
                        foreach (var key in keys)
                        {
                            if (hash >= key.Route.Start && hash < key.Route.End)
                                return key.Slot;
                        }

                        throw new InvalidOperationException("Observed a key outside the selected ranges.");
                    });
                scenario._history = history;
                foreach (var key in keys)
                    key.History = history;
                return model;
            }

            internal static Keys BySlot(Keys[] keys, int slot)
            {
                foreach (var key in keys)
                {
                    if (key.Slot == slot)
                        return key;
                }

                throw new InvalidOperationException("No key was registered for the observed slot.");
            }

            internal static Keys For(int slot, in RangeRoute route) => new(
                slot,
                KeyInRange(in route, "native"),
                KeyInRange(in route, "resp"),
                KeyInRange(in route, "missing"),
                route);

            internal void Drain(Utf8JsonWriter writer)
            {
                if (History == null)
                    throw new InvalidOperationException("Missing client history.");
                History.Drain(writer);
            }

            internal string Generate(string purpose) => KeyInRange(Route, purpose);
        }

        private sealed record ParallelBatch(CatalogCheckpoint View, RangeTransferIdentity Intent, Keys Key)
        {
            internal ulong AttemptIndex => Proof.Reservation;

            internal ulong ClaimIndex => Proof.Reservation;

            internal RangeDecision Proof => RangeHandoffProof.Find(View, Intent)!;

            internal int Slot => Key.Slot;
        }

        internal static class Runner
        {
            internal static async Task RunClusterAsync(
                int replicas,
                bool reverse,
                bool targetFirst,
                ParallelSchedule schedule,
                Qualification? qualification,
                CancellationToken token)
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
                var manifest = RangeHostingManifest.Create(
                    Guid.NewGuid(),
                    [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)],
                    4,
                    [.. voters.AsSpan(GenesisManifest.MetadataVoters)]);
                var path = Path.Join(directory, "genesis.json");
                var hosts = new (ServerApplication App, Uri Address)[replicas];
                try
                {
                    await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                    var network = qualification?.Faults ?? new ReplicaNetworkFaults();
                    var control = new CursorHosts((owned, nodes, peers), (path, directory), (hosts, voters, network, true));
                    if (schedule == ParallelSchedule.Collection)
                        control.Clock = Collection.InitialClock();
                    await control.StartAllAsync(token);
                    if (schedule is ParallelSchedule.AppendCut or ParallelSchedule.CommitCut or ParallelSchedule.ReplyCut)
                    {
                        await new CutProbe(hosts, control, network, schedule).RunAsync(token);
                        return;
                    }

                    var scenario = new ParallelSlots(replicas, reverse, targetFirst, schedule, qualification, hosts);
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
                catch
                {
                    await TracePrefixesAsync(hosts, token);
                    throw;
                }
                finally
                {
                    foreach (var (app, _) in hosts)
                    {
                        if (app != null)
                            await app.DisposeAsync();
                    }

                    CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, voters);
                }
            }

            private static async Task TracePrefixesAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
            {
                var output = TestContext.GetRequiredCurrent().Output;
                foreach (var (app, address) in hosts)
                {
                    if (app == null || token.IsCancellationRequested)
                        continue;

                    try
                    {
                        var view = app.Services.Require<CatalogHostState>().Current;
                        if (view?.Groups == null)
                            continue;
                        var logs = app.Services.Require<ReplicaGroupRegistry>();
                        foreach (var placement in view.Groups.Placements)
                        {
                            if (!logs.TryGetLog(placement.StorageId, out var log))
                                continue;
                            var status = await log.GetStatusAsync(token);
                            output.WriteLine($"parallel-prefix node={address} revision={view.Revision} group={placement.StorageId} term={status.CurrentTerm} " +
                                             $"configuration={status.ConfigurationGeneration} commit={status.CommitIndex} applied={status.LastAppliedIndex}");
                        }
                    }
                    catch (Exception error)
                    {
                        output.WriteLine($"Parallel prefix unavailable on {address}: {error}");
                    }
                }
            }
        }

        private static class Batch
        {
            internal static RangeDecision? Active(CatalogCheckpoint view, RangeRoute parent)
            {
                foreach (var record in view.Ranges!.Metadata.Decisions)
                {
                    if (record is { Released: 0, Change.IsTransfer: true } && record.Change.Parents[0] == parent)
                        return record;
                }

                return null;
            }

            internal static async Task<RangeTransferRecord?> AdvanceAsync(Authority metadata, ParallelBatch pending, CursorHandoff.CursorCut cut, CancellationToken token) =>
                (await AdvanceCoreAsync(metadata, pending, cut, null, token)).Receipt;

            internal static async Task<(Authority Leader, RangeTransferRecord? Receipt)> AdvanceCoreAsync(
                Authority metadata,
                ParallelBatch pending,
                CursorHandoff.CursorCut cut,
                (ServerApplication App, Uri Address)[]? hosts,
                CancellationToken token)
            {
                var intent = pending.Intent;
                RangeTransferRecord? receipt = null;
                RangeHandoffDriver? driver = null;
                RangeHandoffDriver.Peers? peers = null;
                await pending.WaitUntilValueAsync(
                    async (batch, stopping) =>
                    {
                        var host = ResolveCatalog(hosts, ref metadata, ref driver, ref peers);
                        if (host?.Current is not { } view || view.Revision < batch.View.Revision)
                            return false;

                        var proof = RangeHandoffProof.Find(view, intent);
                        if (ReachedCut(pending, cut, proof))
                            return true;

                        try
                        {
                            var services = metadata.App.Services;
                            peers ??= ConnectParticipants(services).RangePeers(host, services.Require<ReplicaGroupCommitters>(), null);
                            if (cut is CursorHandoff.CursorCut.Frozen or CursorHandoff.CursorCut.Sealed)
                            {
                                var frozen = cut == CursorHandoff.CursorCut.Frozen;
                                receipt = await ReadReceiptAsync(peers, intent, frozen, stopping);
                                if (Matches(receipt, frozen))
                                    return true;
                            }

                            // Advance exactly one attempt. A held sibling must not progress by accident.
                            driver ??= new RangeHandoffDriver(new RangeBatchScheduler(TimeProvider.System), host.LocalNodeId, peers);
                            var work = new RangeBatchScheduler.Work(intent, RangeBatchScheduler.Classify(proof!.Decision, intent.After != null));
                            _ = await driver.AdvanceAsync(view, [work], stopping);
                        }
                        catch (Exception error) when (CatalogHandoffWorker.Retryable(error))
                        {
                            // Reconcile from quorum reads after an ambiguous reply.
                        }

                        return false;
                    },
                    TimeSpan.FromSeconds(60),
                    token);
                return (metadata, receipt);
            }

            internal static async Task<ParallelBatch> BeginAsync(Authority metadata, Keys key, Guid target, SlotRangeTrace model, Keys[] keys, CancellationToken token)
            {
                var intent = await CursorHandoff.ReserveRangeAsync(metadata, key.Route, target, Guid.NewGuid(), null, null, token);
                var pending = new ParallelBatch(metadata.App.Services.Require<CatalogHostState>().Current!, intent, key);
                await BindBatchAsync(pending, model, keys);
                return pending;
            }

            internal static async Task BindBatchAsync(ParallelBatch pending, SlotRangeTrace model, Keys[] keys)
            {
                var parent = pending.Intent.Parent;
                _ = await Assert.That(model.ReserveRange(pending.Slot, pending.Slot + 1, parent.Owner, pending.Intent.Target, parent.Epoch, pending.ClaimIndex)).IsTrue();
                _ = await Assert.That(model.Begin(pending.Slot, pending.ClaimIndex, 0, pending.AttemptIndex)).IsTrue();
                _ = await Assert.That(model.Accepts(Project(pending.View, keys))).IsTrue();
            }

            internal static async Task CheckProjectionAsync(CatalogCheckpoint initial, Keys[] keys, SlotRangeTrace model)
            {
                var invalid = Project(initial, keys);
                invalid[2] = invalid[2] with { Epoch = invalid[2].Epoch + 1 };
                _ = await Assert.That(model.Accepts(invalid)).IsFalse();
            }

            internal static async Task<RangeTransferRecord> FreezeAsync(Authority metadata, ParallelBatch pending, CancellationToken token)
            {
                var frozen = await AdvanceAsync(metadata, pending, CursorHandoff.CursorCut.Frozen, token);
                _ = await Assert.That(frozen!.Position.IsValid()).IsTrue();
                _ = await Assert.That(frozen.Identity).IsEqualTo(pending.Intent);
                return frozen;
            }

            internal static async Task FreezeBothAsync(Authority metadata, ParallelBatch held, ParallelBatch moving, SlotRangeTrace model, CancellationToken token)
            {
                var freezes = await Task.WhenAll(FreezeAsync(metadata, held, token), FreezeAsync(metadata, moving, token));
                _ = await Assert.That(freezes[0].Position).IsNotEqualTo(freezes[1].Position);
                _ = await Assert.That(model.Freeze(held.Slot, held.AttemptIndex)).IsTrue();
                _ = await Assert.That(model.Freeze(moving.Slot, moving.AttemptIndex)).IsTrue();
                await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                    $"parallel-freezes heldAttempt={held.Intent.Attempt} heldFreeze={freezes[0].Position} movingAttempt={moving.Intent.Attempt} movingFreeze={freezes[1].Position}"
                       .AsMemory(),
                    token);
            }

            internal static SlotRangeObservation[] Project(CatalogCheckpoint view, Keys[] keys)
            {
                var result = new SlotRangeObservation[keys.Length];
                for (var i = 0; i < keys.Length; i++)
                {
                    var key = keys[i];
                    var owner = view.Ranges!.Routes[key.Slot];
                    if (owner.Start != key.Route.Start || owner.End != key.Route.End)
                        throw new InvalidOperationException("A transfer changed the observed range boundaries.");
                    var claim = Active(view, key.Route);
                    result[i] = new SlotRangeObservation(
                        key.Slot,
                        owner.Owner,
                        owner.Epoch,
                        claim?.Reservation ?? 0,
                        0,
                        claim?.Reservation ?? 0,
                        claim is { Decision: > 0, Aborted: false });
                }

                return result;
            }

            internal static RangeChange Proposal(CatalogCheckpoint view, in RangeRoute parent, Guid target) => new(
                Guid.NewGuid(),
                Guid.NewGuid(),
                RangeDecisionLedger.Configuration(view, parent.Owner),
                RangeDecisionLedger.Configuration(view, target),
                [parent],
                [parent with { Id = Guid.NewGuid(), Owner = target, Epoch = parent.Epoch + 1 }]);

            internal static CatalogLogCommand Reserve(CatalogCheckpoint view, RangeChange change) => new(
                CatalogLogCommand.RangeVersion,
                view.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, view.Revision, change));

            internal static async Task VerifyReservationAsync(CatalogCheckpoint before, CatalogCheckpoint refused, RangeRoute route)
            {
                var original = await Assert.That(Active(before, route)).IsNotNull();
                var retained = await Assert.That(Active(refused, route)).IsNotNull();

                // A new catalog leader can reconstruct the immutable arrays with different backing storage.
                _ = await Assert.That(retained.Change.SameAs(original.Change)).IsTrue();
                _ = await Assert.That(retained with { Change = original.Change }).IsEqualTo(original);
            }

            private static bool Matches(RangeTransferRecord? receipt, bool frozen) => receipt?.Step == (frozen ? RangeTransferStep.Freeze : RangeTransferStep.Seal);

            private static bool ReachedCut(ParallelBatch pending, CursorHandoff.CursorCut cut, RangeDecision? proof)
            {
                var invalid = proof?.Aborted != false || proof.Reservation != pending.ClaimIndex;
                return invalid
                    ? throw new InvalidOperationException("The reserved attempt was lost or replaced.")
                    : (cut == CursorHandoff.CursorCut.Released && proof!.Released != 0) || (cut == CursorHandoff.CursorCut.Decided && proof!.Decision != 0);
            }

            private static Task<RangeTransferRecord?> ReadReceiptAsync(
                RangeHandoffDriver.Peers peers,
                RangeTransferIdentity intent,
                bool frozen,
                CancellationToken token) =>
                peers.ReadAsync(frozen ? intent.Parent.Owner : intent.Target, intent, token);

            private static CatalogHostState? ResolveCatalog(
                (ServerApplication App, Uri Address)[]? hosts,
                ref Authority metadata,
                ref RangeHandoffDriver? driver,
                ref RangeHandoffDriver.Peers? peers)
            {
                // A data election may also depose the catalog leader. Keep the original reservation.
                var leader = hosts == null ? metadata : FindAuthorizedLeader(hosts, CatalogLogCommand.GroupId, null);
                if (leader == null)
                    return null;
                if (metadata.App != leader.App || metadata.Term != leader.Term)
                {
                    driver = null;
                    peers = null;
                    metadata = leader;
                }

                return leader.App.Services.Require<CatalogHostState>();
            }
        }
    }
}
